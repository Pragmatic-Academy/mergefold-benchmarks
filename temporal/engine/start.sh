#!/bin/sh
# Starts every process of the engine in this one container, so the
# container's CPU and 2 GB caps cover them all:
#   - the Temporal server, one process per service (frontend, history,
#     matching, and the internal worker service), as a production cluster runs
#     them, each with its own share of the Postgres pool
#   - the benchmark's worker (`bench worker`): the SDK worker that runs the
#     workflow and its 4 activities, with ACTIVITY_SLOTS activity slots
# The pool, 100 connections in all, is split by POOL_* below. Each process's
# CPU time is sampled every second into /procstat/cpu.log for the scenario to
# split the container's CPU by process.
set -eu

: "${NUM_HISTORY_SHARDS:=512}" "${DYNAMIC_CONFIG:=bench}"
# Connections to the `temporal` and `temporal_visibility` databases, per process.
: "${POOL_HISTORY:=50}" "${POOL_HISTORY_VIS:=10}"
: "${POOL_MATCHING:=20}" "${POOL_MATCHING_VIS:=1}"
: "${POOL_FRONTEND:=10}" "${POOL_FRONTEND_VIS:=5}"
: "${POOL_WORKER:=2}" "${POOL_WORKER_VIS:=2}"
# Each Go process's soft memory limit (GOMEMLIMIT), so its garbage collector
# keeps it inside the container's 2 GB. Without one, Go lets a heap grow to
# twice its live size before collecting: history's live heap with 30,000 open
# runs is about 0.8 GB, and it was killed for memory at 1.5 GB.
: "${MEM_HISTORY:=1000MiB}" "${MEM_MATCHING:=200MiB}" "${MEM_FRONTEND:=200MiB}" "${MEM_WORKER:=120MiB}" "${MEM_BENCH_WORKER:=350MiB}"
export NUM_HISTORY_SHARDS DYNAMIC_CONFIG

BIND_ON_IP=$(getent hosts "$(hostname)" | awk '{print $1; exit}')
export BIND_ON_IP
FRONTEND="$BIND_ON_IP:7233"

mkdir -p /tmp/bench /procstat
# The dynamic config: the chosen file, plus history's cache size if one is set
# (history.hostLevelCacheMaxSize, the most workflow states it keeps in memory;
# Temporal's default is 128,000).
cp "/etc/temporal/bench/dynamicconfig/$DYNAMIC_CONFIG.yaml" /tmp/bench/dynamicconfig.yaml
if [ -n "${HISTORY_CACHE_MAX_SIZE:-}" ]; then
  [ "$(grep -v '^#' /tmp/bench/dynamicconfig.yaml | tr -d ' \n')" = "{}" ] && : > /tmp/bench/dynamicconfig.yaml
  printf 'history.hostLevelCacheMaxSize:\n  - value: %s\n' "$HISTORY_CACHE_MAX_SIZE" >> /tmp/bench/dynamicconfig.yaml
fi
: > /procstat/roles
: > /procstat/cpu.log
for f in history matching frontend worker bench-worker; do : > "/tmp/bench/$f.log"; done
tail -n +1 -F /tmp/bench/*.log &

# service pool vis_pool prometheus_port memory_limit
start_service() {
  SQL_MAX_CONNS=$2 SQL_VIS_MAX_CONNS=$3 PROM_ADDR="0.0.0.0:$4" GOMEMLIMIT=$5 \
    temporal-server --config-file /etc/temporal/bench/config.yaml --allow-no-auth \
    start --service="$1" > "/tmp/bench/$1.log" 2>&1 &
  echo "$! $1" >> /procstat/roles
}

# Waits until something listens on a TCP port (from /proc/net/tcp: the port
# in hex, state 0A = LISTEN).
wait_port() {
  hex=$(printf '%04X' "$1")
  until grep -q ":$hex [0-9A-F:]* 0A " /proc/net/tcp; do sleep 0.5; done
}

echo "[bench] temporal $(temporal-server --version | awk '{print $3}'), $NUM_HISTORY_SHARDS shards, dynamic config $DYNAMIC_CONFIG"
echo "[bench] history cache: ${HISTORY_CACHE_MAX_SIZE:-default} entries"
echo "[bench] memory limits: history $MEM_HISTORY, matching $MEM_MATCHING, frontend $MEM_FRONTEND, worker $MEM_WORKER, bench worker $MEM_BENCH_WORKER"
echo "[bench] pools: history $POOL_HISTORY+$POOL_HISTORY_VIS, matching $POOL_MATCHING+$POOL_MATCHING_VIS, frontend $POOL_FRONTEND+$POOL_FRONTEND_VIS, worker $POOL_WORKER+$POOL_WORKER_VIS"
# History first, alone: on an empty database the first process writes the
# cluster's metadata, and processes starting together race to insert it.
PPROF_PORT="${HISTORY_PPROF_PORT:-0}" start_service history  "$POOL_HISTORY"  "$POOL_HISTORY_VIS"  9091 "$MEM_HISTORY"
wait_port 7234
start_service matching "$POOL_MATCHING" "$POOL_MATCHING_VIS" 9092 "$MEM_MATCHING"
start_service frontend "$POOL_FRONTEND" "$POOL_FRONTEND_VIS" 9090 "$MEM_FRONTEND"
start_service worker   "$POOL_WORKER"   "$POOL_WORKER_VIS"   9093 "$MEM_WORKER"

# The benchmark's worker: registers the namespace once the frontend answers,
# then polls. It serves /healthz (the container's health check) and /dump
# (its per-activity and per-slot records) on :9099.
GOMEMLIMIT=$MEM_BENCH_WORKER bench worker --frontend "$FRONTEND" > /tmp/bench/bench-worker.log 2>&1 &
echo "$! bench-worker" >> /procstat/roles

# Each process's CPU time (utime + stime, in clock ticks) and resident memory
# (in pages), every second: "<epoch s> <role> <ticks> <rss pages>".
(
  while :; do
    now=$(date +%s)
    while read -r pid role; do
      if [ -r "/proc/$pid/stat" ]; then
        # Fields after the command name: state is $1, utime $12, stime $13.
        set -- $(sed 's/^.*) //' "/proc/$pid/stat")
        ticks=$(( ${12} + ${13} ))
        set -- $(cat "/proc/$pid/statm")
        echo "$now $role $ticks $2"
      fi
    done < /procstat/roles >> /procstat/cpu.log
    sleep 1
  done
) &

wait
