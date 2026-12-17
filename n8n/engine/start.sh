#!/bin/sh
# Starts every n8n process in this one container, so the container's 4-CPU,
# 2 GB cap covers them all:
#   - imports and publishes the benchmark workflow (once, on an empty database)
#   - the main process: webhooks, enqueueing executions on Bull, the UI
#   - $WORKERS workers, each `n8n worker --concurrency=$WORKER_CONCURRENCY`,
#     each with its own JavaScript task runner (a child process)
# The Postgres pool, $DB_POOL_TOTAL connections in all, is split between them:
# $MAIN_DB_POOL for the main process, the rest evenly among the workers.
# WORKER_CONCURRENCIES ("17 17 16") gives each worker its own concurrency
# instead, for slot counts the workers can't share evenly.
set -eu

: "${WORKERS:=2}" "${WORKER_CONCURRENCY:=25}" "${DB_POOL_TOTAL:=100}" "${MAIN_DB_POOL:=25}"
if [ -n "${WORKER_CONCURRENCIES:-}" ]; then
  WORKERS=$(echo $WORKER_CONCURRENCIES | wc -w)
else
  WORKER_CONCURRENCIES=$(i=0; while [ $i -lt "$WORKERS" ]; do printf '%s ' "$WORKER_CONCURRENCY"; i=$((i + 1)); done)
fi
worker_pool=$(( (DB_POOL_TOTAL - MAIN_DB_POOL) / WORKERS ))
rm -f /tmp/workers-ready

echo "[bench] importing and publishing the workflow"
DB_POSTGRESDB_POOL_SIZE=2 n8n import:workflow --input="/bench/workflow/${WORKFLOW_FILE:-chain4.json}"
DB_POSTGRESDB_POOL_SIZE=2 n8n publish:workflow --id="${WORKFLOW_ID:-chain4bench00001}"

echo "[bench] main: pool $MAIN_DB_POOL; $WORKERS workers, concurrency $WORKER_CONCURRENCIES, pool $worker_pool each"
mkdir -p /tmp/bench
DB_POSTGRESDB_POOL_SIZE=$MAIN_DB_POOL n8n start > /tmp/bench/main.log 2>&1 &

# Workers once the main process has run the migrations and is serving.
until wget -qO- http://127.0.0.1:5678/healthz/readiness >/dev/null 2>&1; do sleep 1; done

i=1
for concurrency in $WORKER_CONCURRENCIES; do
  # Each process's task broker, which its runner connects to, on a port of its
  # own (the main process keeps 5679).
  DB_POSTGRESDB_POOL_SIZE=$worker_pool N8N_RUNNERS_BROKER_PORT=$((5679 + i)) n8n worker --concurrency="$concurrency" \
    > "/tmp/bench/worker$i.log" 2>&1 &
  i=$((i + 1))
done

until [ "$(cat /tmp/bench/worker*.log 2>/dev/null | grep -c 'n8n worker is now ready')" -ge "$WORKERS" ]; do
  sleep 1
done
touch /tmp/workers-ready
echo "[bench] all $WORKERS workers ready"

# Each process's CPU time, every second, for scenario.js to split the
# container's CPU between the main process, the workers and their runners:
# "<epoch s> <command> <contents of /proc/<pid>/stat>".
mkdir -p /procstat
: > /procstat/cpu.log
(
  while :; do
    now=$(date +%s)
    for p in /proc/[0-9]*; do
      cmd=$(tr '\0' ' ' < "$p/cmdline" 2>/dev/null | cut -c1-40)
      case "$cmd" in n8n*|node*) echo "$now ${cmd%% *}_${cmd#* } $(cat "$p/stat" 2>/dev/null)" | tr -s ' ' ;; esac
    done >> /procstat/cpu.log
    sleep 1
  done
) &

# The processes' logs, until they all exit.
tail -F /tmp/bench/*.log &
wait
