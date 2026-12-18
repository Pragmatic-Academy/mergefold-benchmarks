#!/usr/bin/env bash
# Runs the Oban benchmark as it was published: Postgres 18 and the app on
# 2 CPUs / 2 GB each (docker-compose.yml), Oban's queue at concurrency 100
# on a pool of 100 connections.
#
#   ./run.sh                     # 3 rounds of a 10,000-run burst
#   SIZE=300 ROUNDS=1 ./run.sh   # a quick check
#   WORKFLOW=parallel ./run.sh   # a -> [b, c] -> d (ObanBench.Parallel)
#   LLM_CALLS=1 SLEEP_MS=0 ./run.sh  # steps request llmstub instead of sleeping
#   MODE=bursts ./run.sh         # ROUNDS rounds of BURSTS bursts, one BEAM
#                                # (published-bursts.sh sets it up)
#
# It starts from fresh volumes (an empty database and a clean build),
# compiles and sets up the database, runs a 300-run smoke round, then ROUNDS
# bursts of SIZE runs, each in a fresh BEAM, with ANALYZE on the database
# right before each. A sampler container records every container's cgroup
# memory every 0.25 s. At the end it prints the rounds as Markdown tables
# and the RAM figures (mem.py), and removes its containers and volumes.
#
# Everything goes to results/<stamp>*: the rounds' results (<stamp>.jsonl),
# the smoke round's (<stamp>-smoke.jsonl), each round's log, the build's
# log, the memory samples and the containers' IDs.
#
# Before each round it waits for a quiet machine: no other container above
# 10% CPU and a load average under LOAD_MAX (QUIET=0 skips the wait). The
# sampler runs on SAMPLER_CPUSET, a CPU neither Postgres nor the app use.
# Every variable docker-compose.yml reads can be set the same way.
set -euo pipefail
cd "$(dirname "$0")"

SIZE="${SIZE:-10000}"
ROUNDS="${ROUNDS:-3}"
MODE="${MODE:-burst}"
WORKFLOW="${WORKFLOW:-chain}"
# WORKFLOW=parallel: JOIN=generic joins with ObanBench.Join instead of a counter.
export JOIN="${JOIN:-counter}"
# MODE=bursts: each round BURSTS bursts of SIZE / BURSTS runs, BURST_INTERVAL
# s apart, every run started on its own; a round starts INTERVAL s after
# every run of the one before has finished. All rounds in one BEAM.
BURSTS="${BURSTS:-5}"
BURST_INTERVAL="${BURST_INTERVAL:-1}"
INTERVAL="${INTERVAL:-5}"
export LLM_CALLS="${LLM_CALLS:-0}" SLEEP_MS="${SLEEP_MS:-10}"
SMOKE="${SMOKE:-300}"
QUIET="${QUIET:-1}"
LOAD_MAX="${LOAD_MAX:-6}"
SAMPLER_CPUSET="${SAMPLER_CPUSET:-13}"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-oban-bench}"
export PG_MAX_CONNECTIONS="${PG_MAX_CONNECTIONS:-300}" \
  PG_CPUSET="${PG_CPUSET:-0-1}" BENCH_CPUSET="${BENCH_CPUSET:-2-3}" BENCH_CPUS="${BENCH_CPUS:-2}" \
  OBAN_CONCURRENCY="${OBAN_CONCURRENCY:-100}" POOL_SIZE="${POOL_SIZE:-100}" POOL_COUNT="${POOL_COUNT:-1}"
llm_label=""
if [ "$LLM_CALLS" = 1 ]; then llm_label=", llmstub"; fi
join_label=""
if [ "$WORKFLOW" = parallel ] && [ "$JOIN" = generic ]; then join_label=", generic join"; fi
LABEL="${LABEL:-oban $WORKFLOW$join_label$llm_label, concurrency $OBAN_CONCURRENCY, $POOL_SIZE connections}"

P=$COMPOSE_PROJECT_NAME
stamp=$(date +%Y%m%d-%H%M%S)
res="results/$stamp"
mkdir -p results

load_avg() {
  if [ -r /proc/loadavg ]; then cut -d' ' -f1 /proc/loadavg
  else sysctl -n vm.loadavg | tr -d '{}' | awk '{print $1}'; fi
}

busy() {
  docker stats --no-stream --format '{{.Name}} {{.CPUPerc}}' | grep -v "^$P-" |
    awk '{sub("%","",$2); if ($2+0 > 10) b=1} END {exit !b}' && return 0
  awk -v max="$LOAD_MAX" '{exit !($1 > max)}' <<<"$(load_avg)"
}

# Waits until the machine has been quiet for N checks in a row, 6 s apart.
wait_quiet() {
  [ "$QUIET" = 0 ] && return 0
  local quiet=0
  for _ in $(seq 400); do
    if busy; then quiet=0; else quiet=$((quiet + 1)); fi
    [ $quiet -ge "$1" ] && return 0
    sleep 6
  done
  echo "still busy, gave up"; exit 3
}

cleanup() {
  docker rm -f "$P-app" "$P-mem" >/dev/null 2>&1 || true
  docker compose down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

# run SIZE OUT LABEL [MORE ARGS]: one burst of SIZE runs (or what the more
# args say), in a BEAM of its own.
run() {
  local size=$1 out=$2 label=$3
  shift 3
  docker compose run --rm -T --name "$P-app" app \
    mix oban_bench.run --engine oban --workflow "$WORKFLOW" --mode burst --batch-size "$size" \
      --out "$out" --label "$label" "$@"
}

# What each measured BEAM runs: one burst a BEAM, ROUNDS of them, or with
# MODE=bursts all the rounds in one.
if [ "$MODE" = bursts ]; then
  beams=1
  round_args=(--mode bursts --batches "$ROUNDS" --bursts "$BURSTS" --burst-interval "$BURST_INTERVAL" --batch-wait "$INTERVAL")
else
  beams=$ROUNDS
  round_args=()
fi

wait_quiet 5
docker compose down -v >/dev/null 2>&1 || true
docker compose up -d --wait postgres llmstub
# Compiling first, apart from the rounds: a round's BEAM then starts on
# code already built.
docker compose run --rm -T app sh -c '
  mix local.hex --force --if-missing >/dev/null &&
  mix local.rebar --force --if-missing >/dev/null &&
  mix deps.get --check-locked &&
  mix compile &&
  mix oban_bench.setup' > "$res-build.log" 2>&1 || { echo "build failed"; tail -20 "$res-build.log"; exit 4; }

run "$SMOKE" "$res-smoke.jsonl" smoke > "$res-smoke.log" 2>&1 ||
  { echo "smoke failed"; tail -20 "$res-smoke.log"; exit 4; }
echo "smoke: $(grep -E 'runs measured|throughput|state  ' "$res-smoke.log" | tr -s ' ' | tr '\n' ' ')"

# Every container's memory.current and memory.stat's anon and file, every
# 0.25 s, from the host's cgroup tree (cgroup v2).
docker run -d --rm --name "$P-mem" --cgroupns=host --cpuset-cpus "$SAMPLER_CPUSET" \
  -v /sys/fs/cgroup:/cg:ro postgres:18 sh -c '
  while :; do t=$(date +%s.%N)
    for d in /cg/docker/*/; do
      [ -f $d/memory.current ] && echo "$t $(basename $d) $(cat $d/memory.current) $(awk "/^(anon|file) /{printf \"%s=%s \",\$1,\$2}" $d/memory.stat)" 2>/dev/null
    done; sleep 0.25; done' >/dev/null
echo "pg $(docker compose ps -q postgres)" > "$res-ids.txt"

for r in $(seq "$beams"); do
  wait_quiet 3
  docker compose exec -T postgres psql -qU postgres -d oban_bench -c analyze
  s=$(date +%s.%N)
  run "$SIZE" "$res.jsonl" "$LABEL" ${round_args[@]+"${round_args[@]}"} > "$res-round-$r.log" 2>&1 &
  p=$!
  until id=$(docker inspect -f '{{.Id}}' "$P-app" 2>/dev/null); do sleep 0.2; done
  wait $p || { echo "round $r failed"; tail -20 "$res-round-$r.log"; exit 4; }
  echo "r$r $id $s $(date +%s.%N)" >> "$res-ids.txt"
  echo "round $r: $(grep -E 'runs measured|throughput|state  |per run|branches  |batch [0-9]  |overall  ' "$res-round-$r.log" | tr -s ' ' | tr '\n' ' ')"
done

docker logs "$P-mem" > "$res-mem.log" 2>/dev/null
docker compose exec -T postgres psql -U postgres -Atc "select string_agg(name||'='||current_setting(name), ' ') from pg_settings where name in ('shared_buffers','effective_cache_size','work_mem','max_connections','max_wal_size','checkpoint_timeout','server_version')"
docker compose run --rm --no-deps -T app mix oban_bench.report "$res.jsonl"
python3 mem.py "$res"
echo "results in $res.jsonl"
