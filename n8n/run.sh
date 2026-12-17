#!/usr/bin/env bash
# Runs the n8n benchmark: for each repetition, a fresh database and Redis
# (`docker compose down -v`), n8n started in queue mode, then 3 rounds of
# 10,000 runs of the 4-step chain, 5 s apart. Each repetition's results go to
# results/<stamp>-<tag>-<n>.json; scripts/report.js prints them as tables.
#
#   ./run.sh                          # 2 repetitions, 3 x 10,000
#   REPS=3 ./run.sh
#   ROUND_SIZE=500 ROUNDS=1 ./run.sh # a quick check
#   WORKERS=1 WORKER_CONCURRENCY=50 ./run.sh
#   WORKER_CONCURRENCIES="17 17 16" ./run.sh
#   SAVE_ON_PROGRESS=false ./run.sh   # n8n's default: one save per run
#   STATE=true ANALYZE=true ./run.sh  # keep and check a state, ANALYZE first
#   SHAPE=parallel ./run.sh           # a -> [b, c] -> d, with a state
#   STATE=true LLMSTUB=true ./run.sh  # steps 1-3 request llmstub, step4 saves 2's and 3's replies
#   SHAPE=parallel LLMSTUB=true ./run.sh  # a, b, c request llmstub; d saves b's and c's replies
#
# Every variable docker-compose.yml reads can be set the same way.
set -euo pipefail
cd "$(dirname "$0")"

REPS="${REPS:-2}"
# ROUNDS rounds of ROUND_SIZE runs (BATCHES and BATCH_SIZE, the old
# names, still work).
ROUNDS="${ROUNDS:-${BATCHES:-3}}"
ROUND_SIZE="${ROUND_SIZE:-${BATCH_SIZE:-10000}}"
INTERVAL="${INTERVAL:-5}"
SOCKETS="${SOCKETS:-256}"
# BURSTS bursts per round, BURST_INTERVAL s apart; AFTER_DONE=true starts
# each round INTERVAL s after the one before has finished (scripts/scenario.js).
BURSTS="${BURSTS:-1}"
BURST_INTERVAL="${BURST_INTERVAL:-1}"
AFTER_DONE="${AFTER_DONE:-false}"
export WORKERS="${WORKERS:-2}"
export WORKER_CONCURRENCY="${WORKER_CONCURRENCY:-25}"
export WORKER_CONCURRENCIES="${WORKER_CONCURRENCIES:-}"
export SAVE_ON_PROGRESS="${SAVE_ON_PROGRESS:-true}"
export STATE="${STATE:-false}" ANALYZE="${ANALYZE:-false}"
export SHAPE="${SHAPE:-chain}"
if [ "$SHAPE" = parallel ]; then
  # Always keeps a state: the join's check needs it.
  export STATE=true WORKFLOW_FILE=parallel-state.json WORKFLOW_ID=parallelbench001
elif [ "$STATE" = true ]; then
  export WORKFLOW_FILE=chain4-state.json
fi
# With LLMSTUB=true, no step waits: the first three (step1..step3, or a, b
# and c) each make one request to llmstub (../llmstub) instead of sleeping
# 10 ms, and the last (step4, or d) saves b's and c's replies. Needs a state.
export LLMSTUB="${LLMSTUB:-false}"
if [ "$LLMSTUB" = true ]; then
  if [ "$STATE" != true ]; then echo "LLMSTUB=true needs STATE=true" >&2; exit 1; fi
  export WORKFLOW_FILE="${WORKFLOW_FILE%.json}-llmstub.json"
fi
if [ -n "$WORKER_CONCURRENCIES" ]; then
  WORKERS=$(echo $WORKER_CONCURRENCIES | wc -w | tr -d ' ')
  SLOTS=$(( $(echo $WORKER_CONCURRENCIES | tr ' ' '+') ))
  split=$(echo $WORKER_CONCURRENCIES | tr ' ' '+')
else
  SLOTS=$(( WORKERS * WORKER_CONCURRENCY ))
  split="${WORKERS}x${WORKER_CONCURRENCY}"
fi
export SLOTS
TAG="${TAG:-w${split}-progress_${SAVE_ON_PROGRESS}-${ROUNDS}x${ROUND_SIZE}}"
stamp=$(date +%Y%m%d-%H%M%S)
mkdir -p results
shape_label=""
if [ "$SHAPE" = parallel ]; then shape_label="parallel, "; fi

# Nothing left running at the end, even on a failure: the containers, the
# network and the volume go.
trap 'docker compose --profile tools down -v --remove-orphans >/dev/null 2>&1 || true' EXIT

for rep in $(seq 1 "$REPS"); do
  echo "=== repetition $rep of $REPS ($TAG)"
  # A fresh database and queue: the volume and Redis go with the containers.
  docker compose --profile tools down -v --remove-orphans >/dev/null 2>&1 || true
  docker compose up -d --wait postgres redis engine
  docker compose exec -T postgres psql -q -U postgres -d n8n -c 'create extension if not exists pg_stat_statements' >/dev/null

  version=$(docker compose exec -T engine n8n --version 2>/dev/null | tail -1 | tr -d '\r')
  cg=()
  for svc in postgres redis engine; do
    cg+=(-e "CG_${svc}=$(docker compose ps -q "$svc")")
  done

  out="results/$stamp-$TAG-$rep.json"
  # The tools container gets its own id from its cgroup, so its CPU is read too.
  docker compose run --rm -T "${cg[@]}" \
    -e WORKERS -e WORKER_CONCURRENCY -e SLOTS -e SAVE_ON_PROGRESS -e STATE -e SHAPE -e LLMSTUB -e ANALYZE -e N8N_VERSION_REPORTED="$version" \
    tools scripts/scenario.js \
      --label "n8n $version, ${shape_label}workers $split, save on progress $SAVE_ON_PROGRESS, rep $rep" \
      --out "$out" --batches "$ROUNDS" --batch-size "$ROUND_SIZE" --interval "$INTERVAL" --sockets "$SOCKETS" \
      --bursts "$BURSTS" --burst-interval "$BURST_INTERVAL" --after-done "$AFTER_DONE"

  # The engine's own log, for errors.
  docker compose logs engine > "results/$stamp-$TAG-$rep.engine.log" 2>&1 || true
done

docker compose --profile tools run --rm -T tools scripts/report.js results/"$stamp-$TAG"-*.json
