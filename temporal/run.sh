#!/usr/bin/env bash
# Runs the Temporal benchmark: for each repetition, a fresh database
# (`docker compose down -v`), Temporal's schemas, the engine (the Temporal
# server and the benchmark's SDK worker), then 3 rounds of 10,000 runs of the
# 4-step chain, 5 s apart. Each repetition's results go to
# results/<stamp>-<tag>-<n>.json; `bench report` prints them as tables.
#
#   ./run.sh                              # 2 repetitions, 3 x 10,000
#   REPS=3 ./run.sh
#   ROUNDS=1 ROUND_SIZE=500 REPS=1 ./run.sh   # a quick check
#   DYNAMIC_CONFIG=stock ./run.sh         # Temporal's stock rate limits
#   NUM_HISTORY_SHARDS=4 ./run.sh         # the docker image's default shards
#   POLLERS=2 ./run.sh                    # 2 pollers per task type (the SDK's default)
#   EAGER_ACTIVITIES=false ./run.sh
#   WORKFLOW=Chain4State ANALYZE=true ./run.sh   # keep and check a state, ANALYZE first
#   WORKFLOW=Parallel ANALYZE=true ./run.sh      # a → [b, c] → d, with a state
#   WORKFLOW=Chain4State LLMSTUB=true ./run.sh  # steps 1-3 request llmstub, step4 saves 2's and 3's replies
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
SUBMITTERS="${SUBMITTERS:-256}"
# BURSTS bursts per round, BURST_INTERVAL s apart; AFTER_DONE=true starts
# each round INTERVAL s after the one before has closed (cmd/bench/scenario.go).
BURSTS="${BURSTS:-1}"
BURST_INTERVAL="${BURST_INTERVAL:-1}"
AFTER_DONE="${AFTER_DONE:-false}"
WORKFLOW="${WORKFLOW:-Chain4}"
ANALYZE="${ANALYZE:-false}"
# With LLMSTUB=true, each step makes one request to llmstub (../llmstub)
# instead of sleeping 10 ms.
export LLMSTUB="${LLMSTUB:-false}"
if [ "$LLMSTUB" = true ]; then
  # Its last step saves the earlier ones' replies to the state, so it needs one.
  if [ "$WORKFLOW" = Chain4 ]; then echo "LLMSTUB=true needs WORKFLOW=Chain4State or Parallel" >&2; exit 1; fi
  export LLM_URL=http://llmstub:8080
else
  export LLM_URL=
fi
export NUM_HISTORY_SHARDS="${NUM_HISTORY_SHARDS:-512}"
export DYNAMIC_CONFIG="${DYNAMIC_CONFIG:-bench}"
export POLLERS="${POLLERS:-autoscaling}"
export EAGER_ACTIVITIES="${EAGER_ACTIVITIES:-true}"
export ACTIVITY_SLOTS="${ACTIVITY_SLOTS:-50}"
TAG="${TAG:-shards${NUM_HISTORY_SHARDS}-${DYNAMIC_CONFIG}-pollers_${POLLERS}-eager_${EAGER_ACTIVITIES}-${ROUNDS}x${ROUND_SIZE}}"
stamp=$(date +%Y%m%d-%H%M%S)
mkdir -p results

docker compose --profile tools build

for rep in $(seq 1 "$REPS"); do
  echo "=== repetition $rep of $REPS ($TAG)"
  # A fresh database: the volumes go with the containers.
  docker compose --profile tools down -v --remove-orphans >/dev/null 2>&1 || true
  docker compose up -d --wait postgres
  docker compose exec -T postgres psql -q -U postgres -d postgres -c 'create extension if not exists pg_stat_statements' >/dev/null
  docker compose up -d --wait engine

  cg=()
  for svc in postgres engine; do
    cg+=(-e "CG_${svc}=$(docker compose ps -q "$svc")")
  done

  out="results/$stamp-$TAG-$rep.json"
  docker compose run --rm -T "${cg[@]}" -e LLMSTUB tools scenario \
    --label "Temporal, $NUM_HISTORY_SHARDS shards, $DYNAMIC_CONFIG limits, pollers $POLLERS, eager $EAGER_ACTIVITIES, rep $rep" \
    --out "$out" --batches "$ROUNDS" --batch-size "$ROUND_SIZE" --interval "$INTERVAL" --submitters "$SUBMITTERS" \
    --bursts "$BURSTS" --burst-interval "$BURST_INTERVAL" --after-done="$AFTER_DONE" \
      --workflow "$WORKFLOW" --analyze="$ANALYZE"

  # The engine's own log, for errors.
  docker compose logs engine > "results/$stamp-$TAG-$rep.engine.log" 2>&1 || true
done

docker compose --profile tools down -v --remove-orphans >/dev/null 2>&1 || true
docker compose --profile tools run --rm -T --no-deps tools report results/"$stamp-$TAG"-*.json
