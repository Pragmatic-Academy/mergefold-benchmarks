#!/usr/bin/env bash
# Runs the Temporal benchmark: for each repetition, a fresh database
# (`docker compose down -v`), Temporal's schemas, the engine (the Temporal
# server and the benchmark's SDK worker), then 3 batches of 10,000 runs of the
# 4-step chain, 5 s apart. Each repetition's results go to
# results/<stamp>-<tag>-<n>.json; `bench report` prints them as tables.
#
#   ./run.sh                              # 2 repetitions, 3 x 10,000
#   REPS=3 ./run.sh
#   BATCHES=1 BATCH_SIZE=500 REPS=1 ./run.sh   # a quick check
#   DYNAMIC_CONFIG=stock ./run.sh         # Temporal's stock rate limits
#   NUM_HISTORY_SHARDS=4 ./run.sh         # the docker image's default shards
#   POLLERS=2 ./run.sh                    # 2 pollers per task type (the SDK's default)
#   EAGER_ACTIVITIES=false ./run.sh
#   WORKFLOW=Chain4State ANALYZE=true ./run.sh   # keep and check a state, ANALYZE first
#
# Every variable docker-compose.yml reads can be set the same way.
set -euo pipefail
cd "$(dirname "$0")"

REPS="${REPS:-2}"
BATCHES="${BATCHES:-3}"
BATCH_SIZE="${BATCH_SIZE:-10000}"
INTERVAL="${INTERVAL:-5}"
SUBMITTERS="${SUBMITTERS:-256}"
WORKFLOW="${WORKFLOW:-Chain4}"
ANALYZE="${ANALYZE:-false}"
export NUM_HISTORY_SHARDS="${NUM_HISTORY_SHARDS:-512}"
export DYNAMIC_CONFIG="${DYNAMIC_CONFIG:-bench}"
export POLLERS="${POLLERS:-autoscaling}"
export EAGER_ACTIVITIES="${EAGER_ACTIVITIES:-true}"
export ACTIVITY_SLOTS="${ACTIVITY_SLOTS:-50}"
TAG="${TAG:-shards${NUM_HISTORY_SHARDS}-${DYNAMIC_CONFIG}-pollers_${POLLERS}-eager_${EAGER_ACTIVITIES}-${BATCHES}x${BATCH_SIZE}}"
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
  docker compose run --rm -T "${cg[@]}" tools scenario \
    --label "Temporal, $NUM_HISTORY_SHARDS shards, $DYNAMIC_CONFIG limits, pollers $POLLERS, eager $EAGER_ACTIVITIES, rep $rep" \
    --out "$out" --batches "$BATCHES" --batch-size "$BATCH_SIZE" --interval "$INTERVAL" --submitters "$SUBMITTERS" \
      --workflow "$WORKFLOW" --analyze="$ANALYZE"

  # The engine's own log, for errors.
  docker compose logs engine > "results/$stamp-$TAG-$rep.engine.log" 2>&1 || true
done

docker compose --profile tools down -v --remove-orphans >/dev/null 2>&1 || true
docker compose --profile tools run --rm -T --no-deps tools report results/"$stamp-$TAG"-*.json
