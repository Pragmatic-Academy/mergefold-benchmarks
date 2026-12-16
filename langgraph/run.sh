#!/usr/bin/env bash
# Runs the LangGraph benchmark: a fresh database, a check that each step's
# checkpoint is written before the next step starts (--verify), then ROUNDS
# bursts of SIZE runs, each with CONCURRENCY runs at once over POOL
# connections, in PROCESSES processes, with durability "sync". bench.py
# truncates the checkpoint tables and runs VACUUM ANALYZE before each round.
# Every round's result is appended to results/<stamp>.jsonl.
#
#   ./run.sh                    # 3 rounds of 10,000
#   ROUNDS=1 SIZE=300 ./run.sh  # a quick check
set -euo pipefail
cd "$(dirname "$0")"

ROUNDS="${ROUNDS:-3}"
SIZE="${SIZE:-10000}"
CONCURRENCY="${CONCURRENCY:-100}"
POOL="${POOL:-100}"
PROCESSES="${PROCESSES:-2}"
out="results/$(date +%Y%m%d-%H%M%S)-langgraph.jsonl"
mkdir -p results

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
trap 'docker compose down -v --remove-orphans >/dev/null 2>&1 || true' EXIT
docker compose build
docker compose up -d --wait postgres
docker compose run --rm app --verify --durability sync

for round in $(seq "$ROUNDS"); do
  echo "=== round $round of $ROUNDS"
  docker compose run --rm app --runs "$SIZE" --concurrency "$CONCURRENCY" --pool "$POOL" \
    --processes "$PROCESSES" --durability sync --out "$out" \
    --label "langgraph, concurrency $CONCURRENCY, $POOL connections"
done

echo "Results: $out"
