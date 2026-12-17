#!/usr/bin/env bash
# Runs the LangGraph benchmark: a fresh database, a check that each step's
# checkpoint is written before the next step starts (--verify), then REPS
# repetitions of a burst of SIZE runs, each with CONCURRENCY runs at once over POOL
# connections, in PROCESSES processes, with durability "sync". bench.py
# truncates the checkpoint tables and runs VACUUM ANALYZE before each
# repetition. Every repetition's result is appended to results/<stamp>.jsonl.
#
#   ./run.sh                    # 3 repetitions of 10,000, the sequential workflow
#   WORKFLOW=sequential ./run.sh  # the default: job1 -> job2 -> job3 -> job4
#   WORKFLOW=parallel ./run.sh  # the parallel one: a -> [b, c] -> d
#   WORKFLOW=uneven ./run.sh    # a -> [b, c1 -> c2] -> d
#   REPS=1 SIZE=300 ./run.sh    # a quick check
#   LLM_CALLS=1 ./run.sh        # every node also calls llmock, the mock LLM
#   SLEEP_MS=0 ./run.sh         # nodes don't sleep (10 ms by default)
#   LLMSTUB=1 ./run.sh          # no waits: the first three nodes request
#                               # llmstub, the last saves b's and c's replies
#   MODE=batch ./run.sh         # the default: each repetition one batch of
#                               # SIZE runs, all at once
#   MODE=bursts ./run.sh        # as n8n's and Temporal's run.sh: ROUNDS (3)
#                               # rounds, each BURSTS (5) bursts of
#                               # ROUND_SIZE / BURSTS (5000 / 5) runs,
#                               # BURST_INTERVAL (1) s apart, each run queued
#                               # on its own; INTERVAL (5) s after each round
#                               # finishes (AFTER_DONE=true, the default) or
#                               # between starts (AFTER_DONE=false). One
#                               # repetition unless REPS says. The old BATCHES
#                               # and BATCH_SIZE still work.
set -euo pipefail
cd "$(dirname "$0")"

SIZE="${SIZE:-10000}"
CONCURRENCY="${CONCURRENCY:-100}"
POOL="${POOL:-100}"
PROCESSES="${PROCESSES:-2}"
WORKFLOW="${WORKFLOW:-sequential}"
# bench.py calls the sequential workflow `chain`; `chain` is still accepted.
case "$WORKFLOW" in
  sequential|chain) WORKFLOW=sequential; graph=chain ;;
  parallel|uneven) graph="$WORKFLOW" ;;
  *) echo "WORKFLOW must be sequential or parallel (or uneven)" >&2; exit 1 ;;
esac
LLM_CALLS="${LLM_CALLS:-0}"
LLMSTUB="${LLMSTUB:-0}"
MODE="${MODE:-batch}"
case "$MODE" in
  batch|bursts) ;;
  *) echo "MODE must be batch or bursts" >&2; exit 1 ;;
esac
BURSTS="${BURSTS:-5}"
# In bursts mode ROUNDS is the number of rounds (BATCHES before); in batch
# mode, where there are no rounds, an old ROUNDS still means REPS.
if [ "$MODE" = bursts ]; then
  REPS="${REPS:-1}"
  ROUNDS="${ROUNDS:-${BATCHES:-3}}"
else
  REPS="${REPS:-${ROUNDS:-3}}"
  ROUNDS="${BATCHES:-3}"
fi
ROUND_SIZE="${ROUND_SIZE:-${BATCH_SIZE:-$(( BURSTS * 1000 ))}}"
BURST_INTERVAL="${BURST_INTERVAL:-1}"
INTERVAL="${INTERVAL:-5}"
AFTER_DONE="${AFTER_DONE:-true}"
export SLEEP_MS="${SLEEP_MS:-10}"
[ "$SLEEP_MS" = 10 ] || suffix_sleep="-sleep$SLEEP_MS"
llm=(); suffix=""
llm_label=""
if [ "$LLM_CALLS" = 1 ]; then llm=(--llm); suffix="-llm"; llm_label=" with llmock"; fi
if [ "$LLMSTUB" = 1 ]; then llm=(--llmstub); suffix="-llmstub"; llm_label=" with llmstub, no waits"; suffix_sleep=""; fi
suffix="$suffix${suffix_sleep:-}"
load=(--runs "$SIZE"); load_label=""
if [ "$MODE" = bursts ]; then
  # One container run does every round, so one repetition unless REPS says.
  load=(--batches "$ROUNDS" --batch-size "$ROUND_SIZE" --bursts "$BURSTS"
        --burst-interval "$BURST_INTERVAL" --interval "$INTERVAL" --after-done "$AFTER_DONE")
  suffix="$suffix-${ROUNDS}x${BURSTS}x$(( ROUND_SIZE / BURSTS ))"
  [ "$AFTER_DONE" = true ] && suffix="$suffix-after-done"
  load_label=", $ROUNDS rounds of $BURSTS bursts of $(( ROUND_SIZE / BURSTS )), ${BURST_INTERVAL} s apart, ${INTERVAL} s $([ "$AFTER_DONE" = true ] && echo after each || echo between)"
fi
out="results/$(date +%Y%m%d-%H%M%S)-langgraph-$WORKFLOW$suffix.jsonl"
mkdir -p results

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
trap 'docker compose down -v --remove-orphans >/dev/null 2>&1 || true' EXIT
docker compose build
docker compose up -d --wait postgres llmock llmstub
docker compose run --rm app --verify --durability sync --workflow "$graph" ${llm[@]+"${llm[@]}"}

for rep in $(seq "$REPS"); do
  echo "=== repetition $rep of $REPS"
  docker compose run --rm app "${load[@]}" --concurrency "$CONCURRENCY" --pool "$POOL" \
    --processes "$PROCESSES" --durability sync --workflow "$graph" --out "$out" \
    ${llm[@]+"${llm[@]}"} --label "langgraph $WORKFLOW$llm_label${suffix_sleep:+, sleep ${SLEEP_MS} ms}$load_label, concurrency $CONCURRENCY, $POOL connections"
done

echo "Results: $out"
