#!/usr/bin/env bash
# The n8n and Temporal harnesses' published-bursts.sh load on LangGraph: 3
# rounds, each 5 bursts of 1,000 runs 1 s apart, every run queued on its own;
# each round starts 5 s after every run of the one before has finished.
# 15,000 runs in one repetition. With llmstub (LLMSTUB=1) by default: the first
# three nodes request it, the last saves b's and c's replies, nothing waits.
#
#   ./published-bursts.sh                     # WORKFLOW=sequential, the default
#   WORKFLOW=parallel ./published-bursts.sh   # a -> [b, c] -> d
#   BURST_SIZE=100 ./published-bursts.sh      # a quick check
set -euo pipefail
cd "$(dirname "$0")"
burst_size="${BURST_SIZE:-1000}"
# ROUNDS and ROUND_SIZE; the old BATCHES and BATCH_SIZE still work.
export MODE=bursts LLMSTUB="${LLMSTUB:-1}" ROUNDS="${ROUNDS:-${BATCHES:-3}}" BURSTS="${BURSTS:-5}" BURST_INTERVAL="${BURST_INTERVAL:-1}" \
  AFTER_DONE=true INTERVAL="${INTERVAL:-5}"
export ROUND_SIZE=$(( BURSTS * burst_size ))
exec ./run.sh
