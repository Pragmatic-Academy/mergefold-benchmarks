#!/usr/bin/env bash
# The published configuration (published.sh) under a steadier load: 3
# rounds, each 5 bursts of 1,000 runs 1 s apart, every run started on its
# own; each round starts 5 s after every run of the one before has finished.
# 15,000 runs in one repetition. With llmstub (LLMSTUB=true) by default: steps
# 1-3 request it, step4 saves step2's and step3's replies, nothing waits.
#
#   ./published-bursts.sh
#   SHAPE=parallel ./published-bursts.sh          # n8n: a -> [b, c] -> d
#   WORKFLOW=Parallel ./published-bursts.sh       # Temporal: a -> [b, c] -> d
#   BURST_SIZE=100 ./published-bursts.sh          # a quick check
set -euo pipefail
cd "$(dirname "$0")"
burst_size="${BURST_SIZE:-1000}"
export LLMSTUB="${LLMSTUB:-true}" ROUNDS="${ROUNDS:-3}" BURSTS="${BURSTS:-5}" BURST_INTERVAL="${BURST_INTERVAL:-1}" \
  AFTER_DONE=true INTERVAL="${INTERVAL:-5}" REPS="${REPS:-1}"
export ROUND_SIZE=$(( BURSTS * burst_size ))
SUFFIX=""
if [ "$LLMSTUB" = true ]; then SUFFIX=-llmstub; fi
shape=state; if [ "${SHAPE:-chain}" = parallel ]; then shape=parallel; fi
export TAG="${TAG:-$shape-c100-pg18-2cpu-${ROUNDS}x${BURSTS}x${burst_size}-after-done${SUFFIX}}"
if [ "$shape" = parallel ]; then exec ./published-parallel.sh; else exec ./published.sh; fi
