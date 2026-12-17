#!/usr/bin/env bash
# The n8n, Temporal and LangGraph harnesses' published-bursts.sh load on
# Oban: 3 rounds, each 5 bursts of 1,000 runs 1 s apart, every run started on
# its own; each round starts 5 s after every run of the one before has
# finished. 15,000 runs in one BEAM. With llmstub (LLM_CALLS=1) by default:
# the steps before the last request it, the last saves b's and c's replies,
# nothing waits (SLEEP_MS=0).
#
#   ./published-bursts.sh                     # WORKFLOW=sequential, the default
#   WORKFLOW=parallel ./published-bursts.sh   # a -> [b, c] -> d
#   BURST_SIZE=100 ./published-bursts.sh      # a quick check
set -euo pipefail
cd "$(dirname "$0")"
burst_size="${BURST_SIZE:-1000}"
export MODE=bursts WORKFLOW="${WORKFLOW:-sequential}" LLM_CALLS="${LLM_CALLS:-1}" \
  ROUNDS="${ROUNDS:-3}" BURSTS="${BURSTS:-5}" BURST_INTERVAL="${BURST_INTERVAL:-1}" INTERVAL="${INTERVAL:-5}"
if [ "$LLM_CALLS" = 1 ]; then export SLEEP_MS="${SLEEP_MS:-0}"; fi
export SIZE=$(( BURSTS * burst_size ))
exec ./run.sh
