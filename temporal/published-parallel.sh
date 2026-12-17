#!/usr/bin/env bash
# The parallel scenario, in the published configuration: a → [b, c] → d (the
# Parallel workflow), each step writing to the run's state, one burst of
# 10,000 runs, 3 repetitions, 100 activity slots, Postgres 18 with 300
# connections allowed, the engine on 2 CPUs, and VACUUM ANALYZE before each
# burst. The same setup as published.sh, but for the workflow.
set -euo pipefail
cd "$(dirname "$0")"
# LLMSTUB=true: a, b and c each one request to llmstub instead of a 10 ms
# sleep, d no wait and saving b's and c's replies; results tagged -llmstub.
SUFFIX=""
if [ "${LLMSTUB:-false}" = true ]; then SUFFIX=-llmstub; fi
export PG_IMAGE=postgres:18 PG_DATA=/var/lib/postgresql PG_MAX_CONNECTIONS=300 \
  ENGINE_CPUSET=2-3 ENGINE_CPUS=2 ACTIVITY_SLOTS=100 WORKFLOW=Parallel ANALYZE=true
ROUNDS="${ROUNDS:-${BATCHES:-1}}" ROUND_SIZE="${ROUND_SIZE:-${BATCH_SIZE:-10000}}" REPS="${REPS:-3}" \
  TAG="${TAG:-parallel-c100-pg18-2cpu-1x10000${SUFFIX}}" exec ./run.sh
