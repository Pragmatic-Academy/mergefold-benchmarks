#!/usr/bin/env bash
# The run published on mergefold.io: one burst of 10,000 runs, 3 repetitions,
# each step writing to the run's state (STATE), 2 workers x 50 slots,
# Postgres 18 with 300 connections allowed, the engine on 2 CPUs, and
# VACUUM ANALYZE before each burst.
set -euo pipefail
cd "$(dirname "$0")"
export N8N_VERSION=3.5.6 PG_IMAGE=postgres:18 PG_DATA=/var/lib/postgresql PG_MAX_CONNECTIONS=300 \
  ENGINE_CPUSET=2-3 ENGINE_CPUS=2 WORKERS=2 WORKER_CONCURRENCY=50 STATE=true ANALYZE=true
BATCHES=1 BATCH_SIZE=10000 REPS=3 TAG=state-c100-pg18-2cpu-1x10000 exec ./run.sh
