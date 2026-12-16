# LangGraph on the chain4 benchmark

LangGraph 1.3.3 with its Postgres checkpointer (`langgraph-checkpoint-postgres` 3.3.0, `AsyncPostgresSaver`), running the same 4-step chain, with the same per-step state writes, as the other engines in this repository, on the same Docker layout: Postgres on 2 CPUs / 2 GB, the app on 2 other CPUs / 2 GB.

## The test

- **Workflow** ([bench.py](bench.py)): a `StateGraph` of four nodes, `job1 → job2 → job3 → job4`. Each node sleeps 10 ms (`asyncio.sleep`) and returns its writes: `job1` a map `{a: 1, b: 2, c: 3}`, `job2` a list `[1, 2, 3]`, which `job3` and `job4` replace with `{a: 10, b: 20, c: 30}` and `[10, 20, 30]`. The critical path is 40 ms.
- **Every step is checkpointed before the next starts**: durability `sync`. `./run.sh` first checks this with `--verify`, which slows the checkpointer down and prints the order of node starts and checkpoint saves for 20 runs.
- **Load**: one burst of 10,000 runs, in each of 3 rounds. LangGraph is a library with no queue: each of 2 processes (one per CPU, since Python runs on one core per process) takes half the runs and keeps 50 going at once, 100 in all, over 50 connections each, 100 in all.
- **Checked**: every run's returned state must be `{map: {a: 10, b: 20, c: 30}, list: [10, 20, 30]}`; a run that isn't counts as failed.
- **Measured**: from the burst's start to the last run's end. Before each round the checkpoint tables are truncated and the database gets `VACUUM ANALYZE`.

## Settings

| | |
| --- | --- |
| Postgres | `postgres:18` (18.6), CPUs 0-1, `cpus: 2`, 2 GB, 1 GB shm; `shared_buffers=512MB`, `effective_cache_size=1536MB`, `work_mem=8MB`, `max_connections=300`, `max_wal_size=4GB`, `checkpoint_timeout=15min`; `synchronous_commit` on (the default) |
| App | `python:3.13-slim`, uvloop, CPUs 2-3, `cpus: 2`, 2 GB |
| Connections | `psycopg_pool` with the settings LangGraph's docs ask for: `autocommit`, `prepare_threshold=0`, `dict_row` |

The versions are pinned in [requirements.txt](requirements.txt), compiled from [requirements.in](requirements.in) with `uv pip compile`.

## How to run it

```bash
./run.sh
```

A quick check:

```bash
ROUNDS=1 SIZE=300 ./run.sh
```

`CONCURRENCY`, `POOL`, `PROCESSES`, `PG_CPUSET`, `APP_CPUSET`, `APP_CPUS` and `BENCH_SUBNET` can be set the same way. Each round appends one JSON object to `results/<stamp>-langgraph.jsonl`:

- `runs`, `finished`, `failed`, `errors`: runs started, finished with the right state, and failed, with the first 3 errors
- `seconds`, `runs_per_s`: from the burst's start to the last run's end
- `latency_ms`: p50 / p90 / p99 of each run's end, from the burst's start; `run_ms`: of each run's own time, from its start to its end
- `app_cores`, `postgres_cores`: CPU used by each container, from its cgroup `cpu.stat`
- `per_run`: commits (`pg_stat_database`), WAL (`pg_current_wal_lsn`), and the rows of each checkpoint table
- `postgres_waits`: busy backends by wait event, sampled from `pg_stat_activity` about every 100 ms
- `memory`: each container's cgroup `memory.current` (page cache included) and `anon` (its processes' own memory), mean and peak, sampled every 0.25 s
