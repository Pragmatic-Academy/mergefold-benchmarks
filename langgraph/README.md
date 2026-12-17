# LangGraph on the chain4 benchmark

LangGraph 1.3.3 with its Postgres checkpointer (`langgraph-checkpoint-postgres` 3.3.0, `AsyncPostgresSaver`), running the same two workflows, with the same per-step state writes, as the other engines in this repository, on the same Docker layout: Postgres on 2 CPUs / 2 GB, the app on 2 other CPUs / 2 GB.

## The test

Two workflows ([bench.py](bench.py)), each a `StateGraph` of four nodes. Each node sleeps 10 ms (`asyncio.sleep`) and returns its writes.

- **Sequential** (`--workflow chain`, the default): `job1 → job2 → job3 → job4`. `job1` writes a map `{a: 1, b: 2, c: 3}` and `job2` a list `[1, 2, 3]`, which `job3` and `job4` replace with `{a: 10, b: 20, c: 30}` and `[10, 20, 30]`. The critical path is 40 ms.
- **Parallel** (`--workflow parallel`): `a → [b, c] → d`. `a` writes the map; then `b` writes the list `[1, 2, 3]` and `c` replaces the map with `{a: 10, b: 20, c: 30}`, at the same time; `d` runs once, after both (`add_edge(["b", "c"], "d")`), checks that it sees both their writes, and replaces the list with `[10, 20, 30]`. The critical path is 30 ms. Every run is also checked to have run each node once, `b` and `c` after `a` ended, and `d` after both ended; the result reports how long `b` and `c` overlapped (`b_c_overlap_ms`).
- **Every step is checkpointed before the next starts**: durability `sync`. `./run.sh` first checks this with `--verify`, which slows the checkpointer down and prints the order of node starts and checkpoint saves for 20 runs.
- **Load**: one burst of 10,000 runs, in each of 3 repetitions. LangGraph is a library with no queue: each of 2 processes (one per CPU, since Python runs on one core per process) takes half the runs and keeps 50 going at once, 100 in all, over 50 connections each, 100 in all.
- **Checked**: in both workflows, every run's returned state must be `{map: {a: 10, b: 20, c: 30}, list: [10, 20, 30]}`; a run that isn't counts as failed.
- **Measured**: from the burst's start to the last run's end. Before each repetition the checkpoint tables are truncated and the database gets `VACUUM ANALYZE`.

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

```bash
WORKFLOW=parallel ./run.sh
```

A quick check:

```bash
REPS=1 SIZE=300 ./run.sh
```

`CONCURRENCY`, `POOL`, `PROCESSES`, `PG_CPUSET`, `APP_CPUSET`, `APP_CPUS` and `BENCH_SUBNET` can be set the same way. Each repetition appends one JSON object to `results/<stamp>-langgraph-<workflow>.jsonl`:

- `runs`, `finished`, `failed`, `errors`: runs started, finished with the right state, and failed, with the first 3 errors
- `seconds`, `runs_per_s`: from the burst's start to the last run's end; with `MODE=bursts` and `AFTER_DONE=true`, each round's such time summed, without the pauses between rounds. `elapsed_s`: the whole scenario, pauses included
- `latency_ms`: p50 / p90 / p99 of each run's end, from the burst's start; `run_ms`: of each run's own time, from its start to its end
- `cpu.app`, `cpu.postgres`: cores used by each container, from its cgroup `cpu.stat`, sampled every 0.25 s. `cores` counts only the busy time (with `AFTER_DONE=true`, each round's first burst to its last run's end), with the counters interpolated at those edges, as the n8n and Temporal harnesses do; `cores_elapsed` is over the whole scenario, pauses included
- `per_run`: commits (`pg_stat_database`), WAL (`pg_current_wal_lsn`), and the rows of each checkpoint table
- `postgres_waits`: busy backends by wait event, sampled from `pg_stat_activity` about every 100 ms
- `memory`: each container's cgroup `memory.current` (page cache included) and `anon` (its processes' own memory), mean and peak, sampled every 0.25 s

## llmstub and the bursts load

- **`LLMSTUB=1`** runs the workflow with no waits, as in the n8n and Temporal harnesses' llmstub runs. The first three nodes (`job1`..`job3`, or `a`, `b` and `c`) each make one `POST /v1/messages` to llmstub ([../llmstub](../llmstub), 1 CPU on CPU 7, 1 GB) instead of sleeping, and pass the reply on. The last node (`job4`, or `d`) makes no request: it checks that `b`'s and `c`'s replies arrived and saves them to the state under `replies`. Every run's final state must hold the usual map and list, plus `replies.b` and `replies.c`, both non-empty. Works with `WORKFLOW=sequential` (the default) and `WORKFLOW=parallel`.
- **`MODE=bursts`** (`MODE=batch`, one batch of `SIZE` runs per repetition, is the default) gives the load generator the n8n and Temporal harnesses' options (`--bursts`, `--burst-interval`, `--after-done`, with `--batches`, `--batch-size` and `--interval`). Each of `ROUNDS` (3) rounds is `BURSTS` (5) bursts of `ROUND_SIZE / BURSTS` (5,000 / 5) runs, `BURST_INTERVAL` (1) s apart, each run put on its own on its process's queue, which the `CONCURRENCY` slots take runs from. With `AFTER_DONE=true` (the default), each round starts `INTERVAL` (5) s after every run of the one before has finished; with `AFTER_DONE=false`, rounds start `INTERVAL` s apart. A run's latency counts from its burst's start. One container run does every round, so there is one repetition unless `REPS` says. The old `BATCHES` and `BATCH_SIZE` still work. The result has one entry per round (under the `batches` key: seconds, runs/s, latency); with `AFTER_DONE=true` its overall runs/s counts only the time the rounds ran, not the pauses.
- **[published-bursts.sh](published-bursts.sh)** is the other harnesses' `published-bursts.sh`: 3 rounds of 5 bursts of 1,000 runs, 1 s apart, 5 s after each round has finished, with llmstub.

```bash
./published-bursts.sh                       # WORKFLOW=sequential, 3 x 5 x 1,000
WORKFLOW=parallel ./published-bursts.sh
BURST_SIZE=100 ./published-bursts.sh        # a quick check
```
