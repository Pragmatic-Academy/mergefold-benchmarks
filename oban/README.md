# Oban on the chain4 benchmark

Oban 2.24.2 on Postgres 18, running the same 4-step chain, with the same per-step state writes, as the other engines in this repository, on the same Docker layout: Postgres on 2 CPUs / 2 GB, the app on 2 other CPUs / 2 GB.

## The test

- **Workflow** ([lib/oban_bench/chain.ex](lib/oban_bench/chain.ex)): `job1 → job2 → job3 → job4`, four Oban jobs on one queue, `chain`. Every job is the same worker, with its run and its step in its args. Each job sleeps 10 ms ([lib/oban_bench/step.ex](lib/oban_bench/step.ex)), then, in one transaction, writes its step's change to the run's state and inserts the next job. Oban then records the job as completed. The critical path is 40 ms.
- **State**: Oban keeps no state of its own, so each run's state is a `jsonb` row of `bench_oban_states`. `job1` inserts it with `{"map": {"a": 1, "b": 2, "c": 3}}`, `job2` adds `{"list": [1, 2, 3]}`, `job3` and `job4` overwrite each key (`{"map": {"a": 10, "b": 20, "c": 30}}`, `{"list": [10, 20, 30]}`), each with `UPDATE ... SET state = state || $2`.
- **Load**: one burst of 10,000 runs, inserted at once in one transaction (`Oban.insert_all/1`, in chunks of 1,000), measured from the burst's start until the last run's `job4` has completed. The published procedure runs it 3 times, each round in a fresh BEAM on the same database, with `ANALYZE` right before each round.
- **Concurrency**: the `chain` queue runs at most 100 jobs at once, on a pool of 100 connections.
- **Checked**: after every round, every run's state row must equal `{"map": {"a": 10, "b": 20, "c": 30}, "list": [10, 20, 30]}` (`verified`).

## The bursts benchmark

The same harness also runs the other engines' bursts benchmark ([published-bursts.sh](published-bursts.sh)):

- **Two workflows**, `WORKFLOW=sequential` (the chain above) or `WORKFLOW=parallel`, `a → [b, c] → d` ([lib/oban_bench/parallel.ex](lib/oban_bench/parallel.ex)). Open-source Oban has no workflows, so the fork and the join are in the jobs: `a` inserts the state row and both `b`'s and `c`'s jobs; `b` and `c` each update the state and add 1 to the row's `joined` in one `UPDATE`, which the row's lock orders, so the one that commits second sees 2 and inserts `d`'s job; `d` reads the state and checks it holds both branches' writes before writing its own.
- **The join** (`JOIN`, parallel only): `counter`, the default, is the `joined` counter above. `generic` ([lib/oban_bench/join.ex](lib/oban_bench/join.ex)) is what a workflow engine would need: `a` writes how many arrivals the join expects with the state row; each branch inserts one row in `bench_oban_arrivals`, keyed by run, join and branch, with its output, so a branch run again after committing inserts nothing and returns; it then locks the state row and counts the arrivals, and the one that sees them all merges every branch's output into the state (raising if two wrote the same key) and inserts `d`'s job. A branch a conditional edge skips arrives with `Join.skip/5`.
- **No sleeps, a stub LLM** ([../llmstub](../llmstub), `LLM_CALLS=1`, `SLEEP_MS=0`): every step but the last makes one request to llmstub ([lib/oban_bench/llm.ex](lib/oban_bench/llm.ex), over Finch, as Mergefold's harness does). `job2` and `job3`, or `b` and `c`, write their replies to the state; the last step reads the state and saves both under `replies`. Each run's final state is checked for the map, the list and both replies.
- **Bursts** (`MODE=bursts`): 3 rounds, each of 5 bursts of 1,000 runs 1 s apart, every run started on its own (`Oban.insert/1`), by 256 processes at once. Each round starts 5 s after every run of the one before has finished. The results' `bursts` block gives each round's runs/s and the overall rate and CPU over the rounds' own time, without the pauses; for `parallel`, `branches` gives how often `b` and `c` ran at once.

```bash
WORKFLOW=parallel ./published-bursts.sh
WORKFLOW=parallel JOIN=generic ./published-bursts.sh
./published-bursts.sh                    # sequential
BURST_SIZE=100 ./published-bursts.sh     # a quick check
```

All the rounds run in one BEAM, so the RAM figures cover the whole scenario, pauses included.

## Settings

| | |
| --- | --- |
| Postgres | `postgres:18` (18.6), CPUs 0-1, `cpus: 2`, 2 GB, 1 GB shm; `shared_buffers=512MB`, `effective_cache_size=1536MB`, `work_mem=8MB`, `max_connections=300`, `max_wal_size=4GB`, `checkpoint_timeout=15min`; `synchronous_commit` on (the default) |
| App | `elixir:1.20.4-otp-28`, `MIX_ENV=prod`, CPUs 2-3, `cpus: 2`, 2 GB |
| Oban | 2.24.2, `Oban.Engines.Basic`, `Oban.Notifiers.Postgres`, queue `chain` at `OBAN_CONCURRENCY=100`, migrations at version 14 |
| Repo | Ecto SQL 3.15.0, Postgrex 0.23.0, `POOL_SIZE=100`, `POOL_COUNT=1` |

The versions are pinned in [mix.lock](mix.lock). Every setting can be changed from the environment: `PG_CPUSET`, `BENCH_CPUSET`, `BENCH_CPUS`, `PG_MAX_CONNECTIONS`, `OBAN_CONCURRENCY`, `POOL_SIZE`, `POOL_COUNT`, `BENCH_SUBNET` (default `10.213.21.0/24`) and `COMPOSE_PROJECT_NAME` (default `oban-bench`).

## How to run it

Needs Docker (cgroup v2) with at least 14 CPUs for its VM (the memory sampler runs on CPU 13; move it with `SAMPLER_CPUSET`) and `python3` on the host.

```bash
./run.sh
```

[run.sh](run.sh):

1. waits for a quiet machine: no other container above 10% CPU and a load average under 6 (`QUIET=0` skips it, `LOAD_MAX` changes it);
2. removes any earlier containers and volumes (`docker compose down -v`), starts Postgres, fetches the dependencies, compiles, and creates the database and its tables (`mix oban_bench.setup`);
3. runs a 300-run smoke round (`SMOKE`), into `results/<stamp>-smoke.jsonl`;
4. starts a sampler container that records every container's cgroup `memory.current` and `memory.stat` (`anon`, `file`) every 0.25 s;
5. runs `ROUNDS` (default 3) bursts of `SIZE` (default 10,000) runs, each one `ANALYZE`d right before and in a fresh BEAM (`mix oban_bench.run --engine oban --mode burst --batch-size 10000`), appending each to `results/<stamp>.jsonl`;
6. prints Postgres's settings, the rounds as Markdown tables (`mix oban_bench.report`) and the RAM figures ([mem.py](mem.py)), then removes its containers and volumes.

A quick check:

```bash
SIZE=300 ROUNDS=1 ./run.sh
```

Each round's own output is in `results/<stamp>-round-<n>.log`: the profiler's log, a line per second, then the round's summary. With runs this short (under a second), `commits` and `tuples_inserted` can read 0: Postgres reports them from each backend at most once a second, so they lag; over a 10,000-run round the lag is negligible.

## The results

One JSON object per round in `results/<stamp>.jsonl`:

- `label`, `engine` (`oban`), `mode` (`burst`), `options`: the `mix oban_bench.run` options.
- `runs`, `unfinished`: the runs started, and those that didn't finish within `--drain` (300 s).
- `window_s`: the measured time, from the burst's start to the last run's end.
- `runs_per_s`, `tasks_per_s`: runs (and jobs) finished per second over `window_s`.
- `latency_ms`: each run's time from the burst's start to its `job4` completing: `mean`, `min`, `p50`, `p90`, `p99`, `max`.
- `overhead_ms`: the latency less the 40 ms critical path.
- `hop_names`, `hops_ms`: where a run's time went, each a distribution like `latency_ms`:
  - `start`: inserting the burst
  - `pickup`: from the insert returning to `job1` starting
  - `job1_job2`, `job2_job3`, `job3_job4`: from a job's sleep ending to the next one's starting (its state write and insert, its completion, the next one's claim)
  - `finish`: from `job4`'s sleep ending to its completion
- `verified`: `checked` runs, and how many ended with the `wrong` state.
- `per_run`: Postgres's `commits`, `tuples_inserted` and WAL (`wal_kb`) per finished run.
- `cost`: what the round cost:
  - `seconds`, `jobs`, `failed_jobs`, `finished`, `failed_invokes`
  - `commits`, `tuples_inserted` (from `pg_stat_database`) and `wal_bytes` (`pg_current_wal_lsn` before and after)
  - `bench_cores`, `pg_cores`: CPU used by the app's and Postgres's containers, in cores, from each cgroup's `cpu.stat`
  - `backlog_max`, `oldest_age_max_s`: the most jobs available or executing, and the oldest one's age, sampled every second
  - `running_mean`, `running_max`, `producer_mailbox_mean`, `producer_mailbox_max`: the queue producer's running jobs and mailbox, sampled every 100 ms
  - `profile`: the whole round's profile, as the log's last entry: per job step its rate, queries, time queued, and time in the sleep, SQL, pool wait and the rest; the producer's claims; what Postgres's busy backends waited on (`pg_stat_activity`, sampled every 100 ms); and the statements that took the most time
- `settings`: Oban's (`queue`, `queues`, `oban`, `engine`, `notifier`), `sleep_ms`, `critical_path_ms`, `pool_size`, `pool_count`.
- `node`: the app's schedulers, cgroup CPU limit and set, OTP and Elixir versions.
- `postgres`: its version, settings that bear on the test, and cgroup CPU limit and set.

`mem.py` prints, for the app and for Postgres, the mean `memory.current` over each round's measured window (averaged over the rounds), the highest `memory.current` during any round, and the mean `anon` (processes' own memory, without page cache).
