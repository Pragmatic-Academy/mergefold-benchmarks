# n8n on the chain4 and parallel benchmarks

n8n 3.5.6 in queue mode, run on the same test and the same Docker layout as the other engines in this repository, so the numbers compare directly. The published numbers are in [../README.md](../README.md), and their raw results in [../results/n8n](../results/n8n).

## The tests

Two scenarios, on the same setup:

- **Sequential** (the default, and the published run): `step1 → step2 → step3 → step4`, described below.
- **Parallel**: `a → [b, c] → d`, described in [The parallel scenario](#the-parallel-scenario). Everything else (load, concurrency, settings, measurements) is the same.

### The sequential scenario

- **Workflow** ([workflow/chain4-state.json](workflow/chain4-state.json), written by [scripts/make-workflow.js](scripts/make-workflow.js) with `STATE=true`): a Webhook trigger, then `step1 → step2 → step3 → step4`, one n8n workflow with 4 Code nodes. Each step awaits a 10 ms timer (`await new Promise(r => setTimeout(r, 10))`) and passes the run's id on, adding its name to a trail and its own start and end times. The Wait node isn't used. The critical path is 40 ms.
- **Each step writes to the run's state**, as in every engine here: step1 writes a map `{a: 1, b: 2, c: 3}` and step2 a list `[1, 2, 3]`, which step3 and step4 replace with `{a: 10, b: 20, c: 30}` and `[10, 20, 30]`. Every run's final state is checked. Without `STATE=true` the steps write nothing but the trail ([workflow/chain4.json](workflow/chain4.json)).
- **Every step is recorded in Postgres as it finishes.** `EXECUTIONS_DATA_SAVE_ON_PROGRESS=true` makes n8n save the execution's data after each node, as the other engines save each step. n8n's default saves once, when the run ends.
- **Load**: one burst of 10,000 runs, 40,000 steps, in each of 3 repetitions. ([run.sh](run.sh) can also send several rounds, `ROUNDS` of them, `INTERVAL` s apart.) Each run is one `POST /webhook/chain4` with `{"run": "b<round>-<i>"}`. The load generator ([scripts/scenario.js](scripts/scenario.js), Node's `http` with a keep-alive agent of 256 sockets) sends a whole round at once, from its own container on its own CPUs. The webhook answers once the execution is created and queued (`responseMode: onReceived`).
- **Concurrency**: 100 executions at once in total, 2 workers × `--concurrency=50`. In queue mode, an n8n worker runs a whole execution in one slot, node after node, so 100 slots means 100 steps running at once at most.
- **Measured** for every run, from its own round's start: the time until n8n records its execution finished (`stoppedAt`). The run is then split, using n8n's own per-node `startTime` and `executionTime` and the times each step wrote, into:
  - webhook intake
  - the Bull queue
  - the worker loading the execution
  - each node
  - each node-to-node hop
  - the final save

### The parallel scenario

- **Workflow** ([workflow/parallel-state.json](workflow/parallel-state.json), written by [scripts/make-workflow.js](scripts/make-workflow.js) with `SHAPE=parallel`): a Webhook trigger (`POST /webhook/parallel`), then Code node `a`, whose output goes to both `b` and `c`. Both feed a Merge node, `join` (mode `append`, 2 inputs: b on input 1, c on input 2), which waits for both and hands their two items to `d`, so `d` runs once per run. `a`, `b`, `c` and `d` each await a 10 ms timer and add to the trail and timestamps as in the chain. The critical path is 30 ms if `b` and `c` run at the same time, 40 ms if not.
- **State writes**: `a` writes the map `{a: 1, b: 2, c: 3}`, `b` the list `[1, 2, 3]`, `c` the map `{a: 10, b: 20, c: 30}` and `d` the list `[10, 20, 30]`. The final state must be `{map: {a: 10, b: 20, c: 30}, list: [10, 20, 30]}`.
- **The join merges the branches' states.** n8n has no state shared between branches: each branch carries its own copy in its item. `d` merges the two copies key by key, the latest write winning (each step records when it wrote each key), so `list` comes from `b` and `map` from `c`. Before writing, `d` checks that it has `b`'s list `[1, 2, 3]` and `c`'s map `{a: 10, b: 20, c: 30}`, and throws if not, which fails the run.
- **n8n runs the branches one after the other.** With execution order `v1` (n8n's default since 1.0, and this workflow's setting), one execution runs on one worker slot, one node at a time: `a`'s output goes to `b` first, `b` runs and reaches `join`, which waits; then `c` runs, then `join`, then `d`. `b` and `c` never run at the same time within a run. Nothing here works around that: the analysis measures when `b` and `c` ran and reports how much they overlapped (mean overlap, and the share of runs where they did).
- **Checks** for each run, in place of the chain's: `a`, `b`, `c`, `d` and `join` each ran exactly once, successfully; `b` and `c` started after `a` ended; `join` started after both ended, and `d` after `join`; the trail is `a, b, c, d`; the final state is as above. The hops are the parallel workflow's: `a → b`, `b → c`, `a → c`, the later branch's end to `join`, `join` itself, `join → d`, and `d` to the run's end.

## Setup

| | |
|---|---|
| Machine | Apple M4 Max, Docker Desktop's Linux VM, the same as the other engines' runs |
| Postgres | 18.6 (`postgres:18`), CPUs 0-1 (`cpuset`, `cpus: 2`), 2 GB, `shared_buffers=512MB`, `effective_cache_size=1536MB`, `work_mem=8MB`, `max_connections=300`, `max_wal_size=4GB`, `checkpoint_timeout=15min`, `synchronous_commit=on`. One addition: `shared_preload_libraries=pg_stat_statements` |
| Engine | `n8nio/n8n` 3.5.6 (Node 26), one container on CPUs 2-3 (`cpuset`, `cpus: 2`), 2 GB, running every n8n process: the main process and 2 workers, each worker with its JavaScript task runner as a child process ([engine/start.sh](engine/start.sh)) |
| Redis | 7 (`redis:7-alpine`), Bull's queue, CPU 6 (`cpus: 1`), 1 GB, no persistence |
| Load generator and samplers | the n8n image's Node with its `pg`, `ioredis` and `flatted` packages, CPUs 8-11 |
| Postgres pool | 100 connections in all: 25 for the main process, 37 for each worker (`DB_POSTGRESDB_POOL_SIZE` is per process) |

### Non-default n8n settings, and why

| Setting | Value | Why |
|---|---|---|
| `EXECUTIONS_MODE` | `queue` | Workers take executions from a Bull queue in Redis; the main process only receives webhooks and enqueues. This is n8n's scaling mode. |
| `QUEUE_BULL_REDIS_HOST` | `redis` | Bull's Redis. Every other Bull setting is the default: prefix `bull`, lock duration 60 s, renew 10 s, stalled check 30 s, completed and failed jobs removed at once. |
| `n8n worker --concurrency` | 50, with 2 workers | 100 slots in all, as 100 steps run at once in the other engines. More workers don't fit in 2 GB: each idle worker takes about 265 MB and its task runner about 115 MB. |
| `EXECUTIONS_DATA_SAVE_ON_PROGRESS` | `true` | Saves the execution's data after each node, so each step is recorded as it finishes. The default (`false`) saves once at the end. |
| `EXECUTIONS_DATA_SAVE_ON_SUCCESS`, `_ON_ERROR` | `all` | The defaults, set explicitly: every execution's data is kept. |
| `EXECUTIONS_DATA_PRUNE_MAX_COUNT` | `0` (no limit) | The default keeps only the newest 10,000 executions, and the checks need every one. Pruning by age stays on (`EXECUTIONS_DATA_PRUNE=true`, 336 h); it never fires during a test. |
| `N8N_RUNNERS_MAX_CONCURRENCY` | 50 | Code nodes run in each worker's task runner, which by default runs 10 tasks at once. That would leave 40 of each worker's 50 slots waiting for the runner. |
| `N8N_RUNNERS_BROKER_PORT` | 5680, 5681, … | One per worker: all the processes share a container, and each one's task broker needs its own port. |
| `DB_POSTGRESDB_POOL_SIZE` | 25 main, 37 per worker | 100 in all, as for the other engines. The default is 2 per process. |
| Binary data mode | `database` (the queue-mode default) | Left as is: the workflow has no binary data. |
| `N8N_DIAGNOSTICS_ENABLED`, `N8N_VERSION_NOTIFICATIONS_ENABLED`, `N8N_TEMPLATES_ENABLED`, `N8N_PERSONALIZATION_ENABLED`, banners | `false` | No calls home and no UI extras during the test, as in production hardening. |
| `NODE_ENV=production`, `N8N_LOG_LEVEL=info`, `N8N_ENCRYPTION_KEY` | | Production settings; queue mode needs the same encryption key in every process. |

## How to run it

Needs Docker with about 8 GB and 12 CPUs for the VM; the CPU sets can be moved with `PG_CPUSET`, `ENGINE_CPUSET`, `REDIS_CPUSET` and `TOOLS_CPUSET`.

The published run, 3 repetitions of one burst of 10,000:

```bash
./published.sh
```

[published.sh](published.sh) sets the published configuration and calls [run.sh](run.sh), whose own defaults are an older setup (Postgres 17, the engine on 4 CPUs, 2 × 25 slots, 3 rounds 5 s apart, no state). Each repetition starts from an empty database and Redis (`docker compose down -v`), runs `VACUUM ANALYZE` (`ANALYZE=true`) and writes `results/<stamp>-<tag>-<n>.json`, plus the engine's log; the script ends by printing the repetitions as Markdown tables. A quick check:

```bash
ROUND_SIZE=500 REPS=1 ./published.sh
```

The parallel scenario, in the same configuration, 3 repetitions of one burst of 10,000:

```bash
./published-parallel.sh
ROUND_SIZE=500 REPS=1 ./published-parallel.sh   # a quick check
```

[published-parallel.sh](published-parallel.sh) is [published.sh](published.sh) with `SHAPE=parallel`, which makes [run.sh](run.sh) load [workflow/parallel-state.json](workflow/parallel-state.json) and the analysis check it (`SHAPE=parallel` always keeps a state). Its results are tagged `parallel-c100-pg18-2cpu-1x10000`. After the last repetition, run.sh removes its containers, network and volume (`docker compose --profile tools down -v`), also on a failure.

To regenerate the workflows:

```bash
node scripts/make-workflow.js                  # workflow/chain4.json
STATE=true node scripts/make-workflow.js       # workflow/chain4-state.json
SHAPE=parallel node scripts/make-workflow.js   # workflow/parallel-state.json
```

To print any result files as tables:

```bash
docker compose run --rm -T tools scripts/report.js results/<file>.json results/<file>.json
```

What each scenario does ([scripts/scenario.js](scripts/scenario.js)):

1. Checkpoints and resets `pg_stat_statements`, `pg_stat_database` and `pg_stat_wal`.
2. Samples every 100 ms:
   - busy Postgres backends by wait event, from `pg_stat_activity`
   - Bull's `active` and `wait` lists, from Redis
3. Samples every second:
   - every container's cgroup `cpu.stat`, `memory.current` and `memory.stat`
   - each n8n process's `/proc/<pid>/stat`, which [engine/start.sh](engine/start.sh) writes to `.procstat/`
4. Fires the rounds, then waits for every execution's `stoppedAt`.
5. Reads every execution back and decodes their run data (n8n stores it as `flatted` JSON). It checks:
   - every run id `b<round>-<i>` appears exactly once
   - status is `success`
   - each step ran exactly once, successfully, in order: n8n's run data, the trail the steps wrote, and the timestamps all agree
   - with `STATE=true`, the run's final state is `{map: {a: 10, b: 20, c: 30}, list: [10, 20, 30]}`
   - with `SHAPE=parallel`, the parallel scenario's checks instead of the order of the chain's steps, and how much `b` and `c` overlapped
