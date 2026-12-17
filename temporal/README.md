# Temporal on the chain4 and parallel benchmarks

Temporal 1.32.1, self-hosted on Postgres, run on the same test and the same Docker layout as the other engines in this repository, so the numbers compare directly. The published numbers are in [../README.md](../README.md), and their raw results in [../results/temporal](../results/temporal). "Raw" Temporal: the server and a Go SDK worker, with no framework on top.

## The tests

There are two scenarios, the same in every engine here: the sequential one, a chain of 4 steps, which the published numbers use, and the parallel one, where two of the 4 steps run at once.

### Sequential (the default)

- **Workflow** ([chain/chain.go](chain/chain.go), `Chain4State`): `step1 → step2 → step3 → step4`, one Temporal workflow whose 4 steps are 4 activities, each registered under its own name. Each step sleeps 10 ms (`time.Sleep`) and adds its name to a trail; the workflow schedules the next step only once the one before it has completed. The critical path is 40 ms.
- **Each step writes to the run's state**, as in every engine here: step1 returns a map `{a: 1, b: 2, c: 3}` and step2 a list `[1, 2, 3]`, which step3 and step4 replace with `{a: 10, b: 20, c: 30}` and `[10, 20, 30]`; the workflow merges each step's writes into its state and returns it. Every run's final state is checked. The `Chain4` workflow (`WORKFLOW=Chain4`) writes nothing but the trail.
- **Every step is a unit of work the engine schedules and records.** Each activity is scheduled by a workflow task, dispatched to the worker through matching (or eagerly, see below), and recorded in the run's history: `ActivityTaskScheduled`, `ActivityTaskStarted` and `ActivityTaskCompleted`, each written to Postgres in a transaction of its own before the run moves on. Between two steps the workflow itself runs: the step's completion schedules a workflow task, the worker runs it, and its completion schedules the next step. A run is 4 activity tasks and 5 workflow tasks.
- **Load**: one burst of 10,000 runs, 40,000 steps, in each of 3 repetitions. ([run.sh](run.sh) can also send several rounds, `ROUNDS` of them, `INTERVAL` s apart.) Each run is one `StartWorkflowExecution` with workflow id `b<round>-<i>`, sent through the Go SDK client by the load generator ([cmd/bench/scenario.go](cmd/bench/scenario.go)), from its own container on its own CPUs, 256 calls in flight at a time. A call returns once the run is created and its first workflow task scheduled.
- **Concurrency**: 100 steps at once in total. The worker has 100 activity slots (a fixed-size slot supplier): at most 100 activities run at once. Workflow tasks, the engine's own bookkeeping between steps, have their own slots (1,000, the SDK's default); they never run a step.
- **Measured** for every run, from its own round's start: the time until its history records `WorkflowExecutionCompleted`. Each run's history, read back after the scenario, gives the server's time for every event, and each step returns its own clock readings, so a run's time splits into:
  - waiting for step1: the start call, the first workflow task waiting and running, step1 waiting to be dispatched, and the worker starting it
  - each hop between steps: the step's completion being recorded, the workflow task waiting and running on the worker, the next step waiting to be dispatched, and the worker starting it
  - from step4's end to the run recorded as finished

### Parallel

- **Workflow** ([chain/chain.go](chain/chain.go), `Parallel`, run with `WORKFLOW=Parallel`): `a → [b, c] → d`, one Temporal workflow whose 4 steps are 4 activities named `a`, `b`, `c` and `d`. Each sleeps 10 ms, as in the chain. Once `a` has completed, one workflow task schedules `b` and `c` together; `d` is scheduled only once both have completed. The critical path is 30 ms; a run is still 4 activities.
- **Each step writes to the run's state**, with the chain's values: `a` writes the map `{a: 1, b: 2, c: 3}`, `b` the list `[1, 2, 3]`, `c` the map `{a: 10, b: 20, c: 30}` and `d` the list `[10, 20, 30]`. The workflow merges `a`'s writes, then `b`'s and `c`'s, and passes the state to `d`. Before writing, `d` checks that the state it received holds `b`'s list `[1, 2, 3]` and `c`'s map `{a: 10, b: 20, c: 30}`; if not, it fails without a retry, and the run fails with it, which the checks count. The final state is `{map: {a: 10, b: 20, c: 30}, list: [10, 20, 30]}`, as in the chain.
- **Load, concurrency and setup**: as in the sequential scenario. A run is 4 activity tasks and usually 4 workflow tasks: the start, the fork after `a`, the join after `b` and `c` (one workflow task when both completions arrive before it starts, two otherwise) and the finish.
- **Measured**: each run's time from its round's start, split into waiting for `a`; the fork, from `a`'s end to `b`'s and `c`'s starts (`a`'s completion recorded, the workflow task waiting and running, each step dispatched and started); the join, the earlier of `b` and `c` waiting for the later to end, then the later's completion recorded, the workflow task, and `d` dispatched and started; and from `d`'s end to the run recorded as finished. The result also gives how long `b`'s and `c`'s code overlapped in each run, the share of runs where they overlapped at all, and the gap between their starts, which show that they did run at once.

## Setup

| | |
|---|---|
| Machine | Apple M4 Max, Docker Desktop's Linux VM, the same as the other engines' runs |
| Postgres | 18.6 (`postgres:18`), CPUs 0-1 (`cpuset`, `cpus: 2`), 2 GB, `shared_buffers=512MB`, `effective_cache_size=1536MB`, `work_mem=8MB`, `max_connections=300`, `max_wal_size=4GB`, `checkpoint_timeout=15min`, `synchronous_commit=on`. One addition: `shared_preload_libraries=pg_stat_statements`. Visibility is in Postgres too: no Elasticsearch |
| Engine | `temporalio/server` 1.32.1, one container on CPUs 2-3 (`cpuset`, `cpus: 2`), 2 GB, running every process: the frontend, history, matching and internal worker services, one process each, and the benchmark's Go SDK worker ([engine/start.sh](engine/start.sh)) |
| Load generator and samplers | the `bench` binary in Temporal's admin-tools image, CPUs 8-11 |
| Postgres pool | 100 connections in all, split by process: history 50 + 10 for visibility, matching 20 + 1, frontend 10 + 5, internal worker 2 + 2 |

### Non-default settings, and why

| Setting | Value | Why |
|---|---|---|
| Dynamic config | [engine/dynamicconfig/bench.yaml](engine/dynamicconfig/bench.yaml) | Temporal's per-host rate limits (requests and persistence calls per second) are sized for a cluster of many hosts; on one host the stock values cap the test well below what the host can do. They are raised so that CPU, Postgres and the worker's slots decide throughput. `DYNAMIC_CONFIG=stock` runs with [Temporal's own](engine/dynamicconfig/stock.yaml). |
| History shards | 512 | The Docker image's default is 4, which serializes the history service's writes. |
| Activity slots | 100 | 100 steps at once, as in the other engines. Workflow tasks have their own 1,000 slots (the SDK's default); they never run a step. |
| Pollers | autoscaling | The SDK's default is 2 per task type. |
| Eager activities | on | The SDK's default: a workflow task's completion can hand the next activity straight to the worker. |
| Each process's `GOMEMLIMIT` | history 1000 MiB, matching and frontend 200 MiB, internal worker 120 MiB, SDK worker 350 MiB | So that every process's garbage collector keeps the container within 2 GB. |

## How to run it

Needs Docker with about 8 GB and 12 CPUs for its VM; the CPU sets can be moved with `PG_CPUSET`, `ENGINE_CPUSET` and `TOOLS_CPUSET`.

The published run, the sequential scenario, 3 repetitions of one burst of 10,000:

```bash
./published.sh
```

The parallel scenario in the same configuration, with the `Parallel` workflow and the tag `parallel-c100-pg18-2cpu-1x10000`:

```bash
./published-parallel.sh
```

[published.sh](published.sh) sets the published configuration and calls [run.sh](run.sh), whose own defaults are an older setup (Postgres 17, the engine on 4 CPUs, 50 activity slots, 3 rounds 5 s apart, no state). It builds the two images ([Dockerfile](Dockerfile)). Each repetition starts from an empty database (`docker compose down -v`), creates Temporal's schemas with Temporal's own `temporal-sql-tool` ([engine/schema.sh](engine/schema.sh)), starts the engine ([engine/start.sh](engine/start.sh)), which registers the `bench` namespace, runs `VACUUM ANALYZE` on both databases (`ANALYZE=true`), and sends the burst. Each repetition writes `results/<stamp>-<tag>-<n>.json`, plus the engine's log; the script ends by printing the repetitions as Markdown tables. Both scripts take `ROUNDS`, `ROUND_SIZE`, `REPS` and `TAG` from the environment. A quick check of each:

```bash
ROUND_SIZE=500 REPS=1 ./published.sh
ROUND_SIZE=500 REPS=1 ./published-parallel.sh
```

To print any result files as tables:

```bash
docker compose --profile tools run --rm -T --no-deps tools report results/<file>.json results/<file>.json
```

What each scenario does (`bench scenario`, [cmd/bench](cmd/bench)):

1. Checkpoints, resets `pg_stat_statements`, and snapshots `pg_stat_database`, `pg_stat_wal` and every Temporal process's Prometheus metrics.
2. Samples every 100 ms:
   - busy Postgres backends by wait event, and those idle in a transaction, from `pg_stat_activity`
   - the worker's activity and workflow-task slots: in use, and reserved for a poll (in the worker, [cmd/bench/worker.go](cmd/bench/worker.go))
3. Samples every second:
   - every container's cgroup `cpu.stat`, `memory.current` and `memory.stat`
   - each engine process's `/proc/<pid>/stat` and memory, which [engine/start.sh](engine/start.sh) writes to a shared volume
4. Fires the rounds, then waits until Temporal's `current_executions` table shows every run closed.
5. Reads every history back through the frontend, and the worker's own records: every step execution it ran, and when each slot was taken and freed. It checks:
   - every run `b<round>-<i>` exists and completed
   - in the sequential scenario:
     - each run scheduled exactly `step1`, `step2`, `step3`, `step4`, in that order, each completed on its first attempt, each starting after the one before it ended
     - the worker ran each step of each run exactly once, and the trail each step returned is the steps so far in order
     - with `Chain4State`, the run's final state is `{map: {a: 10, b: 20, c: 30}, list: [10, 20, 30]}`
   - in the parallel scenario:
     - each run scheduled `a`, `b`, `c` and `d` exactly once each, and each completed
     - the worker ran each step of each run exactly once, and each returned the trail it should (`b` after `a`, `c` after `a`, `d` after `a`, `b`, `c`)
     - `b` and `c` each started after `a` ended, and `d` after both `b` and `c` ended, by the steps' own clocks and by the history's
     - the run's final state is `{map: {a: 10, b: 20, c: 30}, list: [10, 20, 30]}`; a run whose `d` found `b`'s or `c`'s writes missing has failed, and is counted as failed with `d`'s message among the examples
