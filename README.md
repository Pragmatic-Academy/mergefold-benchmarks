# Mergefold benchmarks

The numbers on [mergefold.io](https://mergefold.io), with their raw results, and the scripts that ran each engine compared with it: Oban, LangGraph, n8n and Temporal.

## The test

The same workflow on every engine:

- **Four steps in a row**, `job1 → job2 → job3 → job4`. Each step sleeps 10 ms, so a run can't finish in less than 40 ms.
- **Each step writes to the run's state.** `job1` writes a map `{a: 1, b: 2, c: 3}` and `job2` a list `[1, 2, 3]`; `job3` and `job4` replace them with `{a: 10, b: 20, c: 30}` and `[10, 20, 30]`. Each engine saves every step's writes to Postgres as the step finishes, and each run's final state is checked.
- **One burst of 10,000 runs**, all started at once, 40,000 steps in all. At most 100 steps run at once, over 100 Postgres connections.
- **Three rounds.** Each number below is the mean of the three.

## Setup

| | |
|---|---|
| Machine | Apple M4 Max, Docker Desktop's Linux VM |
| Postgres | 18.6, CPUs 0-1 (2 CPUs), 2 GB. `shared_buffers=512MB`, `effective_cache_size=1536MB`, `work_mem=8MB`, `max_connections=300`, `max_wal_size=4GB`, `checkpoint_timeout=15min`, and `synchronous_commit` on: every commit is flushed to disk. `ANALYZE` before each round |
| Engine | CPUs 2-3 (2 CPUs), 2 GB: every process of the engine in one container |
| Measured | 16 December 2026 |

## Results

| Engine | Runs/s | All done in | Latency p50 / p99 | Commits per run | WAL per run | Engine CPUs | Postgres CPUs |
|---|---|---|---|---|---|---|---|
| Mergefold (main 9c44112) | **892** (816, 928, 932) | 11.3 s | 9.8 / 11.2 s | 7.9 | 10.7 KB | 1.04 | 1.36 |
| LangGraph 1.3.3 | **881** (876, 885, 882) | 11.4 s | 5.7 / 11.2 s | 12.3 | 15.6 KB | 1.98 | 0.95 |
| Oban 2.24.2 | **707** (689, 715, 716) | 14.2 s | 12.6 / 14.1 s | 10.3 | 13.5 KB | 0.90 | 1.17 |
| n8n 3.5.6 | **168** (169, 168, 167) | 59.5 s | 36.4 / 59.2 s | 44.8 | 19.3 KB | 1.98 | 0.88 |
| Temporal 1.32.1 | **92** (90, 92, 93) | 109.3 s | 98.5 / 109.1 s | 76.6 | 123.7 KB | 1.94 | 1.02 |

The engine's CPUs are capped at 2 and Postgres's at 2. Every run finished, with no step lost, repeated or out of order, and every checked final state was right: Mergefold checks 500 runs a round, the others all 10,000.

Memory, mean and peak over a round:

| Engine | Engine RAM | Postgres RAM | Postgres processes |
|---|---|---|---|
| Mergefold | 212 / 270 MB | 806 / 908 MB | 424 MB |
| LangGraph | 230 / 234 MB | 645 / 771 MB | 216 MB |
| Oban | 162 / 205 MB | 575 / 649 MB | 250 MB |
| n8n | 1,830 / 1,965 MB | 646 / 893 MB | 262 MB |
| Temporal | 1,474 / 1,703 MB | 1,637 / 2,048 MB | 228 MB |

RAM is the container's cgroup `memory.current`, which counts the page cache; "Postgres processes" is `memory.stat`'s `anon`, the processes' own memory.

## Parallel, in bursts

The same setup, with a different workflow and load:

- **A fan-out and a join**, `a → [b, c] → d`. Each step writes to the run's state, which is checked as above.
- **Steps call a stub LLM** ([llmstub](llmstub)) instead of sleeping: `a`, `b` and `c` each make one request, and `d` saves `b`'s and `c`'s replies to the state.
- **Bursts, not one start.** Three rounds, each of 5 bursts of 1,000 runs, 1 s apart; each round starts 5 s after every run of the one before has finished. 15,000 runs, 60,000 steps.
- **One repetition**, measured 17 December 2026. Each number is over all 15,000 runs; the brackets give each round.

Only n8n and Temporal have been run this way so far.

| Engine | Runs/s | All done in | Latency p50 / p99 | Commits per run | WAL per run | Engine CPUs | Postgres CPUs |
|---|---|---|---|---|---|---|---|
| n8n 3.5.6 | **105** (102, 108, 107) | 142.3 s | 25.1 / 44.2 s | 49.1 | 36.7 KB | 1.98 | 0.70 |
| Temporal 1.32.1 | **94** (110, 98, 80) | 158.9 s | 41.3 / 58.0 s | 73.4 | 124.0 KB | 1.88 | 1.01 |

Every run finished, with no step lost, repeated or out of order, and all 15,000 final states were right on both. Temporal timed out 7 workflow tasks and retried them, with no effect on the runs.

| Engine | Engine RAM | Postgres RAM | Postgres processes |
|---|---|---|---|
| n8n | 1,886 / 2,048 MB | 966 / 1,408 MB | 257 MB |
| Temporal | 1,407 / 1,625 MB | 1,774 / 2,048 MB | 241 MB |

- **`b` and `c` barely ran side by side.** On n8n they overlapped in none of the 15,000 runs: the branch runs one step after the other. On Temporal they overlapped in 1.4% of runs, and `c` started 970 ms after `b` on average.
- **Temporal slowed round by round**, from 110 to 80 runs/s, as Postgres's memory reached its 2 GB cap.
- **n8n's engine reached its 2 GB cap**, with no process killed.

Run with `SHAPE=parallel ./published-bursts.sh` in [n8n](n8n) and `WORKFLOW=Parallel ./published-bursts.sh` in [temporal](temporal).

## What's here

| Folder | What |
|---|---|
| [oban](oban) | Oban's harness, in Elixir: each job inserts the next, and keeps the run's state in a table of its own |
| [langgraph](langgraph) | LangGraph's harness, in Python, with the Postgres checkpointer and durability `sync` |
| [n8n](n8n) | n8n's harness: queue mode, 2 workers, saving after each step |
| [temporal](temporal) | Temporal's harness: the self-hosted server and a Go SDK worker |
| [results](results) | The raw results behind the tables above, one folder per engine |

Each harness folder has a README with its settings and how to run it. Each runs in Docker, with Postgres and the engine pinned to their own CPUs as above.

Mergefold's harness isn't here: it runs on the engine, which isn't published yet. Its raw results are in [results/mergefold](results/mergefold).

## Caveats

- One machine, Docker Desktop on macOS. The numbers compare engines with each other, not with a production server.
- Mergefold and LangGraph are level: Mergefold's 1% lead is less than the spread between rounds. A second LangGraph run, the same day, gave 879 (879, 864, 893).
- Mergefold's first round is slower than the next two: it starts on a fresh database, with no warm-up round. The LangGraph harness warms up before it measures.
- LangGraph has no queue: each of its 2 processes runs its share of the runs from start to finish, so half its runs end sooner. Mergefold, Oban, n8n and Temporal take steps from a queue in Postgres or Redis.
- n8n also uses a Redis, on a CPU of its own, for its queue.
