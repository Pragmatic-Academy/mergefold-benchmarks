# Mergefold benchmarks

The numbers on [mergefold.io](https://mergefold.io), with their raw results, and the scripts that ran each engine compared with it: Oban, LangGraph, n8n and Temporal.

## The test

Two workflows, run the same way on every engine:

- **Sequential**, `step1 → step2 → step3 → step4`. Steps 1 to 3 each make one request to a stub LLM, and `step4` saves `step2`'s and `step3`'s replies to the run's state.
- **Parallel**, a fan-out and a join, `a → [b, c] → d`. `a`, `b` and `c` each make one request, and `d` saves `b`'s and `c`'s replies to the run's state.

Nothing sleeps: the stub LLM, [llmstub](llmstub), answers at once, so the numbers measure the engine and its Postgres. Each engine saves every step's writes to Postgres as the step finishes, and each run's final state is checked.

The load is three rounds of 5,000 runs, 15,000 runs in all:

- **A round is 5 bursts of 1,000 runs, 1 s apart.** Each run is started on its own, not in a batch.
- **The next round starts 5 s after every run of the one before has finished.**
- **Runs/s and "All done in" leave the pauses out.** They count only the time the three rounds took, each from its first burst to its last run's end.
- **CPU is counted the same way**, only while a round is running.
- **A run's latency** counts from the start of its burst.
- **At most 100 steps run at once**, over 100 Postgres connections.

## Setup

| | |
|---|---|
| Machine | Apple M4 Max, Docker Desktop's Linux VM |
| Postgres | 18.6, CPUs 0-1 (2 CPUs), 2 GB. `shared_buffers=512MB`, `effective_cache_size=1536MB`, `work_mem=8MB`, `max_connections=300`, `max_wal_size=4GB`, `checkpoint_timeout=15min`, and `synchronous_commit` on: every commit is flushed to disk |
| Engine | CPUs 2-3 (2 CPUs), 2 GB: every process of the engine in one container |
| llmstub | 1 CPU of its own, 1 GB |
| Measured | 17 December 2026, one repetition per engine and workflow |

The engine's CPUs are capped at 2 and Postgres's at 2. Every run finished on every engine, with no step lost, repeated or out of order, and every checked final state was right: Mergefold checks 500 runs, the others all 15,000.

RAM is the container's cgroup `memory.current`, mean and peak over the scenario, which counts the page cache; "Postgres processes" is `memory.stat`'s `anon`, the processes' own memory. The brackets after runs/s give each round.

## Sequential

| Engine | Runs/s | All done in | Latency p50 / p99 | Commits per run | WAL per run | Engine CPUs | Postgres CPUs |
|---|---|---|---|---|---|---|---|
| Mergefold (d17c1d0) | **910** (880, 917, 936) | 16.5 s | 1.3 / 1.9 s | 9.1 | 12.8 KB | 1.37 | 1.79 |
| Oban 2.24.2 | **871** (850, 870, 895) | 17.2 s | 1.6 / 2.3 s | 13.1 | 14.3 KB | 1.29 | 1.44 |
| LangGraph 1.3.3 | **364** (384, 358, 352) | 41.2 s | 5.9 / 9.9 s | 12.2 | 21.8 KB | 1.97 | 0.52 |
| n8n 3.5.6 | **141** (132, 145, 147) | 106.5 s | 18.8 / 33.1 s | 45.0 | 25.5 KB | 1.97 | 0.79 |
| Temporal 1.32.1 | **88** (108, 95, 70) | 170.6 s | 44.0 / 58.7 s | 81.1 | 127.3 KB | 1.87 | 1.01 |

| Engine | Engine RAM | Postgres RAM | Postgres processes |
|---|---|---|---|
| Mergefold | 218 / 249 MB | 743 / 981 MB | 344 MB |
| Oban | 199 / 215 MB | 564 / 754 MB | 243 MB |
| LangGraph | 245 / 249 MB | 768 / 1,187 MB | 213 MB |
| n8n | 1,826 / 1,930 MB | 865 / 1,223 MB | 270 MB |
| Temporal | 1,488 / 1,754 MB | 1,785 / 2,048 MB | 234 MB |

- **Mergefold kept up with the load.** Runs arrive at 1,000 a second, and it finished each round within 2 s of its last burst. Its Postgres, at 1.79 of 2 CPUs, would be the next limit.
- **Oban came close**, 4% behind Mergefold, within the spread of one repetition. It used less of both its engine's CPUs and Postgres's.
- **LangGraph, n8n and Temporal ran into their engine's 2 CPUs**, while their Postgres used about half of its own or less.
- **Temporal slowed round by round**, from 108 to 70 runs/s, as Postgres's memory reached its 2 GB cap. It timed out 3,515 workflow tasks waiting to be picked up, and retried them, with no effect on the runs.

## Parallel

| Engine | Runs/s | All done in | Latency p50 / p99 | Commits per run | WAL per run | Engine CPUs | Postgres CPUs |
|---|---|---|---|---|---|---|---|
| Oban 2.24.2 | **962** (979, 928, 982) | 15.6 s | 1.0 / 1.5 s | 12.7 | 14.3 KB | 1.33 | 1.48 |
| Oban 2.24.2, generic join | **875** (867, 872, 887) | 17.1 s | 1.5 / 2.0 s | 12.4 | 14.9 KB | 1.38 | 1.59 |
| Mergefold (d17c1d0) | **725** (724, 720, 733) | 20.7 s | 2.5 / 3.6 s | 9.9 | 13.2 KB | 1.32 | 1.84 |
| LangGraph 1.3.3 | **372** (397, 357, 365) | 40.3 s | 5.7 / 9.7 s | 11.2 | 20.9 KB | 1.98 | 0.51 |
| n8n 3.5.6 | **105** (102, 108, 107) | 142.3 s | 25.1 / 44.2 s | 49.1 | 36.7 KB | 1.98 | 0.70 |
| Temporal 1.32.1 | **94** (110, 98, 80) | 158.9 s | 41.3 / 58.0 s | 73.4 | 124.0 KB | 1.88 | 1.01 |

| Engine | Engine RAM | Postgres RAM | Postgres processes |
|---|---|---|---|
| Oban | 194 / 228 MB | 570 / 772 MB | 250 MB |
| Oban, generic join | 193 / 232 MB | 585 / 786 MB | 252 MB |
| Mergefold | 218 / 256 MB | 835 / 1,106 MB | 413 MB |
| LangGraph | 247 / 251 MB | 747 / 1,157 MB | 220 MB |
| n8n | 1,886 / 2,048 MB | 966 / 1,408 MB | 257 MB |
| Temporal | 1,407 / 1,625 MB | 1,774 / 2,048 MB | 241 MB |

- **Oban beat Mergefold on the parallel workflow, 962 to 725 runs/s**, and kept up with the load: runs arrive at 1,000 a second, and it finished each round within 1.4 s of its last burst. Open-source Oban has no workflows, so its harness writes the fork and the join into the jobs: `a` inserts `b`'s and `c`'s jobs, and whichever of them commits second inserts `d`'s (see [oban](oban)). That costs one row update per branch, lighter than a workflow engine's own fan-in.
- **With a generic join, Oban ran at 875 runs/s, 9% slower, still ahead of Mergefold's 725.** The counter above works for this one workflow, but a retried branch would count twice. The generic join (`JOIN=generic`, [oban/lib/oban_bench/join.ex](oban/lib/oban_bench/join.ex)) is what a workflow engine on plain Oban would need: the fork records how many arrivals the join expects, each branch inserts its own arrival row with its output under a unique key (so a retry inserts nothing), skipped branches arrive as skipped, and the last arrival merges every output, raising if two branches wrote the same key, and inserts `d`'s job. It inserts about 2 more rows per run, and Postgres used 7% more CPU. Mergefold also keeps each run's history and fork records, which neither Oban join does. The two Oban runs were 5 hours apart, so part of the 9% may be the machine.
- **How often `b` and `c` ran side by side:** in every run on LangGraph, in 95% of runs on Oban, in 69% on Mergefold, in 1.4% on Temporal and in none on n8n, which runs the branches one after the other. With llmstub answering at once, each branch takes about a millisecond on Mergefold, so its overlaps are short.
- **Mergefold's Postgres was the limit**, at 1.84 of 2 CPUs; Oban's used 1.48. LangGraph, n8n and Temporal again ran into their engine's 2 CPUs.
- **Temporal slowed round by round**, from 110 to 80 runs/s, as in the sequential workflow. It timed out 7 workflow tasks and retried them, with no effect on the runs.
- **n8n's engine reached its 2 GB cap**, with no process killed.

## How each was run

- **n8n and Temporal:** `./published-bursts.sh` in [n8n](n8n) and [temporal](temporal); the parallel workflow is `SHAPE=parallel ./published-bursts.sh` on n8n and `WORKFLOW=Parallel ./published-bursts.sh` on Temporal.
- **LangGraph:** `./published-bursts.sh` in [langgraph](langgraph), with `WORKFLOW=parallel` for the parallel workflow.
- **Oban:** `./published-bursts.sh` in [oban](oban), with `WORKFLOW=parallel` for the parallel workflow. All three rounds run in one BEAM, with the run starters inside it, as on Mergefold.
- **Mergefold:** its own harness, with the same load and measurement.

## What's here

| Folder | What |
|---|---|
| [oban](oban) | Oban's harness, in Elixir: each job inserts the next (in the parallel workflow, the fork's and the join's), and keeps the run's state in a table of its own |
| [langgraph](langgraph) | LangGraph's harness, in Python, with the Postgres checkpointer and durability `sync` |
| [n8n](n8n) | n8n's harness: queue mode, 2 workers, saving after each step |
| [temporal](temporal) | Temporal's harness: the self-hosted server and a Go SDK worker |
| [llmstub](llmstub) | The stub LLM the steps call, built from [Pragmatic-Academy/llmstub](https://github.com/Pragmatic-Academy/llmstub) |
| [results](results) | The raw results behind the tables above, one folder per engine |

Each harness folder has a README with its settings and how to run it. Each runs in Docker, with Postgres and the engine pinned to their own CPUs as above.

Mergefold's harness isn't here: it runs on the engine, which isn't published yet. Its raw results are in [results/mergefold](results/mergefold).

## Caveats

- One machine, Docker Desktop on macOS. The numbers compare engines with each other, not with a production server.
- One repetition per engine and workflow. On Mergefold, an earlier sequential run on the same commit gave 945 runs/s (925, 972, 939), so differences of a few percent are within the spread.
- Mergefold's, Oban's and LangGraph's load generators run inside their engine containers, on the engine's CPUs: Mergefold's and Oban's 256 starters live in their BEAM, and LangGraph's processes queue their own runs. n8n's and Temporal's run in containers of their own.
- LangGraph has no queue: each of its 2 processes runs its share of the runs from start to finish, so half its runs end sooner. Mergefold, Oban, n8n and Temporal take steps from a queue in Postgres or Redis.
- n8n also uses a Redis, on a CPU of its own, for its queue.
