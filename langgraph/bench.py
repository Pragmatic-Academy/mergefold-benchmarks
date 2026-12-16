"""The chain workflow on LangGraph: four nodes, one after another, each
sleeping 10 ms, checkpointed in Postgres. As in the other engines' runs, job1
writes a map and job2 a list, which job3 and job4 overwrite (WRITES).

Starts one batch of runs and measures how fast it drains, as the other
engines' burst runs do. LangGraph is a library with no queue: each of PROCESSES processes takes an equal share of
the batch and keeps its share of CONCURRENCY runs going at once. Python runs
on one core per process, so one per CPU uses them all.

With --durability sync, LangGraph writes a step's checkpoint before it starts
the next step. --verify checks that on a few runs instead of measuring.
"""

import argparse
import asyncio
import json
import multiprocessing as mp
import os
import time
from collections import Counter, defaultdict
from typing import TypedDict

import psycopg
import uvloop
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

URL = os.environ["DATABASE_URL"]
NODES = ["job1", "job2", "job3", "job4"]
SLEEP_S = 0.010
# What each node writes, the same in every engine. A key with no reducer
# keeps the last value written, so job3 and job4 replace job1's and job2's.
WRITES = {
    "job1": {"map": {"a": 1, "b": 2, "c": 3}},
    "job2": {"list": [1, 2, 3]},
    "job3": {"map": {"a": 10, "b": 20, "c": 30}},
    "job4": {"list": [10, 20, 30]},
}
FINAL = {**WRITES["job3"], **WRITES["job4"]}


class State(TypedDict, total=False):
    n: int
    map: dict
    list: list


def build(saver, on_start=None):
    def step(name):
        async def node(state, config):
            if on_start:
                on_start(config["configurable"]["thread_id"], name)
            await asyncio.sleep(SLEEP_S)
            return WRITES[name]

        return node

    graph = StateGraph(State)
    for name in NODES:
        graph.add_node(name, step(name))
    for a, b in zip([START, *NODES], [*NODES, END]):
        graph.add_edge(a, b)
    return graph.compile(checkpointer=saver)


def pool(size):
    # The connection settings LangGraph's docs ask for.
    return AsyncConnectionPool(
        URL, min_size=size, max_size=size, open=False, timeout=120,
        kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
    )


async def drain(app, ids, concurrency, durability):
    """Runs every id, `concurrency` at a time. Returns (started, finished) times."""
    pending, times, failed = iter(ids), [], []

    async def slot():
        for i in pending:
            started = time.monotonic()
            try:
                out = await app.ainvoke(
                    {"n": 1}, {"configurable": {"thread_id": i}}, durability=durability
                )
                assert {k: out.get(k) for k in FINAL} == FINAL, out
                times.append((started, time.monotonic()))
            except Exception as error:
                failed.append(repr(error))

    await asyncio.gather(*(slot() for _ in range(concurrency)))
    return times, failed


def worker(index, args, ready, go, results):
    async def main():
        async with pool(args.pool // args.processes) as conns:
            await conns.wait(60)
            app = build(AsyncPostgresSaver(conns))
            concurrency = args.concurrency // args.processes
            await drain(app, [f"warmup-{index}-{i}" for i in range(concurrency * 2)],
                        concurrency, args.durability)
            ids = [f"run-{i}" for i in range(index, args.runs, args.processes)]
            ready.wait()
            go.wait()
            results.put(await drain(app, ids, concurrency, args.durability))

    uvloop.run(main())


def cpu_us(text):
    return int(next(l for l in text.splitlines() if l.startswith("usage_usec")).split()[1])


def snapshot(conn):
    with open("/sys/fs/cgroup/cpu.stat") as f:
        app_cpu = cpu_us(f.read())
    row = conn.execute(
        "select pg_read_file('/sys/fs/cgroup/cpu.stat') cpu, pg_current_wal_lsn() - '0/0' wal"
    ).fetchone()
    return {"at": time.monotonic(), "app": app_cpu, "pg": cpu_us(row["cpu"]), "wal": int(row["wal"])}


def memory(conn):
    """Bytes in use by this container and by Postgres's, from their cgroups:
    memory.current (page cache included) and memory.stat's anon (the
    processes' own memory)."""

    def parse(current, stat):
        anon = next(int(l.split()[1]) for l in stat.splitlines() if l.startswith("anon "))
        return int(current), anon

    with open("/sys/fs/cgroup/memory.current") as c, open("/sys/fs/cgroup/memory.stat") as s:
        app = parse(c.read(), s.read())
    row = conn.execute(
        "select pg_read_file('/sys/fs/cgroup/memory.current') c, pg_read_file('/sys/fs/cgroup/memory.stat') s"
    ).fetchone()
    return {"app": app, "postgres": parse(row["c"], row["s"])}


def memory_summary(samples):
    """Mean and peak of each container's memory over the samples, in MB."""
    mb = lambda b: round(b / 2**20, 1)
    out = {}
    for who in ("app", "postgres"):
        current = [s[who][0] for s in samples]
        anon = [s[who][1] for s in samples]
        out[who] = {
            "current_mean_mb": mb(sum(current) / len(current)), "current_peak_mb": mb(max(current)),
            "anon_mean_mb": mb(sum(anon) / len(anon)), "anon_peak_mb": mb(max(anon)),
            "samples": len(samples),
        }
    return out


def commits(conn):
    # Backends report their counts up to a second late.
    time.sleep(1.5)
    return conn.execute(
        "select xact_commit c from pg_stat_database where datname = current_database()"
    ).fetchone()["c"]


def percentile(values, p):
    return round(sorted(values)[min(len(values) - 1, int(len(values) * p / 100))], 1)


def measure(args):
    conn = psycopg.connect(URL, autocommit=True, row_factory=dict_row)
    conn.execute("truncate checkpoints, checkpoint_blobs, checkpoint_writes")

    ctx = mp.get_context("spawn")
    ready, go, results = ctx.Barrier(args.processes + 1), ctx.Event(), ctx.Queue()
    workers = [ctx.Process(target=worker, args=(i, args, ready, go, results))
               for i in range(args.processes)]
    for w in workers:
        w.start()
    ready.wait()
    conn.execute("vacuum analyze")
    conn.execute("checkpoint")

    commits_before = commits(conn)
    before = snapshot(conn)
    go.set()

    waits, samples = Counter(), 0
    outcomes, mem, next_mem = [], [], 0.0
    while len(outcomes) < args.processes:
        # Memory every 0.25 s, the activity sample every pass (about 0.1 s).
        if time.monotonic() >= next_mem:
            mem.append(memory(conn))
            next_mem = time.monotonic() + 0.25
        for row in conn.execute(
            """select case when state = 'idle in transaction' then state
                           else coalesce(wait_event_type || ':' || wait_event, 'CPU') end w, count(*) c
               from pg_stat_activity
               where datname = current_database() and pid <> pg_backend_pid() and state <> 'idle'
               group by 1"""
        ):
            waits[row["w"]] += row["c"]
        samples += 1
        try:
            outcomes.append(results.get(timeout=0.1))
        except Exception:
            if any(w.exitcode not in (None, 0) for w in workers):
                raise SystemExit("a worker process died")
    after = snapshot(conn)
    for w in workers:
        w.join()
    commits_after = commits(conn)

    times = [t for ts, _ in outcomes for t in ts]
    failed = [f for _, fs in outcomes for f in fs]
    start = before["at"]
    seconds = max(f for _, f in times) - start
    wall = after["at"] - before["at"]
    latency = [(f - start) * 1000 for _, f in times]
    service = [(f - s) * 1000 for s, f in times]
    rows = {t: conn.execute(f"select count(*) c from {t} where thread_id like 'run-%'").fetchone()["c"]
            for t in ("checkpoints", "checkpoint_blobs", "checkpoint_writes")}
    n = len(times)
    result = {
        "engine": "langgraph", "label": args.label, "durability": args.durability,
        "runs": args.runs, "finished": n, "failed": len(failed), "errors": failed[:3],
        "processes": args.processes, "concurrency": args.concurrency, "pool": args.pool,
        "seconds": round(seconds, 2), "runs_per_s": round(n / seconds, 1),
        "latency_ms": {p: percentile(latency, p) for p in (50, 90, 99)},
        "run_ms": {p: percentile(service, p) for p in (50, 90, 99)},
        "app_cores": round((after["app"] - before["app"]) / 1e6 / wall, 2),
        "postgres_cores": round((after["pg"] - before["pg"]) / 1e6 / wall, 2),
        "per_run": {
            "commits": round((commits_after - commits_before) / n, 1),
            "wal_kb": round((after["wal"] - before["wal"]) / n / 1024, 1),
            **{t: round(c / n, 2) for t, c in rows.items()},
        },
        "postgres_waits": {k: round(v / samples, 1) for k, v in waits.most_common(8)},
        "memory": memory_summary(mem),
    }
    print(json.dumps(result, indent=1))
    if args.out:
        with open(args.out, "a") as f:
            f.write(json.dumps(result) + "\n")


def verify(args):
    """Is each step's checkpoint committed before the next node starts?"""

    async def main():
        async with pool(10) as conns, pool(10) as readers:
            seen = defaultdict(list)

            class Saver(AsyncPostgresSaver):
                async def aput(self, config, checkpoint, metadata, versions):
                    # Slowed down, so a write that isn't waited for shows.
                    await asyncio.sleep(0.05)
                    out = await super().aput(config, checkpoint, metadata, versions)
                    seen[config["configurable"]["thread_id"]].append(f"saved {metadata['step']}")
                    return out

            app = build(Saver(conns), lambda run, node: seen[run].append(f"start {node}"))
            ids = [f"verify-{args.durability}-{time.time_ns()}-{i}" for i in range(20)]
            _, failed = await drain(app, ids, 10, args.durability)
            assert not failed, failed
            orders = Counter(tuple(seen[i]) for i in ids)
            for order, count in orders.items():
                print(args.durability, count, "runs:", " -> ".join(order))
            async with readers.connection() as c:
                rows = await (await c.execute(
                    """select metadata->>'step' step, metadata->>'source' source, checkpoint->'channel_values' v
                       from checkpoints where thread_id = %s order by checkpoint_id""", (ids[0],))).fetchall()
            for row in rows:
                print("  ", row)

    uvloop.run(main())


async def setup():
    async with await psycopg.AsyncConnection.connect(
        URL, autocommit=True, prepare_threshold=0, row_factory=dict_row
    ) as conn:
        await AsyncPostgresSaver(conn).setup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=10000)
    parser.add_argument("--concurrency", type=int, default=150)
    parser.add_argument("--processes", type=int, default=2)
    parser.add_argument("--pool", type=int, default=200)
    parser.add_argument("--durability", choices=["sync", "async", "exit"], default="sync")
    parser.add_argument("--label", default="")
    parser.add_argument("--out")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    asyncio.run(setup())
    verify(args) if args.verify else measure(args)
