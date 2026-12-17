"""The chain workflow on LangGraph: four nodes, one after another, each
sleeping 10 ms, checkpointed in Postgres. As in the other engines' runs, job1
writes a map and job2 a list, which job3 and job4 overwrite (WRITES).

Starts one batch of runs and measures how fast it drains, as the other
engines' burst runs do. LangGraph is a library with no queue: each of PROCESSES processes takes an equal share of
the batch and keeps its share of CONCURRENCY runs going at once. Python runs
on one core per process, so one per CPU uses them all.

With --llm, every node also makes one request to the mock LLM (llmock, at
LLMOCK_URL) before its sleep, as Mergefold's harness does with LLM_CALLS=1.

With --llmstub, no node waits, as in the other engines' llmstub runs: the
first three nodes (job1..job3, or a, b and c) each make one request to the
stub LLM (llmstub, at LLMSTUB_URL) instead of sleeping and pass its reply on
(`received`); the last (job4, or d) makes none: it checks b's and c's (job2's
and job3's) replies arrived and saves them to the state, under `replies`.

With --bursts, the load generator's options are the n8n and Temporal
harnesses': --batches rounds of --batch-size runs, each round --bursts
bursts of batch-size / bursts runs, --burst-interval seconds apart (start to
start), each run put on its own on its process's queue, which CONCURRENCY
slots in all take runs from. With --after-done, each round starts --interval
seconds after every run of the one before has finished; without, rounds
start --interval seconds apart. A run's latency counts from its burst's
start.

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
from typing import Annotated, TypedDict

import httpx
import psycopg
import uvloop
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

URL = os.environ["DATABASE_URL"]
# How long each node sleeps: SLEEP_MS, 10 by default, 0 for none.
SLEEP_S = int(os.environ.get("SLEEP_MS", "10")) / 1000
LLMOCK_URL = os.environ.get("LLMOCK_URL", "http://localhost:8080")
LLMSTUB_URL = os.environ.get("LLMSTUB_URL", "http://localhost:8080")
# With --llmstub: the nodes that request llmstub, and the key each passes its
# reply on under; the last node saves b's and c's.
LLMSTUB_REPLY_KEYS = {"job1": "a", "job2": "b", "job3": "c", "a": "a", "b": "b", "c": "c"}
LLMSTUB_LAST = {"job4", "d"}
# The two workflows, the same in every engine:
#   chain:    job1 -> job2 -> job3 -> job4
#   parallel: a -> [b, c] -> d, where b and c run at once and d runs once,
#             after both
#   uneven:   a -> [b, c1 -> c2] -> d, the same with one branch two nodes
#             long: b runs at once with c1, and d runs once, after b and c2
# What each node writes. A key with no reducer keeps the last value written,
# so the third and fourth nodes replace the first two's. In `parallel`, b and
# c write different keys, so their writes never meet. In `uneven`, c2
# replaces c1's map.
WORKFLOWS = {
    "chain": {
        "edges": [(START, "job1"), ("job1", "job2"), ("job2", "job3"), ("job3", "job4"), ("job4", END)],
        "writes": {
            "job1": {"map": {"a": 1, "b": 2, "c": 3}},
            "job2": {"list": [1, 2, 3]},
            "job3": {"map": {"a": 10, "b": 20, "c": 30}},
            "job4": {"list": [10, 20, 30]},
        },
    },
    "parallel": {
        "edges": [(START, "a"), ("a", "b"), ("a", "c"), (["b", "c"], "d"), ("d", END)],
        "writes": {
            "a": {"map": {"a": 1, "b": 2, "c": 3}},
            "b": {"list": [1, 2, 3]},
            "c": {"map": {"a": 10, "b": 20, "c": 30}},
            "d": {"list": [10, 20, 30]},
        },
    },
    "uneven": {
        "edges": [(START, "a"), ("a", "b"), ("a", "c1"), ("c1", "c2"), (["b", "c2"], "d"), ("d", END)],
        "writes": {
            "a": {"map": {"a": 1, "b": 2, "c": 3}},
            "b": {"list": [1, 2, 3]},
            "c1": {"map": {"a": 5, "b": 6, "c": 7}},
            "c2": {"map": {"a": 10, "b": 20, "c": 30}},
            "d": {"list": [10, 20, 30]},
        },
    },
}
FINAL = {"map": {"a": 10, "b": 20, "c": 30}, "list": [10, 20, 30]}
# In `parallel` and `uneven`, what d must see before it writes: b's list and
# the map c (or c2) wrote.
JOINED = {"map": {"a": 10, "b": 20, "c": 30}, "list": [1, 2, 3]}
# When each node of each run started and ended, in this process, for the
# parallel workflow's checks.
SPANS = defaultdict(dict)


def merge(old, new):
    return {**(old or {}), **new}


class State(TypedDict, total=False):
    n: int
    map: dict
    list: list
    # With --llmstub: the replies the first three nodes received (b and c
    # write it at once in `parallel`, hence the reducer), and what the last
    # node saves of them.
    received: Annotated[dict, merge]
    replies: dict


def replies_ok(out):
    """With --llmstub: the run's state holds b's and c's replies, two
    strings, neither empty."""
    r = out.get("replies") or {}
    return sorted(r) == ["b", "c"] and all(isinstance(v, str) and v for v in r.values())


def llm_request(name):
    """The request each node makes with --llm: MergeflowBench.LLM.complete/1's."""
    return {
        "model": "llmock",
        "max_tokens": 256,
        "messages": [{"role": "user", "content": f"Classify the ticket of step {name}"}],
    }


def build(saver, workflow="chain", on_start=None, llm=False, llmstub=False):
    spec = WORKFLOWS[workflow]
    stub = llmstub and httpx.AsyncClient(
        base_url=LLMSTUB_URL, timeout=15,
        limits=httpx.Limits(max_connections=None, max_keepalive_connections=None),
    )
    # One client per process, on its event loop, keeping every connection
    # open between requests as Finch does in Mergefold's harness.
    client = llm and httpx.AsyncClient(
        base_url=LLMOCK_URL, timeout=15,
        limits=httpx.Limits(max_connections=None, max_keepalive_connections=None),
    )

    def step(name):
        async def node(state, config):
            run = config["configurable"]["thread_id"]
            if on_start:
                on_start(run, name)
            if name == "d":
                seen = {k: state.get(k) for k in JOINED}
                assert seen == JOINED, f"d saw {seen}"
            started = time.monotonic()
            if stub:
                if name in LLMSTUB_LAST:
                    got = state.get("received") or {}
                    assert got.get("b") and got.get("c"), f"{name} received {got}"
                    out = {**spec["writes"][name], "replies": {"b": got["b"], "c": got["c"]}}
                else:
                    reply = await stub.post("/v1/messages", json={
                        "model": "llmstub", "max_tokens": 256,
                        "messages": [{"role": "user", "content": f"Classify the ticket of step {name}"}],
                    })
                    reply.raise_for_status()
                    text = reply.json()["content"][0]["text"]
                    assert text, f"{name}: empty reply"
                    out = {**spec["writes"][name], "received": {LLMSTUB_REPLY_KEYS[name]: text}}
                if workflow != "chain":
                    SPANS[run][name] = (started, time.monotonic())
                return out
            if client:
                reply = await client.post("/v1/messages", json=llm_request(name))
                reply.raise_for_status()
                reply.json()["content"][0]["text"]
            if SLEEP_S:
                await asyncio.sleep(SLEEP_S)
            if workflow != "chain":
                SPANS[run][name] = (started, time.monotonic())
            return spec["writes"][name]

        return node

    graph = StateGraph(State)
    for name in spec["writes"]:
        graph.add_node(name, step(name))
    for a, b in spec["edges"]:
        graph.add_edge(a, b)
    return graph.compile(checkpointer=saver)


def check_parallel(run, workflow="parallel"):
    """For a run of `parallel`: each node ran once, b and c after a, d after
    both. For `uneven`, the same with c1 then c2 in place of c. Returns how
    long b and c (or c1) overlapped, in ms."""
    spans = SPANS.pop(run)
    nodes = sorted(WORKFLOWS[workflow]["writes"])
    assert sorted(spans) == nodes, f"{run} ran {sorted(spans)}"
    first, last = ("c", "c") if workflow == "parallel" else ("c1", "c2")
    (_, a_end), (b0, b1), (c0, _), (_, c1), (d0, _) = (
        spans[n] for n in ("a", "b", first, last, "d"))
    assert b0 >= a_end and c0 >= a_end, f"{run}: b or {first} started before a ended"
    if workflow == "uneven":
        assert spans["c2"][0] >= spans["c1"][1], f"{run}: c2 started before c1 ended"
    assert d0 >= max(b1, c1), f"{run}: d started before b and {last} ended"
    c_end = spans[first][1]
    return max(0.0, min(b1, c_end) - max(b0, c0)) * 1000


def pool(size):
    # The connection settings LangGraph's docs ask for.
    return AsyncConnectionPool(
        URL, min_size=size, max_size=size, open=False, timeout=120,
        kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
    )


def check_run(out, llmstub):
    assert {k: out.get(k) for k in FINAL} == FINAL, out
    assert not llmstub or replies_ok(out), f"replies {out.get('replies')}"


async def drain(app, ids, concurrency, durability, workflow="chain", llmstub=False):
    """Runs every id, `concurrency` at a time. Returns each run's (started,
    finished) times, the failures and, for `parallel`, how long each run's b
    and c overlapped."""
    pending, times, failed, overlaps = iter(ids), [], [], []

    async def slot():
        for i in pending:
            started = time.monotonic()
            try:
                out = await app.ainvoke(
                    {"n": 1}, {"configurable": {"thread_id": i}}, durability=durability
                )
                check_run(out, llmstub)
                finished = time.monotonic()
                if workflow != "chain":
                    overlaps.append(check_parallel(i, workflow))
                times.append((started, finished))
            except Exception as error:
                SPANS.pop(i, None)
                failed.append(repr(error))

    await asyncio.gather(*(slot() for _ in range(concurrency)))
    return times, failed, overlaps


async def bursts(app, args, index, barrier):
    """This process's share of the --bursts load. Each batch is --bursts
    bursts, --burst-interval s apart, each putting this process's share of
    the burst's runs on its queue one by one. With --after-done, a batch
    starts --interval s after every process's runs of the one before have
    finished; without, --interval s after the one before started. Returns
    each run's (batch, burst start, started, finished), the failures, the
    parallel workflow's overlaps, and each batch's (start, end) here."""
    queue, times, failed, overlaps = asyncio.Queue(), [], [], []
    burst_size = args.batch_size // args.bursts
    share = burst_size // args.processes + (index < burst_size % args.processes)
    left = [args.bursts * share] * args.batches
    starts, ends = [None] * args.batches, [None] * args.batches
    done = [asyncio.Event() for _ in range(args.batches)]

    async def slot():
        while (item := await queue.get()) is not None:
            batch, run, burst_start = item
            started = time.monotonic()
            try:
                out = await app.ainvoke(
                    {"n": 1}, {"configurable": {"thread_id": run}}, durability=args.durability
                )
                check_run(out, args.llmstub)
                finished = time.monotonic()
                if args.workflow != "chain":
                    overlaps.append(check_parallel(run, args.workflow))
                times.append((batch, burst_start, started, finished))
            except Exception as error:
                SPANS.pop(run, None)
                failed.append(repr(error))
            finally:
                left[batch] -= 1
                if not left[batch]:
                    ends[batch] = time.monotonic()
                    done[batch].set()
                queue.task_done()

    async def fire(b, t0):
        starts[b] = t0
        for k in range(args.bursts):
            await asyncio.sleep(max(0.0, t0 + k * args.burst_interval - time.monotonic()))
            burst_start = time.monotonic()
            for i in range(share):
                queue.put_nowait((b, f"run-{b}-{k}-{index}-{i}", burst_start))
        if not share:
            ends[b] = time.monotonic()
            done[b].set()

    slots = [asyncio.create_task(slot()) for _ in range(args.concurrency // args.processes)]
    # Every process starts the first batch together.
    await asyncio.to_thread(barrier.wait)
    origin = time.monotonic()
    fires = []
    for b in range(args.batches):
        if args.after_done:
            if b:
                # Every process's runs of the batch before have finished.
                await done[b - 1].wait()
                await asyncio.to_thread(barrier.wait)
                await asyncio.sleep(args.interval)
            await fire(b, time.monotonic())
        else:
            await asyncio.sleep(max(0.0, origin + b * args.interval - time.monotonic()))
            fires.append(asyncio.create_task(fire(b, time.monotonic())))
    await asyncio.gather(*fires)
    await asyncio.gather(*(d.wait() for d in done))
    for _ in slots:
        queue.put_nowait(None)
    await asyncio.gather(*slots)
    return times, failed, overlaps, list(zip(starts, ends))


def worker(index, args, ready, go, results, barrier):
    async def main():
        async with pool(args.pool // args.processes) as conns:
            await conns.wait(60)
            app = build(AsyncPostgresSaver(conns), args.workflow, llm=args.llm, llmstub=args.llmstub)
            concurrency = args.concurrency // args.processes
            await drain(app, [f"warmup-{index}-{i}" for i in range(concurrency * 2)],
                        concurrency, args.durability, args.workflow, args.llmstub)
            ready.wait()
            go.wait()
            if args.bursts:
                results.put(await bursts(app, args, index, barrier))
                return
            ids = [f"run-{i}" for i in range(index, args.runs, args.processes)]
            results.put(await drain(app, ids, concurrency, args.durability, args.workflow, args.llmstub))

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


def usage_at(snaps, who, t):
    """A container's CPU counter (usec) at time t, interpolated between the
    two samples around it."""
    i = next((i for i, x in enumerate(snaps) if x["at"] >= t), len(snaps) - 1)
    i = max(i, 1)
    a, b = snaps[i - 1], snaps[i]
    f = 0.0 if b["at"] == a["at"] else min(1.0, max(0.0, (t - a["at"]) / (b["at"] - a["at"])))
    return a[who] + f * (b[who] - a[who])


def cpu_summary(snaps, windows):
    """Cores each container used. `cores` counts only the busy windows (with
    --after-done, each batch's first burst to its last run's end), reading the
    sampled counters interpolated at the windows' edges, as the n8n and
    Temporal harnesses do; `cores_elapsed` is over the whole scenario, pauses
    included."""
    first, last = snaps[0], snaps[-1]
    span = last["at"] - first["at"]
    busy_span = sum(t1 - t0 for t0, t1 in windows)
    out = {}
    for who, name in (("app", "app"), ("pg", "postgres")):
        busy = sum(usage_at(snaps, who, t1) - usage_at(snaps, who, t0) for t0, t1 in windows)
        out[name] = {"cores": round(busy / 1e6 / busy_span, 2),
                     "cores_elapsed": round((last[who] - first[who]) / 1e6 / span, 2)}
    return out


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
    barrier = ctx.Barrier(args.processes)
    workers = [ctx.Process(target=worker, args=(i, args, ready, go, results, barrier))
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
    cpu_snaps = [before]
    while len(outcomes) < args.processes:
        # Memory every 0.25 s, the activity sample every pass (about 0.1 s).
        if time.monotonic() >= next_mem:
            mem.append(memory(conn))
            next_mem = time.monotonic() + 0.25
            cpu_snaps.append(snapshot(conn))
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
    cpu_snaps.append(after)
    for w in workers:
        w.join()
    commits_after = commits(conn)

    failed = [f for o in outcomes for f in o[1]]
    overlaps = [x for o in outcomes for x in o[2]]
    start = before["at"]
    wall = after["at"] - before["at"]
    batches = None
    if args.bursts:
        runs = [t for o in outcomes for t in o[0]]
        times = [(s, f) for _, _, s, f in runs]
        # Latency from the start of the run's burst.
        latency = [(f - q) * 1000 for _, q, _, f in runs]
        batches = []
        for b in range(args.batches):
            b0 = min(o[3][b][0] for o in outcomes)
            b1 = max(o[3][b][1] for o in outcomes)
            mine = [r for r in runs if r[0] == b]
            lat = [(f - q) * 1000 for _, q, _, f in mine]
            batches.append({
                "batch": b + 1, "runs": len(mine), "seconds": round(b1 - b0, 2),
                "runs_per_s": round(len(mine) / (b1 - b0), 1),
                "latency_ms": {p: percentile(lat, p) for p in (50, 90, 99)} if lat else None,
            })
        # With --after-done, busy time: each batch from its first burst to its
        # last run, not the pauses between them. Without, batches can
        # overlap: from the first batch's start to the last run.
        windows = ([(min(o[3][b][0] for o in outcomes), max(o[3][b][1] for o in outcomes))
                    for b in range(args.batches)] if args.after_done
                   else [(min(o[3][0][0] for o in outcomes), max(f for _, f in times))])
        seconds = sum(t1 - t0 for t0, t1 in windows)
    else:
        times = [t for o in outcomes for t in o[0]]
        windows = [(start, max(f for _, f in times))]
        seconds = windows[0][1] - start
        latency = [(f - start) * 1000 for _, f in times]
    service = [(f - s) * 1000 for s, f in times]
    rows = {t: conn.execute(f"select count(*) c from {t} where thread_id like 'run-%'").fetchone()["c"]
            for t in ("checkpoints", "checkpoint_blobs", "checkpoint_writes")}
    n = len(times)
    result = {
        "engine": "langgraph", "workflow": args.workflow, "label": args.label,
        "durability": args.durability, "llm_calls": args.llm, "llmstub": args.llmstub,
        "sleep_ms": 0 if args.llmstub else round(SLEEP_S * 1000),
        "load": ({"batches": args.batches, "batch_size": args.batch_size, "bursts": args.bursts,
                  "burst_interval_s": args.burst_interval, "interval_s": args.interval,
                  "after_done": args.after_done}
                 if args.bursts else {"batches": 1, "batch_size": args.runs}),
        "runs": args.batches * args.batch_size if args.bursts else args.runs, "finished": n, "failed": len(failed), "errors": failed[:3],
        "processes": args.processes, "concurrency": args.concurrency, "pool": args.pool,
        # With --after-done, seconds (and runs_per_s) leave out the pauses
        # between batches; elapsed_s, the whole scenario, has them.
        "seconds": round(seconds, 2), "elapsed_s": round(wall, 2), "runs_per_s": round(n / seconds, 1),
        "latency_ms": {p: percentile(latency, p) for p in (50, 90, 99)},
        "run_ms": {p: percentile(service, p) for p in (50, 90, 99)},
        "cpu": cpu_summary(cpu_snaps, windows),
        "per_run": {
            "commits": round((commits_after - commits_before) / n, 1),
            "wal_kb": round((after["wal"] - before["wal"]) / n / 1024, 1),
            **{t: round(c / n, 2) for t, c in rows.items()},
        },
        "postgres_waits": {k: round(v / samples, 1) for k, v in waits.most_common(8)},
        "memory": memory_summary(mem),
    }
    if batches:
        result["batches"] = batches
    if args.workflow != "chain":
        # b and c (or c1) run at once: how long they overlapped, per run.
        result["b_c_overlap_ms"] = {
            "mean": round(sum(overlaps) / len(overlaps), 2),
            **{p: percentile(overlaps, p) for p in (50, 90, 99)},
            "overlapped_pct": round(100 * sum(o > 0 for o in overlaps) / len(overlaps), 1),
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

            app = build(Saver(conns), args.workflow,
                        lambda run, node: seen[run].append(f"start {node}"), llm=args.llm,
                        llmstub=args.llmstub)
            ids = [f"verify-{args.durability}-{time.time_ns()}-{i}" for i in range(20)]
            _, failed, _ = await drain(app, ids, 10, args.durability, args.workflow, args.llmstub)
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
    parser.add_argument("--llm", action="store_true",
                        help="every node also calls llmock, at LLMOCK_URL")
    parser.add_argument("--llmstub", action="store_true",
                        help="no node waits: the first three request llmstub, at LLMSTUB_URL, "
                             "and the last saves b's and c's replies")
    parser.add_argument("--workflow", choices=sorted(WORKFLOWS), default="chain")
    # The n8n and Temporal load generators' options.
    parser.add_argument("--bursts", type=int, default=0,
                        help="bursts per round, of batch-size / bursts runs each "
                             "(0: one batch of --runs, all at once)")
    parser.add_argument("--burst-interval", type=float, default=1.0,
                        help="seconds between a round's burst starts")
    parser.add_argument("--batches", type=int, default=3, help="rounds of bursts")
    parser.add_argument("--batch-size", type=int, default=10000, help="runs per round")
    parser.add_argument("--interval", type=float, default=5.0,
                        help="seconds between rounds: after the one before finished with "
                             "--after-done, between their starts without")
    parser.add_argument("--after-done", choices=["true", "false"], default="false")
    args = parser.parse_args()
    args.after_done = args.after_done == "true"
    if args.bursts and args.batch_size % args.bursts:
        parser.error("--batch-size must be a multiple of --bursts")
    if args.llmstub and args.llm:
        parser.error("--llmstub and --llm are exclusive")
    if args.llmstub and args.workflow == "uneven":
        parser.error("--llmstub runs the chain and parallel workflows")
    asyncio.run(setup())
    verify(args) if args.verify else measure(args)
