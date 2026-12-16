"""RAM per round, for the app and for Postgres, from run.sh's memory sampler.

usage: python3 mem.py results/<stamp>

Reads what run.sh wrote under that prefix:

  <stamp>-ids.txt      "pg <container id>", then one line per round:
                       "r<n> <app container id> <start unix time> <end unix time>"
  <stamp>-mem.log      "<unix time> <container id> <memory.current> anon=<n> file=<n>",
                       every container, every 0.25 s, from /sys/fs/cgroup/docker/<id>/
  <stamp>-round-<n>.log  the round's output

Average = mean memory.current (and anon) over the round's measured window,
which ends at the log's "profile, whole scenario" line and lasts the
throughput line's "over N s"; peak = max memory.current over the round, from
the app container's start to its end. Each is then averaged (peak: the
highest) over the rounds. For Postgres, "anon" is its processes' own memory;
memory.current includes the page cache.
"""
import datetime as dt
import re
import sys

prefix = sys.argv[1]
ids = [line.split() for line in open(f"{prefix}-ids.txt")]
pg = ids[0][1]
rounds = ids[1:]

samples = []
for line in open(f"{prefix}-mem.log"):
    p = line.split()
    try:
        samples.append((float(p[0]), p[1], int(p[2]), int(p[3].split("=")[1])))
    except (IndexError, ValueError):
        pass


def window_end(log, started):
    # The log's times are the container's clock, in UTC, with no date: the
    # date is the round's start's, or the next day's if the round crossed
    # midnight.
    clock = re.findall(r"(\d\d:\d\d:\d\d\.\d+) \[info\] profile, whole", log)[0]
    day = dt.datetime.fromtimestamp(started, dt.timezone.utc).date()
    end = dt.datetime.fromisoformat(f"{day}T{clock}+00:00").timestamp()
    return end + 86400 if end < started - 60 else end


for who in ("app", "pg"):
    means, peaks, anons = [], [], []
    for n, (_, app, started, ended) in enumerate(rounds, 1):
        log = open(f"{prefix}-round-{n}.log").read()
        started, ended = float(started), float(ended)
        we = window_end(log, started)
        ws = we - float(re.findall(r"over ([\d.]+) s", log)[0])
        cid = app if who == "app" else pg
        window = [s for s in samples if s[1] == cid and ws <= s[0] <= we]
        life = [s[2] for s in samples if s[1] == cid and started <= s[0] <= ended]
        if window:
            means.append(sum(s[2] for s in window) / len(window))
            anons.append(sum(s[3] for s in window) / len(window))
            peaks.append(max(life))
    if not means:
        print(who, "no samples in the measured windows")
        continue
    mb = lambda b: round(b / 2**20)
    print(
        who,
        "average MB", mb(sum(means) / len(means)),
        "peak MB", mb(max(peaks)),
        "anon average MB", mb(sum(anons) / len(anons)),
    )
