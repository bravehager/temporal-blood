#!/usr/bin/env python3
"""Records in one log with sorted runs, under steady load: what it writes.

    harness/bucket/records.py [--trace steps-10] [--rate 20] [--minutes 60] ...

Not a server. It takes the rows that our server writes for one workflow, with
their sizes (traces/, recorded from the SQLite store), and lets such workflows
come at a steady rate in virtual time. The keys, overwrites, deletes and merges
are real. The bucket is only counted: no bytes are written.

The layout that it tries: a commit is an object of the log that has its rows.
They also go to memory. When memory holds `--flush` MB, each family of rows is
written as a sorted run, and the log up to there is garbage. `state`,
`visibility` and `history` are merged when there are `--fanout` runs of a size.
With `--history-once`, history is merged only once, to put a run's events
together, and again when half of a run is garbage. Tasks are
in the order in which they are due. With `--due-window`, each run of timers is cut
at every so many minutes of due time, and only the pieces for the window that
comes next are merged, once, just before it. How far a queue is done is one number in the
manifest, so no task is deleted by itself: a run goes when all in it is done.
"""
import argparse
import json
import random
from collections import defaultdict
from pathlib import Path

FAMILY = {"history_node": "history", "history_tree": "history", "executions_visibility": "visibility", "timer_tasks": "timers", "transfer_tasks": "tasks", "visibility_tasks": "tasks", "tasks": "tasks"}
KEY = 24  # bytes for a key and lengths in a sorted run, with the prefix left out
PART = 8 << 20  # a request reads or writes so much of a run

p = argparse.ArgumentParser()
p.add_argument("--trace", default="steps-10")
p.add_argument("--rate", type=float, default=20, help="workflows a second")
p.add_argument("--minutes", type=float, default=60)
p.add_argument("--takes", type=float, default=2, help="seconds from start to end of a workflow")
p.add_argument("--timeout", type=float, default=10, help="seconds until a timeout's task is due")
p.add_argument("--retention", type=float, default=20, help="minutes that a closed workflow is kept")
p.add_argument("--task-life", type=float, default=0.05, help="seconds that a task waits for a worker")
p.add_argument("--due-window", type=float, default=0, help="minutes of due time in a piece of a run of timers")
p.add_argument("--bandwidth", type=float, default=0, help="MB/s that the one compactor reads and writes; 0: merges take no time")
p.add_argument("--burst", type=float, default=1, help="so many times the load from minute 30 to 35")
p.add_argument("--history-once", action="store_true")
p.add_argument("--flush", type=float, default=16, help="MB in memory")
p.add_argument("--fanout", type=int, default=4)
p.add_argument("--cycle", type=float, default=0.03, help="seconds from one object of the log to the next")
a = p.parse_args()

trace = json.loads((Path(__file__).parent / "traces" / f"{a.trace}.json").read_text())
random.seed(1)
wrote, read, puts, gets, deletes = (defaultdict(float) for _ in range(5))
runs = defaultdict(list)  # family: [{key: size or None}, bytes, level]
memory = defaultdict(dict)
memory_bytes = 0
log_bytes = 0
biggest = 0
busy_until = window_done = 0
lateness = [0]  # when the compactor last looked for work
history = []


def size(rows):
    return sum((v or 0) + KEY for v in rows.values())


def request_count(n):
    return max(1, -(-int(n) // PART))


def write_run(family, rows, level):
    n = size(rows)
    if rows:
        runs[family].append([rows, n, level])
    return n


def merge(family, some, level, last):
    global biggest
    rows = {}
    biggest = max(biggest, sum(r[1] for r in some))
    for r in some:  # the oldest first
        rows.update(r[0])
    if last:
        rows = {k: v for k, v in rows.items() if v is not None}
    n = sum(r[1] for r in some)
    global busy_until
    if a.bandwidth:
        busy_until = max(busy_until, clock) + (n + size(rows)) / a.bandwidth / (1 << 20)
    read[family] += n
    gets[family] += sum(request_count(r[1]) for r in some)
    runs[family] = [r for r in runs[family] if not any(r is s for s in some)]
    out = write_run(family, rows, level)
    runs[family].sort(key=lambda r: -r[2])
    wrote[family + " merges"] += out
    puts[family + " merges"] += request_count(out)
    deletes[family] += len(some)


def flush(now):
    global memory, memory_bytes, log_bytes, clock
    clock = now
    total = 0
    for family, rows in memory.items():
        if family in ("timers", "tasks"):
            rows = {k: v for k, v in rows.items() if k[0] > now}
        n = write_run(family, rows, 0)
        wrote[family] += n
        total += n
    puts["flush"] += request_count(total) + 1  # and the manifest
    memory, memory_bytes, log_bytes = defaultdict(dict), 0, 0
    for family in ("timers", "tasks"):
        keep = [r for r in runs[family] if max(k[0] for k in r[0]) > now]
        deletes[family] += len(runs[family]) - len(keep)
        runs[family] = keep
        # Many small runs of tasks that are due much later become one.
        if len(runs[family]) >= 8 and not (family == "timers" and a.due_window):
            merge(family, runs[family], 0, True)
            runs[family][0][0] = {k: v for k, v in runs[family][0][0].items() if k[0] > now} if runs[family] else {}


def compact(now):
    """Starts merges that are due, unless the compactor is still at one."""
    global clock, window_done
    clock = now
    if a.due_window and now + 60 >= window_done:
        upto = window_done + a.due_window * 60
        piece = {k: v for r in runs["timers"] for k, v in r[0].items() if window_done < k[0] <= upto and k[0] > now}
        n = size(piece)
        read["timers"] += n; gets["timers"] += len(runs["timers"])
        wrote["timers merges"] += n; puts["timers merges"] += request_count(n)
        window_done = upto
    for family in ("state", "visibility", "history"):
        level = 0
        if family == "history" and a.history_once:
            for r in [r for r in runs[family] if r[2] == 1 and sum((r[0][k] or 0) + KEY for k in r[0] if r[0][k] is None or k not in live.get((family, k[0]), ())) * 2 > r[1]]:
                gone = {k: v for k, v in r[0].items() if v is not None and k in live.get((family, k[0]), ())}
                r[0], old, r[1] = gone, r[1], size(gone)
                read[family] += old; gets[family] += request_count(old)
                wrote[family + " merges"] += r[1]; puts[family + " merges"] += request_count(r[1]); deletes[family] += 1
            runs[family] = [r for r in runs[family] if r[1]]
        while level < (1 if family == "history" and a.history_once else 99):
            some = [r for r in runs[family] if r[2] == level]
            if len(some) < a.fanout:
                # A higher level may have had to wait for the compactor.
                if level >= max((r[2] for r in runs[family]), default=0):
                    break
                level += 1
                continue
            if a.bandwidth and busy_until > now:
                return
            older = [r for r in runs[family] if r[2] > level]
            merge(family, some, level + 1, not older)
            level += 1


live = {}  # what a reader could still want, by key: bytes
expiring = []
end = a.minutes * 60
commits = len(trace)
rows_done = 0
events = []
begins = [random.random() * end for _ in range(int(end * a.rate))]
begins += [1800 + random.random() * 300 for _ in range(int(300 * a.rate * (a.burst - 1)))]
for i, begun in enumerate(begins):
    for c, rows in enumerate(trace):
        events.append((begun + a.takes * c / commits, i, c))
    events.append((begun + a.takes + a.retention * 60, i, -1))
events.sort()
last_cycle, next_look, backlog = -1, 60, 0
for now, i, c in events:
    if now > end:
        break
    if int(now / a.cycle) != last_cycle:
        last_cycle = int(now / a.cycle)
        puts["log"] += 1
    if c < 0:  # retention: one row for each family says that the run is gone
        for family in ("state", "history", "visibility"):
            for k in [k for k in live.pop((family, i), ())]:
                memory[family][k] = None
        # The rows of a run are next to each other, so this is one row in the log.
        wrote["log"] += 3 * KEY
        continue
    for n, (op, table, key, length) in enumerate(trace[c]):
        family = FAMILY.get(table, "state")
        wrote["log"] += length + KEY
        memory_bytes += length + KEY
        rows_done += 1
        if family in ("timers", "tasks"):
            due = now + (a.timeout if family == "timers" else a.task_life)
            memory[family][(due, i, c, n)] = length
        elif op == "DELETE" and key == "*":
            for k in [k for k in live.get((family, i), ()) if k[1] == table]:
                memory[family][k] = None
                live[(family, i)].discard(k)
        else:
            k = (i, table, key)
            memory[family][k] = None if op == "DELETE" else length
            (live.setdefault((family, i), set()).discard if op == "DELETE" else live.setdefault((family, i), set()).add)(k)
    if memory_bytes > a.flush * (1 << 20):
        flush(now)
        compact(now)
    elif a.bandwidth and now >= busy_until and now - lateness[0] > 1:
        lateness[0] = now
        compact(now)
    if now >= next_look:
        next_look += 60
        stored = {f: sum(r[1] for r in rs) for f, rs in runs.items()}
        newest = defaultdict(dict)
        for f, rs in runs.items():
            for r in rs:
                newest[f].update(r[0])
        useful = {f: sum(v + KEY for k, v in rows.items() if v is not None and (f not in ("timers", "tasks") or k[0] > now)) for f, rows in newest.items()}
        history.append((now, sum(stored.values()), sum(useful.values()), {f: len(r) for f, r in runs.items()}, stored, useful))

done = len(begins)
print(f"{a.trace}, {a.rate:g} workflows/s for {a.minutes:g} min of virtual time, flush at {a.flush:g} MB, fanout {a.fanout}, timeouts {a.timeout:g} s, kept {a.retention:g} min")
total = sum(wrote.values())
print(f"written per workflow: {total / done / 1024:.1f} KB = log {wrote['log'] / done / 1024:.1f} + sorted runs {(total - wrote['log']) / done / 1024:.1f}; {total / wrote['log']:.2f} times the log")
for f in ("state", "history", "visibility", "timers", "tasks"):
    m = wrote[f + " merges"]
    print(f"  {f:11} first written {wrote[f] / done / 1024:6.2f} KB, merges write {m / done / 1024:6.2f} and read {read[f] / done / 1024:6.2f} KB")
back = {k: v for k, v in puts.items() if k != "log"}
print(f"requests per workflow: log {puts['log'] / done:.3f} PUTs, background {sum(back.values()) / done:.5f} PUTs and {sum(gets.values()) / done:.5f} GETs")
rate = (total - wrote["log"] + sum(read.values())) / end / (1 << 20)
print(f"largest merge reads {biggest / 1e6:.0f} MB; most runs at once {max((sum(h[3].values()) for h in history), default=0)}")
print(f"background moves {rate:.2f} MB/s; at 100 MB/s it could keep up with {a.rate * 100 / rate:,.0f} workflows/s" if rate else "")
for now, stored, useful, count, s, u in history[:: 5 if a.burst > 1 else max(1, len(history) // 6)]:
    print(f"  after {now / 60:3.0f} min: {stored / 1e6:7.1f} MB in runs, {100 * (1 - useful / stored) if stored else 0:3.0f}% garbage, runs {count}")
