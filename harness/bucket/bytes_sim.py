#!/usr/bin/env python3
"""How checkpoints, merges and deletes keep up at full load (docs/OBJECT_STORAGE.md).

    harness/bucket/bytes_sim.py

A simulation in virtual time of what one server writes in the background. Sizes are
those of real rows: records.py gives, for workflows of 10 activities that take 2 s,
what each view writes for one of them when memory is written out. What a PUT or a GET
takes is drawn as in latency.blood for S3 Standard. Assumed: what one connection
brings (80 MB a second), what one core merges (300 MB a second, with compression), and
how much of the network the background may have.

A checkpoint waits until its files and then its own list are there. New work waits if
the next is due before that, which is counted as standing still. The model has no keys:
"files to look in" is an upper bound, as a run's rows are only in files of its lifetime,
and a filter in memory for each file leaves out nearly all others.
"""
import heapq
import math
import random
from collections import defaultdict

LOG_KB = 53  # of one workflow in the log (measured)
# KB of one workflow in the first file of each view, when memory is written out after
# so many seconds (records.py --rate 42 --minutes 3 --flush 3.2, 12.8 and 51 --takes 2).
FIRST = {
    1.4: dict(state=2.59, history=8.54, runs=0.43, timers=4.03, tasks=0.11),
    5.7: dict(state=1.57, history=8.30, runs=0.27, timers=3.92, tasks=0.02),
    23: dict(state=1.22, history=7.63, runs=0.21, timers=1.34, tasks=0.01),
}
SHRINKS = dict(state=0.75, history=1.0, runs=0.8)  # what a merge leaves of what it reads
NEVER = ("timers", "tasks")  # a file goes when all in it is done
PART = 8.0  # MB in one request
WIRE, CORE = 80.0, 300.0


def takes(r, mid, high):
    return math.exp(r.gauss(math.log(mid), math.log(high / mid) / 2.326))


def first(view, seconds):
    near = min(FIRST, key=lambda s: abs(math.log(s / max(seconds, 0.1))))
    return FIRST[near][view]


def run(rate=833, memory=256, fan=4, merges=4, network=400, seconds=1800, objects=200, copies=3, batch=1000, blocks=False, log_kb=LOG_KB, scale=1.0, seed=1):
    """`objects` of the log a second, each `copies` times. With `blocks`, memory isn't
    written out while objects of the log are deleted. Gives what the last half of the time looked like."""
    r = random.Random(seed)
    now, tiers, busy = 0.0, {v: defaultdict(list) for v in FIRST[1.4]}, 0
    due, last, still = [], 0.0, 0.0
    log_rate = rate * log_kb / 1000
    every = memory / log_rate
    puts = gets = merged = 0
    dead, deleting, gone = 0.0, False, 0
    worst, looks, most, backlog = 0, [], 0, []
    at = every
    heap = [(every, 0, "checkpoint", None)]
    n = 1
    active = 0

    def push(t, what, x=None):
        nonlocal n
        heapq.heappush(heap, (t, n, what, x))
        n += 1

    def write(mb):
        """A file, its parts eight at a time."""
        parts = max(1, math.ceil(mb / PART))
        each = mb / parts / WIRE
        return sum(max(takes(r, 28, 137) for _ in range(min(8, parts - i))) / 1000 + each for i in range(0, parts, 8)), parts

    def start():
        """Small files first, as they are what makes reads slow."""
        nonlocal active, puts, gets, merged, most, deleting
        while active < merges:
            best = None
            for view, sizes in tiers.items():
                if view in NEVER:
                    continue
                for tier in sorted(sizes):
                    if len(sizes[tier]) >= fan and (best is None or tier < best[1]):
                        best = (view, tier)
            if best is None:
                break
            view, tier = best
            files, tiers[view][tier] = tiers[view][tier][:fan], tiers[view][tier][fan:]
            read = sum(files)
            out = read * SHRINKS[view]
            share = min(WIRE * 8, CORE, network / merges)
            t, parts = write(out)
            t += (read + out) / share + takes(r, 25, 100) / 1000
            puts, gets, merged = puts + parts, gets + math.ceil(read / PART) * 1, merged + out
            active += 1
            held[view].append((fan, tier))
            push(now + t, "merged", (view, tier, out))
        most = max(most, active)
        if dead >= 1 and not deleting:
            deleting = True
            some = min(batch, dead)
            push(now + takes(r, 28, 137) / 1000, "deleted", some)

    held = {v: [] for v in tiers}
    half = seconds / 2
    counted = [0, 0, 0.0, 0]
    while heap and heap[0][0] < seconds:
        now, _, what, x = heapq.heappop(heap)
        if what == "checkpoint":
            length = 0.0
            for view in tiers:
                mb = rate * every * first(view, every) * scale / 1000
                t, parts = write(mb)
                length, puts = max(length, t), puts + parts
                if view in NEVER:
                    dead += 1  # as many go as come, a little later
                else:
                    tiers[view][0].append(mb)
            length += takes(r, 28, 137) / 1000  # the list itself
            puts += 1
            if blocks:
                length += objects * copies * every / batch * 0.039  # the mean of a PUT
            else:
                dead += objects * copies * every
            last = length
            next_due = now + every
            if length > every:
                still += length - every
                next_due = now + length
            push(next_due, "checkpoint")
        elif what == "merged":
            view, tier, out = x
            active -= 1
            held[view].remove((fan, tier))
            tiers[view][tier + 1].append(out)
            dead += fan
        elif what == "deleted":
            dead -= x
            gone += x
            deleting = False
        start()
        files = {v: sum(len(f) for f in tiers[v].values()) + sum(h[0] for h in held[v]) for v in tiers if v not in NEVER}
        worst = max(worst, max(files.values()))
        if now > half:
            looks.append(files["state"])
            backlog.append(dead)
    return dict(every=every, last=last, still=min(100, still / now * 100), puts=puts / seconds, merged=merged / seconds, most=most, state=sorted(looks)[len(looks) // 2], worst=worst, dead=dead, gets=gets / seconds)


def row(name, **k):
    a = [run(seed=s, **k) for s in range(3)]
    m = lambda key: sum(x[key] for x in a) / len(a)
    print(f"| {name} | {m('every'):.1f} s | {m('puts'):.1f} | {m('merged'):.0f} MB/s | {max(x['most'] for x in a)} | {m('state'):.0f} | {max(x['worst'] for x in a)} | {m('still'):.0f}% | {m('dead'):,.0f} |")


print("One server of 12 at 10,000 workflows a second, after half an hour\n")
print("| | A checkpoint each | PUTs a second | Merged | Merges at once | Files of state to look in | The most of any view | Stands still | Objects that wait to be deleted |\n|---|---|---|---|---|---|---|---|---|")
row("64 MB of memory", memory=64)
row("256 MB", memory=256)
row("1 GB", memory=1024)
row("256 MB, one merge at a time", memory=256, merges=1)
row("64 MB, one merge at a time", memory=64, merges=1)
row("256 MB, merges get 50 MB a second", memory=256, network=50)
row("256 MB, deleted one by one, beside the rest", memory=256, batch=1)
row("256 MB, deleted one by one, and memory waits for it", memory=256, batch=1, blocks=True)
row("64 MB, twice the load", memory=64, rate=1666)
row("256 MB, twice the load", memory=256, rate=1666)
print("\nLike today's server with 1,000 short workflows a second: 16 MB of memory, 70 objects of the log a second\n")
print("| | A checkpoint each | PUTs a second | Merged | Merges at once | Files of state to look in | The most of any view | Stands still | Objects that wait to be deleted |\n|---|---|---|---|---|---|---|---|---|")
SMALL = dict(rate=1000, memory=16, log_kb=6, scale=0.25, objects=70, copies=1, merges=1, network=100, seconds=1800)
row("deleted one by one, and memory waits for it", batch=1, blocks=True, **SMALL)
row("deleted a thousand at once", batch=1000, **SMALL)
