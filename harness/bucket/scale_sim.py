#!/usr/bin/env python3
"""When are shards cut, joined and moved? The rules of docs/OBJECT_STORAGE.md, under load.

    harness/bucket/scale_sim.py

A model of load and not of safety (that is fence_sim.py). Time goes in steps of a second. A
namespace's load is spread evenly over its keys, but for a hot key. Each shard can use one core.

- cut: a shard that has used more than half a core over the last 10 s is cut by its owner into
  as many parts as bring each to a quarter, 16 at most. If it is at its limit, it can't know how
  much more there is, so then it is 8. A single key that has most of the load gets a shard of its
  own, which isn't cut again.
- move: the server with the lowest log number moves shards from the busiest server to the least
  busy, as long as they differ by more than a fifth of the average and the move brings them
  nearer. A server gives and takes 4 a second at most.
- join: two neighbors that have used less than a twentieth of a core together for ten minutes. If
  they are on two servers, one is moved first.
- rest: a shard that was made or moved isn't joined or moved for balance for 5 minutes, unless
  its server is over 80%. It can be cut at once.
- writers: one more server gets shards once the average is over 60%, and one fewer below 30%.
"""
import random

CORES, STOP = 16, 0.3  # of a server; seconds that a shard stands still when it is cut or moved


class Shard:
    def __init__(self, lo, hi, server, now, hot=False):
        self.lo, self.hi, self.server, self.born, self.hot = lo, hi, server, now, hot
        self.used, self.quiet, self.stopped = 0.0, 0, 0.0


def run(load, seconds, servers, least=1, hot=0.0, crash=None, add=None, show=()):
    """`load(t)` in cores. What the cluster does with it."""
    r = random.Random(1)
    writers, alive = [0], list(range(servers))
    while len(writers) < least:
        writers.append(len(writers))
    shards = [Shard(0.0, 1.0, 0, -1000)]
    count = dict.fromkeys(("cuts", "moves", "joins"), 0)
    behind, worst, ready, rows = 0.0, 0.0, None, []
    for t in range(seconds):
        if crash and t == crash[0]:
            alive.remove(crash[1])
            writers = [w for w in writers if w != crash[1]]
            for s in shards:
                if s.server == crash[1]:
                    s.server, s.stopped = r.choice(writers), 5  # its log is ended first
        want = load(t)
        at = lambda s: ((s.hi - s.lo) * want * (1 - hot)) + (want * hot if s.lo <= 0.3 < s.hi else 0)
        busy = {w: 0.0 for w in writers}
        for s in shards:
            s.need = at(s)
            s.can = min(s.need, 1.0) * max(0.0, 1 - s.stopped)
            s.stopped = max(0.0, s.stopped - 1)
            busy[s.server] = busy.get(s.server, 0) + s.can
        done = sum(s.can * min(1, CORES / max(busy[s.server], 1e-9)) for s in shards)
        for s in shards:
            s.can *= min(1, CORES / max(busy[s.server], 1e-9))
            s.used += (s.can - s.used) / 10
        short = 1 - done / want if want else 0
        worst = max(worst, short)
        ready = (ready or t) if short < 0.02 else None
        # Cut. Each owner decides by itself.
        new = []
        for s in shards:
            if s.used > 0.5 and not s.hot and t - s.born > 5:
                parts = 8 if s.can > 0.95 else min(16, max(2, int(s.used / 0.25) + 1))
                hot_here = s.lo <= 0.3 < s.hi and want * hot > s.need / 2
                edges = [s.lo + (s.hi - s.lo) * i / parts for i in range(parts + 1)]
                if hot_here:
                    edges = sorted({s.lo, 0.3, 0.3 + 1e-9, s.hi})
                for lo, hi in zip(edges, edges[1:]):
                    if hi > lo:
                        n = Shard(lo, hi, s.server, t, hot_here and lo == 0.3)
                        n.used, n.stopped = s.used / parts, STOP
                        new.append(n)
                count["cuts"] += 1
            else:
                new.append(s)
        shards = new
        # Writers.
        total = {w: sum(s.used for s in shards if s.server == w) for w in writers}
        mean = sum(total.values()) / len(writers) / CORES
        if mean > 0.6 and len(writers) < len(alive) or len(writers) < min(least, len(alive)):
            spare = [x for x in alive if x not in writers]
            for w in spare[: max(1, int(len(writers) * mean / 0.45) - len(writers))]:
                writers.append(w)
                total[w] = 0.0
        elif mean < 0.3 and len(writers) > least and t % 60 == 0:
            goes = writers.pop()
            for s in shards:
                if s.server == goes:
                    s.server, s.stopped, s.born = min(writers, key=lambda w: sum(x.used for x in shards if x.server == w)), STOP, t
                    count["moves"] += 1
        # Move.
        did = {}
        total = {w: sum(s.used for s in shards if s.server == w) for w in writers}
        for _ in range(4 * len(writers)):
            able = [w for w in writers if did.get(w, 0) < 4]
            if len(able) < 2:
                break
            high, low = max(able, key=total.get), min(able, key=total.get)
            gap = total[high] - total[low]
            if gap < 0.2 * sum(total.values()) / len(writers) or gap < 0.2:
                break
            fits = [s for s in shards if s.server == high and 0.01 < s.used < gap and (t - s.born > 300 or total[high] > 0.8 * CORES or s.born > t - 15)]
            if not fits:
                did[high] = 4
                continue
            s = min(fits, key=lambda s: abs(s.used - gap / 2))
            s.server, s.stopped, s.born = low, s.stopped + STOP, t - 20
            total[high] -= s.used
            total[low] += s.used
            did[high], did[low] = did.get(high, 0) + 1, did.get(low, 0) + 1
            count["moves"] += 1
        # Join.
        shards.sort(key=lambda s: s.lo)
        i = 0
        while i < len(shards) - 1:
            x, y = shards[i], shards[i + 1]
            x.quiet = x.quiet + 1 if x.used + y.used < 0.05 else 0
            if x.quiet > 600 and t - max(x.born, y.born) > 300 and not (x.hot or y.hot):
                if x.server != y.server:
                    y.server, y.stopped = x.server, STOP
                    count["moves"] += 1
                x.hi, x.used, x.quiet, x.born, x.stopped = y.hi, x.used + y.used, 0, t, STOP
                del shards[i + 1]
                count["joins"] += 1
            i += 1
        if t in show:
            rows.append((t, want, len(writers), len(shards), short))
    each = [sum(s.used for s in shards if s.server == w) for w in writers]
    return dict(count, writers=len(writers), shards=len(shards), **{"carried all from second": ready, "most and least busy, cores": (round(max(each), 1), round(min(each), 1)), "short in the end": round(short, 3), "rows": rows})


def tell(what, **args):
    found = run(**args)
    rows = found.pop("rows")
    print(f"\n{what}\n  {found}")
    for t, want, writers, shards, short in rows:
        print(f"  after {t:5} s: {want:6.1f} cores wanted, {writers:3} servers, {shards:4} shards, {100 * short:4.0f}% not done")


if __name__ == "__main__":
    tell("A tenant of 0.2 cores wants 10 from one second to the next, on a cluster of 3", load=lambda t: 0.2 if t < 60 else 10, seconds=1800, servers=3, show=(60, 75, 90, 120, 180))
    tell("The same to 250 cores, with 30 servers there", load=lambda t: 0.2 if t < 60 else 250, seconds=1800, servers=30, show=(60, 75, 90, 120, 180, 300))
    tell("It doubles each 10 minutes from 1 core to 250", load=lambda t: min(250, 2 ** (t / 600)), seconds=7200, servers=30, show=(600, 1800, 3600, 5400))
    tell("Up and down between 2 and 20 cores each hour, for 6 hours", load=lambda t: 11 + 9 * __import__("math").sin(t / 573), seconds=21600, servers=3)
    tell("A steady load of 40 cores, for 3 hours", load=lambda t: 40, seconds=10800, servers=6)
    tell("One key with half of 1.6 cores", load=lambda t: 1.6, seconds=3600, servers=3, hot=0.5)
    tell("20 cores on 3 servers that all write, and one dies after 20 minutes", load=lambda t: 20, seconds=2400, servers=3, least=3, crash=(1200, 1), show=(1199, 1201, 1205, 1210, 1230))
    tell("250 cores, and then next to nothing for two hours", load=lambda t: 250 if t < 1800 else 0.5, seconds=9000, servers=30, show=(1799, 2400, 3600, 8999))
