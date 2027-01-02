#!/usr/bin/env python3
"""What the designs of docs/OBJECT_STORAGE.md cost and how long they take, by arithmetic.

    harness/bucket/designs.py

Only what is called measured is. Each input has where it is from. The workflow is the study's:
10 activities in turn, 43 commits if each step is one, 53 KB in the log (measured,
docs/survey/object-storage-records.md). A month is 30 days.
"""
import heapq
import math
import random

MONTH = 30 * 86400
COMMITS, KB, ACTIVITIES = 43, 53, 10

# Dollars, us-east-1, AWS's price files (docs/survey/object-storage-systems.md).
PUT, GET, GB_MONTH = 5e-6, 0.4e-6, 0.023
XPUT, XGB = 1.13e-6, 0.0032  # S3 Express One Zone: a PUT, and a GB sent
ZONES_GB = 0.02  # a GB from a server in one zone to one in another, both ends
# A server and its hours: m7g.large for the small, m7g.4xlarge (16 cores) for 10,000 a second.
SMALL, LARGE = 0.0816 * 720, 0.6528 * 720

# Milliseconds, median and 99th percentile, for a small object and one of 1 MB.
# Standard, small: SlateDB's benchmark has 28 and 60, another 137 for the 99th, so 100 here.
# Express, small: Turso's 6.4 and 12 (reported), and 0.5 for another zone (the network alone).
# 1 MB: from what was measured at 500 KB and 2 MB (reported, and Milliscale).
STANDARD, EXPRESS = ((28, 100), (73, 150)), ((6.9, 12.5), (14, 27))
STALLS = 1 / 8000  # one request in so many takes seconds (workerd, for another store)
KEEPS_UP = 0.02  # second tries, as a share of all
BACKGROUND_KB, READ_KB, PART_KB = 36, 28, 8192  # written and read by merges for a workflow
COLD_GETS = 0.1  # for a workflow, assumed
BETWEEN_KB = 35 * 2 / 3  # of a workflow, from server to client and back, in another zone


def takes(r, p, mb=0.0):
    (a, b), (c, d) = p
    mid, high = a + (c - a) * min(mb, 1), b + (d - b) * min(mb, 1)
    return math.exp(r.gauss(math.log(mid), math.log(high / mid) / 2.326))


def one_try(r, p, mb):
    return takes(r, p, mb) + (r.uniform(2000, 6000) if r.random() < STALLS else 0)


def put(r, p, mb):
    """With a second try once the first has taken 1.5 times the 99th percentile."""
    after = 1.5 * (p[0][1] + (p[1][1] - p[0][1]) * min(mb, 1))
    first = one_try(r, p, mb)
    return first if first < after else min(first, after + one_try(r, p, mb))


def save(r, log, mb=0.0):
    """One object, until it counts."""
    return put(r, STANDARD, mb) if log == "standard" else sorted(put(r, EXPRESS, mb) for _ in range(3))[1]


WAITS = ACTIVITIES * 2 + 2
MOST = 4  # objects of a log on their way at once


def line(rate, waits, draw, window, most, eager=False, seconds=40, seed=1, server=6, every=False):
    """Workflows that each wait for the log `waits` times in turn, and share one log. At
    most `most` objects are on their way, and one counts once all before it are there.
    With `eager`, an object goes at once if none is on its way. `server` is what server
    and worker take for a step: with no latency added, a workflow with 22 took 144 ms. Gives the wait for one write, the time of a workflow
    (both median and 99th percentile) and objects for each workflow."""
    r, events, n, t = random.Random(seed), [], 0, 0.0

    def push(at, what, x):
        nonlocal n
        n += 1
        heapq.heappush(events, (at, n, what, x))

    while t < seconds * 1000:
        t += r.expovariate(rate / 1000)
        push(t, "commit", (t, waits))
    gathers, cut, flight, objects, head, one, all_ = [], 0.0, 0, [], 0, [], []
    while events:
        now, _, what, x = heapq.heappop(events)
        if what == "commit":
            if not gathers:
                cut = now if eager and not flight else now + window
                push(cut, "cut", None)
            gathers.append((now, x))
        elif what == "there":
            x[0], flight = True, flight - 1
            while head < len(objects) and objects[head][0]:
                for since, (start, left) in objects[head][1]:
                    one.append(now - since)
                    if left > 1:
                        push(now + server, "commit", (start, left - 1))
                    else:
                        all_.append(now - start)
                head += 1
            if eager and not flight:
                cut = now
        if gathers and flight < most and now >= cut - 1e-9:
            o = [False, gathers]
            objects.append(o)
            gathers, flight = [], flight + 1
            push(now + draw(r), "there", o)
    one.sort(), all_.sort()
    if every:
        return one
    at = lambda v: (v[len(v) // 2], v[len(v) * 99 // 100])
    return at(one), at(all_), len(objects) / len(all_)


def log_cost(workflows, logs, window, log, times=1):
    """Objects a second, and dollars a month. The line says how many objects there are."""
    rate = workflows / logs
    mb = KB * rate / 1000 * max(window, 20) / 1000
    seconds = 200 if rate < 1 else 40 if rate < 50 else 6
    each = line(rate, WAITS, lambda r: save(r, log, mb), window, MOST, True, seconds)[2]
    objects = times * workflows * each
    gb = workflows * KB * MONTH / 1e6
    requests = objects * (1 + KEEPS_UP) * MONTH
    return objects, requests * PUT if log == "standard" else 3 * (requests * XPUT + gb * XGB)


def rest(workflows, servers):
    """Merges, checkpoints and cold reads, then traffic between zones, then servers."""
    n = workflows * MONTH
    checkpoints = servers * max(1 / 30, workflows * KB / servers / 262144) * 6 * MONTH
    bucket = (n * BACKGROUND_KB / PART_KB + checkpoints) * PUT + n * (READ_KB / PART_KB + COLD_GETS) * GET
    return bucket, n * BETWEEN_KB / 1e6 * ZONES_GB, servers * (LARGE if workflows > 1000 else SMALL)


def quantiles(f, n=20000):
    r = random.Random(1)
    v = sorted(f(r) for _ in range(n))
    return v[n // 2], v[n * 99 // 100]


print("Dollars a month: the log, and in brackets all with merges, traffic between zones and servers\n")
print("| Workflows a second | Design | Logs | Standard, 10 ms | Standard, 100 ms | Three zones, 2 ms | Three zones, 20 ms |\n|---|---|---|---|---|---|---|")
for workflows, groups, servers in ((1, 1, 3), (10, 10, 3), (100, 20, 3), (10_000, 120, 12)):
    for name, logs, times in (
        ("A, a log for each group", groups, 1),
        ("B, and its sequencers", servers, 2),
        ("D, a log for each server", servers, 1),
        ("D, all on one of them", 1, 1),
    ):
        if name.endswith("them") and workflows > 1000:
            continue
        cells = [log_cost(workflows, logs, w, log, times)[1] for w, log in ((10, "standard"), (100, "standard"), (2, "zones"), (20, "zones"))]
        more = sum(rest(workflows, servers))
        print(f"| {workflows:,} | {name} | {logs} | " + " | ".join(f"${c:,.0f} (${c + more:,.0f})" for c in cells) + " |")
print("\nWhat is in the brackets besides the log: " + "; ".join("{:,}: merges and reads ${:,.0f}, zones ${:,.0f}, servers ${:,.0f}".format(w, *rest(w, s)) for w, s in ((1, 3), (10, 3), (100, 3), (10_000, 12))) + ".")
print("C would pay next to nothing for its log. It has no row, as it takes too long (below).")


# Measured on a real server of today (the study's, at a66ec74) with MinIO and the latency of
# latency.blood added to each request, a worker on Temporal's Rust SDK, 15 to 25 s each.
MEASURED = ((0.2, "one alone", "901 / 1,072", "23.9"), (2, "2 a second", "1,083 / 1,372", "21.5"), (10, "10 a second", "1,677 / 2,162", "6.7"), (20, "20 a second", "1,926 / 2,611", "3.5"))
TODAY = lambda r: takes(r, ((28, 137), (40, 149)))

print("\nThe model of a log's line, against today's server: a workflow with 10 activities, ms, median / 99th\n")
print("| | Measured | Modeled | PUTs for each, measured | Modeled |\n|---|---|---|---|---|")
for rate, name, time, puts in MEASURED:
    _, chain, objects = line(rate, WAITS, TODAY, 0, 4)
    print(f"| {name} | {time} | {chain[0]:,.0f} / {chain[1]:,.0f} | {puts} | {objects:.1f} |")

# The study tried it on its own server, two runs each (docs/survey/object-storage-records.md there, e5fe43d).
TRIED = (("not at all", 0, False, "0.90", "1.44", "69"), ("20 ms, always", 20, False, "1.36", "1.38", "22"), ("10 ms, while another is on its way", 10, True, "0.92", "1.24", "41"), ("20 ms, while another is on its way", 20, True, "0.95", "1.40", "35"))
print("\nWhat waiting before a write brings on today's server, 10 activities, median in s, measured / modeled\n")
print("| A write waits | 1 a second | 10 a second | PUTs a second at 10 |\n|---|---|---|---|")
for name, window, eager, *got in TRIED:
    (_, one, _), (_, ten, n) = (line(rate, WAITS, TODAY, window, 4, eager) for rate in (1, 10))
    print(f"| {name} | {got[0]} / {one[0] / 1000:.2f} | {got[1]} / {ten[0] / 1000:.2f} | {got[2]} / {10 * n:.0f} |")

print("\nUntil one write counts, and a workflow with 10 activities (server and worker take 132 ms of it), ms: median / 99th\n")
print("| | Alone: one write | 10 activities | 100 a second: one write | 10 activities |\n|---|---|---|---|---|")
show = lambda v: f"{v[0]:,.0f} / {v[1]:,.0f}"
for name, window, log, waits in (
    ("D, Standard, 10 ms", 10, "standard", WAITS),
    ("D, three zones, 2 ms", 2, "zones", WAITS),
    ("D, three zones, if queues heard of tasks only once they are saved", 2, "zones", ACTIVITIES * 4 + 2),
):
    cells = []
    for rate in (0.2, 100):
        one, chain, _ = line(rate, waits, lambda r: save(r, log), window, MOST, True, server=6 * WAITS / waits)
        cells += [show(one), show(chain)]
    print(f"| {name} | " + " | ".join(cells) + " |")
for name, window, log, waits, rounds in (
    ("Temporal, on a database that takes 5 / 25 (assumed)", None, None, 4, 1),
    ("B, Standard, 20 ms, without a line", 20, "standard", 4, 2),
    ("B, three zones, 5 ms, without a line", 5, "zones", 4, 2),
    ("C, a table commit each second", 1000, "standard", 4, 3),
):
    if window is None:
        one = lambda r: takes(r, ((5, 25), (5, 25)))
    elif name[0] == "C":
        one = lambda r: r.random() * window + sum(save(r, log) for _ in range(rounds))
    else:
        one = lambda r: sum(r.random() * window + save(r, log) for _ in range(rounds))
    chain = quantiles(lambda r: 6 * WAITS + sum(one(r) for _ in range(ACTIVITIES * waits + 2)), 2000)
    print(f"| {name} | {show(quantiles(one))} | {show(chain)} | | |")
slow = lambda log, window: (lambda v: v[int(len(v) * 0.5 ** 0.01)])(line(100, WAITS, lambda r: save(r, log), window, MOST, True, every=True))
print("\nA list that asks 100 servers, median: Standard {:.0f}, three zones {:.0f}.".format(slow("standard", 10), slow("zones", 2)))
full = lambda log, window: line(1000, 4, lambda r: save(r, log, 1.0), window, MOST, True, 5)[0]
print("\nWith objects of 1 MB, as at 35,000 commits a second on a server: Standard {:.0f} / {:.0f}, three zones {:.0f} / {:.0f}.".format(*full("standard", 10), *full("zones", 2)))

print("\n1 billion closed runs, stored, a month\n")
for what, tb in (
    ("histories of 11.3 KB, 3.9 KB in columns with zstd (measured)", 3.9),
    ("index of seven attributes, workflow IDs and columns, 33 bytes a run (measured on 1 million)", 0.033),
    ("the closed state by ID, 1.5 KB (assumed)", 1.5),
):
    print(f"- {what}: {tb} TB, ${tb * 1000 * GB_MONTH:,.0f}")
