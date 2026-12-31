#!/usr/bin/env python3
"""What a cold read costs with records in sorted runs, at 10 thousand, 1 million
and 100 million closed workflows.

Nothing here talks to a bucket. The number of runs follows from merging four of
a size (records.py). Times are drawn from published latencies of S3
(docs/survey/object-storage.md); requests of one round go out together, and a
round takes as long as its slowest request. For visibility, rows are generated
and the column chunks that a query can't skip are counted. For 100 million
workflows the counts of 1 million are scaled where that is linear.

Assumed: a block of 16 KB in key order, 10 bits of a filter for each key, rows
of visibility in groups of 8192 ordered by close time.
"""
import math
import random

random.seed(1)
STANDARD, EXPRESS = (25, 100, 12), (4, 9, 7)  # GET: median, 99th percentile, ms for each MB
STATE, HISTORY, VISIBILITY = 644, 9_000, 180  # bytes for a closed workflow of 10 activities (records.py)
BLOCK, GROUP, FLUSH = 16 << 10, 8192, 16e6
SIZES = [10_000, 1_000_000, 100_000_000]


def draw(l, requests, mb):
    sigma = math.log(l[1] / l[0]) / 2.326
    return max(l[0] * math.exp(random.gauss(0, sigma)) for _ in range(requests)) + l[2] * mb


def times(rounds, n=4000):
    """`rounds`: (requests at once, MB of the largest). Median and 99th percentile."""
    out = []
    for l in (STANDARD, EXPRESS):
        t = sorted(sum(draw(l, max(1, r), mb) for r, mb in rounds) for _ in range(n))
        out.append(f"{t[n // 2]:.0f} / {t[n * 99 // 100]:.0f} ms")
    return out


def line(what, rounds):
    s, e = times(rounds)
    print(f"  {what:58} {sum(r for r, _ in rounds):4} GETs in {len(rounds)} rounds, {sum(max(1, r) * mb for r, mb in rounds) * 1000:9,.0f} KB | Standard {s:>13} | Express {e:>11}")


def runs_of(total):
    """Runs on hand when four of a size are merged: 0 to 3 of each, 1.5 on average, and the oldest."""
    return max(1, round(1.5 * max(0, math.log(max(total / FLUSH, 1), 4)))) + 1


for n in SIZES:
    print(f"\n{n:,} closed workflows: state {n * STATE / 1e9:.2f} GB, history {n * HISTORY / 1e9:.1f} GB, visibility {n * VISIBILITY / 1e9:.2f} GB")
    state_runs, history_runs = runs_of(n * STATE), runs_of(n * HISTORY)
    index_mb = (n * STATE + n * HISTORY) / BLOCK * 32 / 1e6
    filter_mb = 2 * n * 10 / 8 / 1e6
    print(f"  runs: state {state_runs}, history {history_runs}. Index {index_mb:.1f} MB and filters {filter_mb:.1f} MB in all")
    line("state and history of a run, indexes in memory", [(2, 0.016)])
    part = min(0.064, (index_mb + filter_mb) / 2)
    line("the same, only the manifest in memory", [(state_runs + history_runs, part), (2, 0.016)])

print("\nA task queue after a takeover, only the manifest in memory (1 to 8 runs in records.py)")
for r in (1, 4, 8):
    line(f"the first tasks of a queue, {r} runs", [(r, 0.016)])
print("  The log since the last write to runs comes first in any case: at most 16 MB of rows")
for objects in (50, 500, 2000):
    line(f"that log in {objects} objects, 64 at a time", [(64, 16 / objects)] * math.ceil(objects / 64))

print("\nTimers after a takeover, with timeouts of an hour and pieces of 5 minutes (100 runs in records.py)")
print(f"  a directory of the pieces in the manifest: 100 runs of 12 pieces, 24 bytes each: {100 * 12 * 24 / 1e3:.0f} KB more in each manifest")
line("the piece that is due, merged already", [(1, 0.016)])
line("it wasn't merged yet: one piece of each of 100 runs", [(64, 0.1), (36, 0.1)])
line("without the directory: 100 footers first", [(64, 0.004), (36, 0.004), (64, 0.1), (36, 0.1)])

print("\nThe state of a run that isn't in memory, as runs pile up behind the compactor")
for r in (6, 20, 40, 60, 120):
    line(f"{r} runs, filters in the bucket: ask each", [(min(r, 64), 0.03)] + ([(r - 64, 0.03)] if r > 64 else []) + [(1, 0.016)])
print("  with filters in memory it stays at 1 GET, and 1% more for each run: 120 runs, 2.2 GETs")

# ---------------------------------------------------------------------------
# Visibility
N = 1_000_000
rows = []
for i in range(N):  # in the order in which they closed, a day of them
    close = i * 86_400 / N
    length = random.expovariate(1 / 60) if random.random() < 0.95 else random.expovariate(1 / 20_000)
    rows.append((close, close - length, int(50 * random.random() ** 2), "failed" if random.random() < 0.01 else "completed", random.randrange(100_000)))
groups = [rows[i : i + GROUP] for i in range(0, N, GROUP)]
zones = [(g[0][0], g[-1][0], min(r[1] for r in g), max(r[1] for r in g), {r[4] for r in g}) for g in groups]
WIDTH = {"close": 8, "start": 8, "type": 1, "status": 1, "customer": 8, "row": VISIBILITY}


def query(name, may, has, columns, limit=100):
    """Groups are read from the newest on until `limit` rows are found."""
    read = found = 0
    for g, z in zip(reversed(groups), reversed(zones)):
        if not may(z):
            continue
        read += 1
        found += sum(1 for r in g if has(r))
        if limit and found >= limit:
            break
    mb = read * GROUP * sum(WIDTH[c] for c in columns) / 1e6
    print(f"  {name:62} {read:4} of {len(groups)} groups, {mb:8.2f} MB of columns, {min(found, limit) if limit else found:7} rows")
    return read, mb, found


print(f"\nVisibility, {N:,} closed workflows of a day, groups of {GROUP}: 50 types, 1% failed, 100,000 customers")
customer = rows[N // 2][4]
hashed = lambda c: (lambda z: c in z[4] or random.random() < 0.01)  # a filter with 1% false answers
query("the newest 100", lambda z: True, lambda r: True, ["close"])
query("the newest 100 of a rare type", lambda z: True, lambda r: r[2] == 49, ["type"])
query("the newest 100 that failed", lambda z: True, lambda r: r[3] == "failed", ["status"])
query("started within one hour, long ago", lambda z: z[2] < 14_400 and z[3] >= 10_800, lambda r: 10_800 <= r[1] < 14_400, ["start"], None)
query("one customer, smallest and largest value only", lambda z: True, lambda r: r[4] == customer, ["customer"], None)
query("one customer, a filter for each group", hashed(customer), lambda r: r[4] == customer, ["customer"], None)
query("count by status, whole table", lambda z: True, lambda r: True, ["status"], None)
print(f"  filters for customers: {N * 10 / 8 / 1e6:.2f} MB for each million; an inverted index: about {N * 12 / 1e6:.0f} MB for each million")
print("\nThe same as requests (columns of one group are one GET; the directory of groups is in memory)")
line("the newest 100, or 100 of a type", [(1, 0.02), (1, 0.05)])
line("one customer, 1 million, no filter: every group", [(len(groups), 0.066), (10, 0.02)])
line("one customer, 100 million, no filter, 64 at a time", [(64, 0.066)] * math.ceil(100 * len(groups) / 64))
line("one customer, 1 million, filters from the bucket", [(1, 1.25), (12, 0.066)])
line("one customer, 100 million, filters in memory (125 MB)", [(64, 0.066)] * math.ceil((1000 + 122) / 64))
line("one customer, 100 million, inverted index, 4 runs", [(4, 0.016), (4, 0.016), (64, 0.02)] + [(64, 0.02)])
