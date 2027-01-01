#!/usr/bin/env python3
"""What the designs of docs/OBJECT_STORAGE.md cost and how long they take, by arithmetic.

    harness/bucket/designs.py

Nothing here is measured. Each input has where it is from. The workflow is the study's:
10 activities in turn, 43 commits if each step is one, 53 KB in the log (measured,
docs/survey/object-storage-records.md). A month is 30 days.
"""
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


def log_cost(workflows, logs, window, log, times=1):
    """Objects a second, and dollars a month. A window opens with the first commit in it."""
    objects = times * logs / (window / 1000 + 1 / (workflows * COMMITS / logs))
    gb = workflows * KB * MONTH / 1e6
    requests = objects * (1 + KEEPS_UP) * MONTH
    return objects, requests * PUT if log == "standard" else 3 * (requests * XPUT + gb * XGB)


def rest(workflows, servers):
    """Merges, checkpoints and cold reads, then traffic between zones, then servers."""
    n = workflows * MONTH
    checkpoints = servers * max(1 / 30, workflows * KB / servers / 65536) * 6 * MONTH
    bucket = (n * BACKGROUND_KB / PART_KB + checkpoints) * PUT + n * (READ_KB / PART_KB + COLD_GETS) * GET
    return bucket, n * BETWEEN_KB / 1e6 * ZONES_GB, servers * (LARGE if workflows > 1000 else SMALL)


def quantiles(f, n=20000):
    r = random.Random(1)
    v = sorted(f(r) for _ in range(n))
    return v[n // 2], v[n * 99 // 100]


print("Dollars a month: the log, and in brackets all with merges, traffic between zones and servers\n")
print("| Workflows a second | Design | Logs | Standard, 20 ms | Standard, 100 ms | Three zones, 5 ms | Three zones, 20 ms |\n|---|---|---|---|---|---|---|")
for workflows, groups, servers in ((1, 1, 3), (10, 10, 3), (100, 20, 3), (10_000, 120, 12)):
    for name, logs, times in (
        ("A, a log for each group", groups, 1),
        ("B, and its sequencers", servers, 2),
        ("D, a log for each server", servers, 1),
        ("D, all on one of them", 1, 1),
    ):
        if name.endswith("them") and workflows > 1000:
            continue
        cells = [log_cost(workflows, logs, w, log, times)[1] for w, log in ((20, "standard"), (100, "standard"), (5, "zones"), (20, "zones"))]
        more = sum(rest(workflows, servers))
        print(f"| {workflows:,} | {name} | {logs} | " + " | ".join(f"${c:,.0f} (${c + more:,.0f})" for c in cells) + " |")
print("\nWhat is in the brackets besides the log: " + "; ".join("{:,}: merges and reads ${:,.0f}, zones ${:,.0f}, servers ${:,.0f}".format(w, *rest(w, s)) for w, s in ((1, 3), (10, 3), (100, 3), (10_000, 12))) + ".")
print("C would pay next to nothing for its log. It has no row, as it takes too long (below).")

print("\nUntil one write counts, and a workflow with 10 activities (workers take no time), ms: median / 99th\n")
print("| | One write | 10 activities |\n|---|---|---|")
for name, window, log, waits, rounds in (
    ("Temporal, on a database that takes 5 / 25 (assumed)", None, None, 4, 1),
    ("A and D, Standard, 20 ms", 20, "standard", 2, 1),
    ("A and D, three zones, 5 ms", 5, "zones", 2, 1),
    ("D, three zones, if queues heard of tasks only once they are saved", 5, "zones", 4, 1),
    ("B, Standard, 20 ms", 20, "standard", 4, 2),
    ("B, three zones, 5 ms", 5, "zones", 4, 2),
    ("C, a table commit each second", 1000, "standard", 4, 3),
):
    if window is None:
        one = lambda r: takes(r, ((5, 25), (5, 25)))
    elif name[0] == "C":
        one = lambda r: r.random() * window + sum(save(r, log) for _ in range(rounds))
    else:
        one = lambda r: sum(r.random() * window + save(r, log) for _ in range(rounds))
    chain = quantiles(lambda r: sum(one(r) for _ in range(ACTIVITIES * waits + 2)), 2000)
    print(f"| {name} | {' / '.join(f'{v:,.0f}' for v in quantiles(one))} | {' / '.join(f'{v:,.0f}' for v in chain)} |")
full = lambda log, window: quantiles(lambda r: r.random() * window + save(r, log, 1.0))
print("\nWith objects of 1 MB, as at 35,000 commits a second on a server: Standard {:.0f} / {:.0f}, three zones {:.0f} / {:.0f}.".format(*full("standard", 20), *full("zones", 5)))

print("\n1 billion closed runs, stored, a month\n")
for what, tb in (
    ("histories of 11.3 KB, 3.9 KB in columns with zstd (measured)", 3.9),
    ("index of seven attributes, workflow IDs and columns, 33 bytes a run (measured on 1 million)", 0.033),
    ("the closed state by ID, 1.5 KB (assumed)", 1.5),
):
    print(f"- {what}: {tb} TB, ${tb * 1000 * GB_MONTH:,.0f}")
