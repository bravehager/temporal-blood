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

# Dollars, us-east-1, AWS's price file of 2026-12-14 (docs/survey/object-storage-systems.md).
PUT, GET, GB_MONTH = 5e-6, 0.4e-6, 0.023
XPUT, XGB = 1.13e-6, 0.0032  # S3 Express One Zone: a PUT, and a GB sent

# Milliseconds, median and 99th percentile. Standard: SlateDB's benchmark for the median; its
# 99th is 60 and another's 137, so 100 here. Express: Turso's 6.4 and 12, one zone, both reported.
# Other zones are 0.5 ms further (network only, nobody has measured S3 itself).
STANDARD, EXPRESS = (28, 100), (6.9, 12.5)


def takes(r, p):
    return math.exp(r.gauss(math.log(p[0]), math.log(p[1] / p[0]) / 2.326))


def save(r, log):
    """One object, until it counts."""
    return takes(r, STANDARD) if log == "standard" else sorted(takes(r, EXPRESS) for _ in range(3))[1]


def log_cost(workflows, logs, window, log):
    """Objects a second, and dollars a month. A window opens with the first commit in it."""
    commits = workflows * COMMITS / logs
    objects = logs / (window / 1000 + 1 / commits)
    gb = workflows * KB * MONTH / 1e6
    return objects, objects * MONTH * PUT if log == "standard" else 3 * (objects * MONTH * XPUT + gb * XGB)


def quantiles(f, n=20000):
    r = random.Random(1)
    v = sorted(f(r) for _ in range(n))
    return v[n // 2], v[n * 99 // 100]


def wait(r, window, log, rounds=1):
    return sum(r.random() * window + save(r, log) for _ in range(rounds))


print("Writes to the log: objects a second and dollars a month\n")
print("| Workflows a second | Design | Logs | Standard, 20 ms | Standard, 100 ms | Three zones, 5 ms | Three zones, 20 ms |\n|---|---|---|---|---|---|---|")
for workflows, groups, servers in ((1, 1, 1), (10, 10, 3), (100, 20, 3), (10_000, 120, 12)):
    for name, logs in (("A, a log for each group", groups), ("B, and its sequencer", 2 * servers), ("D, a log for each server", servers)):
        cells = [log_cost(workflows, logs, w, log) for w, log in ((20, "standard"), (100, "standard"), (5, "zones"), (20, "zones"))]
        print(f"| {workflows:,} | {name} | {logs} | " + " | ".join(f"{o:,.0f}, ${c:,.0f}" for o, c in cells) + " |")

print("\nUntil one write counts, and a workflow with 10 activities (workers take no time), ms: median / 99th\n")
print("| | One write | 10 activities |\n|---|---|---|")
for name, window, log, waits, rounds in (
    ("Temporal today, database at 5 ms, each step waits", None, None, 4, 1),
    ("A and D, Standard, 20 ms", 20, "standard", 2, 1),
    ("A and D, three zones, 5 ms", 5, "zones", 2, 1),
    ("D, and a workflow task goes out unsaved", 5, "zones", 1, 1),
    ("B, Standard, 20 ms", 20, "standard", 4, 2),
    ("B, three zones, 5 ms", 5, "zones", 4, 2),
    ("C, a table commit each second", 1000, "standard", 4, 3),
):
    if window is None:
        one = lambda r: takes(r, (5, 25))
    elif name[0] == "C":
        one = lambda r: r.random() * window + sum(save(r, log) for _ in range(rounds))
    else:
        one = lambda r: wait(r, window, log, rounds)
    chain = quantiles(lambda r: sum(one(r) for _ in range(ACTIVITIES * waits + 2)), 2000)
    print(f"| {name} | {' / '.join(f'{v:,.0f}' for v in quantiles(one))} | {' / '.join(f'{v:,.0f}' for v in chain)} |")

print("\n1 billion closed runs, stored, a month\n")
for what, tb in (("histories of 11.3 KB, 3.9 KB in columns with zstd (measured, docs/survey/object-storage-systems.md)", 3.9), ("index of search attributes, 33 bytes a run (measured on 1 million)", 0.033), ("what is kept by ID, 150 bytes a run (assumed)", 0.15)):
    print(f"- {what}: {tb} TB, ${tb * 1000 * GB_MONTH:,.0f}")
