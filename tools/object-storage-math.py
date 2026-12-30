#!/usr/bin/env python3
"""The napkin math of docs/survey/object-storage.md, as tables in Markdown.

Every number that goes in is here, with where it is from. "Assumed" means that
no source was found.
"""

import math
import random

random.seed(1)
N = 20_000
MONTH = 30 * 24 * 3600

# Milliseconds: median and 99th percentile of one durable write.
STANDARD = (28, 137)  # SlateDB's raw S3 benchmark (4 KB: 27.7/60.4); p99 from a slower one at 500 KiB
EXPRESS = (6, 12)  # Turso: 6.4 on average for 4 KB; p99 from a 2026 benchmark
QUORUM = (1.5, 5)  # assumed: a round trip between zones and an fsync, twice at once
CASSANDRA = ((2, 10), (6, 25))  # assumed: a history append, then a batch with a condition
POSTGRES = ((3, 15),)  # assumed: one transaction with a synchronous standby

# Dollars.
PUT = {"standard": 0.005 / 1000, "express": 0.00113 / 1000}
EXPRESS_GB_IN = 0.0032
CROSS_ZONE_GB = 0.02  # both directions
SMALL_DISK = 4.0  # a month, 50 GB of gp3 at $0.08

# The workload.
COMMITS = {"signal": 1, "workflow task": 2, "10 activities": 43}
COMMITS_PER_ACTION = 43 / 11  # 10 activities and a start
COMMIT_BYTES = 4096  # assumed: state, events and tasks of one write
# Actions a second, hosts, shards. A host does about 2,400 commits a second
# (150 for each of 16 cores, a rule of thumb from Temporal's forum).
LOADS = {"low": (10, 3, 512), "medium": (1_000, 3, 512), "high": (50_000, 100, 16_384)}


def draw(p):
    sigma = math.log(p[1] / p[0]) / 2.326
    return p[0] * math.exp(random.gauss(0, sigma))


def alone(*steps):
    """Each write has its own requests, one after the other."""
    return lambda: sum(draw(s) for s in steps)


def grouped(put, window):
    """A write waits for the request in flight, if there is one, then for the
    rest of the window, then for its own request. Under steady load one is
    nearly always in flight."""

    def commit():
        cycle = max(window, draw(put))
        return random.random() * cycle + draw(put)

    return commit


def percentiles(commit, times):
    totals = sorted(sum(commit() for _ in range(times)) for _ in range(N if times == 1 else N // 5))
    return totals[len(totals) // 2], totals[len(totals) * 99 // 100]


def ms(x):
    return f"{x / 1000:.1f} s" if x >= 1000 else f"{x:.0f} ms"


def per_million(dollars_a_second, actions):
    return dollars_a_second / actions * 1e6


def money(x):
    return f"${x:.0f}" if x >= 10 else f"${x:.2f}"


def group_cost(kind, logs_of, window_ms, put_ms, copies=1):
    """One request for each log and cycle, or for each write if they are rarer."""

    def cost(load):
        actions, _, _ = LOADS[load]
        logs = logs_of(load)
        commits = actions * COMMITS_PER_ACTION
        cycle = max(window_ms, put_ms) / 1000 + logs / commits
        requests = min(commits, logs / cycle)
        dollars = requests * PUT[kind] * copies
        if kind == "express":
            dollars += commits * COMMIT_BYTES / 1e9 * EXPRESS_GB_IN * copies
        return per_million(dollars, actions)

    return cost


def single_cost(kind, copies=1):
    def cost(load):
        gb = COMMIT_BYTES / 1e9 * EXPRESS_GB_IN if kind == "express" else 0
        return COMMITS_PER_ACTION * (PUT[kind] + gb) * copies * 1e6

    return cost


def quorum_cost(load):
    actions, hosts, _ = LOADS[load]
    traffic = COMMITS_PER_ACTION * COMMIT_BYTES / 1e9 * 2 * CROSS_ZONE_GB * 1e6
    disks = per_million(hosts * SMALL_DISK * 3 / MONTH, actions)
    # A segment a second from each host to S3 Standard.
    behind = per_million(hosts * PUT["standard"], actions)
    return traffic + disks + behind


def database_cost(commits_a_second, dollars_a_month, least):
    """At half of what the machines can do, and never less than `least`."""

    def cost(load):
        actions, _, _ = LOADS[load]
        need = actions * COMMITS_PER_ACTION / (commits_a_second / 2) * dollars_a_month
        return per_million(max(need, least) / MONTH, actions)

    return cost


hosts = lambda load: LOADS[load][1]
shards = lambda load: LOADS[load][2]

ROWS = [
    # name, commit, cost
    ("Cassandra today", alone(*CASSANDRA), database_cost(240, 0.343 * 720, 3 * 0.343 * 720)),
    ("Postgres today, two zones", alone(*POSTGRES), database_cost(2_000, 2 * 0.956 * 720, 2 * 0.239 * 720)),
    ("(a) a PUT each, Standard", alone(STANDARD), single_cost("standard")),
    ("(a) a PUT each, Express, one zone", alone(EXPRESS), single_cost("express")),
    ("(b) a log for each shard, Standard, 100 ms", grouped(STANDARD, 100), group_cost("standard", shards, 100, 45)),
    ("(b) a log for each host, Standard, no window", grouped(STANDARD, 0), group_cost("standard", hosts, 0, 45)),
    ("(b) a log for each host, Standard, 100 ms", grouped(STANDARD, 100), group_cost("standard", hosts, 100, 45)),
    ("(b) a log for each host, Standard, 250 ms", grouped(STANDARD, 250), group_cost("standard", hosts, 250, 45)),
    ("(b) a log for each host, Express, no window", grouped(EXPRESS, 0), group_cost("express", hosts, 0, 6.3)),
    ("(b) a log for each host, Express, 20 ms", grouped(EXPRESS, 20), group_cost("express", hosts, 20, 6.3)),
    ("(c) a quorum log, S3 behind it", grouped(QUORUM, 0), quorum_cost),
]


def hedged(put, after):
    """The same request again, if there is no answer after a while. The first
    to be made counts, and the other is refused."""
    return lambda: min(draw(put), after + draw(put))


def second_of_three(put):
    """A request to each of three zones. Two have to answer."""
    return lambda: sorted(draw(put) for _ in range(3))[1]


TRICKS = [
    # what is done, waits one after another, how one waits on Standard and on Express
    ("Every write waits", 43, alone(STANDARD), alone(EXPRESS)),
    ("+ not for what says that a task has started", 22, alone(STANDARD), alone(EXPRESS)),
    ("+ only what leaves the server waits", 11, alone(STANDARD), alone(EXPRESS)),
    ("+ a second PUT after 45 ms (Express: 9 ms)", 11, hedged(STANDARD, 45), hedged(EXPRESS, 9)),
    ("or two of three Express zones", 11, None, second_of_three(EXPRESS)),
    ("+ activities that may run ahead", 1, hedged(STANDARD, 45), hedged(EXPRESS, 9)),
]


def tricks():
    print()
    print("What each trick does to 10 activities in a row:")
    print()
    print("| | waits | Standard | Express |")
    print("|---|---|---|---|")
    for name, waits, standard, express in TRICKS:
        cells = ["" if c is None else " / ".join(ms(x) for x in percentiles(c, waits)) for c in (standard, express)]
        print(f"| {name} | {waits} | " + " | ".join(cells) + " |")
    late = sum(draw(STANDARD) > 45 for _ in range(N)) / N
    print()
    print(f"Second PUTs on Standard: {late:.0%} of all. Express: {sum(draw(EXPRESS) > 9 for _ in range(N)) / N:.0%}.")


def main():
    print("| | " + " | ".join(COMMITS) + " | low | medium | high |")
    print("|---|" + "---|" * (len(COMMITS) + 3))
    for name, commit, cost in ROWS:
        cells = []
        for times in COMMITS.values():
            p50, p99 = percentiles(commit, times)
            cells.append(f"{ms(p50)} / {ms(p99)}")
        print(f"| {name} | " + " | ".join(cells + [money(cost(load)) for load in LOADS]) + " |")
    print()
    print("The same workflow with fewer writes that somebody waits for (p50):")
    print()
    print("| Writes | " + " | ".join(str(n) for n in (43, 33, 22)) + " |")
    print("|---|---|---|---|")
    for name, commit, _ in ROWS:
        print(f"| {name} | " + " | ".join(ms(percentiles(commit, n)[0]) for n in (43, 33, 22)) + " |")
    tricks()


if __name__ == "__main__":
    main()
