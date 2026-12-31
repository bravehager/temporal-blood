#!/usr/bin/env python3
"""Turns the property.json of property.py into the report that GitHub shows.

usage: benchmarks/testing/property_report.py property.json > property.md
"""

import json
import statistics
import sys

from report import chart, number, quartiles, spread, table

# Name, and how it runs.
ORDERS = {
    "python-skip": ("Python, time-skipping server", "{parts} processes, each with a server and a worker of its own"),
    "rust-skip": ("Rust, time-skipping server", "{parts} threads, each with a server and a worker of its own"),
    "check-release": ("temporal-blood, `--release`", "`temporal.testing.check`"),
    "check": ("temporal-blood", "the same without `--release`, which is the default"),
    "blood-release": ("temporal-blood, `--release`", "a process for each case: `blood test --seeds`"),
    "blood": ("temporal-blood", "the same without `--release`"),
    "python-skip-hypothesis": ("Python, time-skipping server", "as the first row, but Hypothesis draws in its own way, and more orders ship"),
}
ONE_CORE = {
    "python-skip-core": ("Python, time-skipping server", "one process and its server"),
    "rust-skip-core": ("Rust, time-skipping server", "one thread and its server"),
    "check-core-release": ("temporal-blood, `--release`", "`temporal.testing.check`"),
    "go-core": ("Go, no server", "one test"),
}
IN_MEMORY = {"go": ("Go, no server", "{cores} parallel tests")}
FAULTS = {
    "check-faults-release": ("temporal-blood, `--release`", "`temporal.testing.check`"),
    "check-faults": ("temporal-blood", "the same without `--release`"),
    "blood-faults-release": ("temporal-blood, `--release`", "a process for each case: `blood test --seeds`"),
    "blood-faults": ("temporal-blood", "the same without `--release`"),
}
DELIVERIES = {
    "python-local": ("Python, dev server in real time", "{cores} processes, each with a server of its own and 200 deliveries at once"),
    "python-local-one": ("Python, dev server in real time", "one after another"),
    "blood-family-release": ("temporal-blood, `--release`", "`blood test --seeds`, on all cores"),
    "blood-family": ("temporal-blood", "the same without `--release`"),
}
BUGS = {
    "python-skip": "Python, time-skipping server",
    "rust-skip": "Rust, time-skipping server",
    "go": "Go, no server",
    "check-release": "temporal-blood, `check --release`",
    "check": "temporal-blood, `check`",
    "blood-release": "temporal-blood, `--seeds --release`",
    "blood": "temporal-blood, `--seeds`",
}
LATE = {
    "check-faults-release": "temporal-blood, `check --release`",
    "blood-faults-release": "temporal-blood, `--seeds --release`",
}


def median(values):
    return statistics.median(values)


def seconds(samples):
    return [s["seconds"] for s in samples]


def cases_in(samples):
    return median([s["cases"] for s in samples])


def in_all_rounds(sizes):
    """The numbers of cases that weren't measured only once."""
    most = max(map(len, sizes.values()))
    return sorted(int(n) for n, samples in sizes.items() if len(samples) == most)


def per_minute(sizes):
    """Cases a minute once the tests run, from what more cases add. With one
    size only, starting counts too."""
    counts = in_all_rounds(sizes)
    if len(counts) == 1:
        only = sizes[str(counts[0])]
        return 60 * cases_in(only) / median(seconds(only))
    # The largest two: the difference is the clearest there.
    few, many = (sizes[str(n)] for n in counts[-2:])
    return 60 * (cases_in(many) - cases_in(few)) / (median(seconds(many)) - median(seconds(few)))


def rate_range(sizes):
    """Cases a minute in each round, the lowest and the highest."""
    few, many = (sizes[str(n)] for n in in_all_rounds(sizes)[-2:])
    each = [60 * (m["cases"] - f["cases"]) / (m["seconds"] - f["seconds"]) for f, m in zip(few, many)]
    return min(each), max(each)


def seconds_for(sizes, cases):
    """What `cases` cases take, and whether that was calculated."""
    if str(cases) in sizes:
        return median(seconds(sizes[str(cases)])), False
    most = max(map(int, sizes))
    return median(seconds(sizes[str(most)])) + 60 * (cases - most) / per_minute(sizes), True


def time_of(seconds):
    return f"{number(seconds)} s" if seconds < 120 else f"{seconds / 60:.1f} min"


def rounded(x):
    """Two digits, as more would say too much."""
    return f"{float(f'{x:.2g}'):,.0f}"


def one_or_spread(values):
    return spread(values) if len(values) > 1 else f"**{number(values[0])} s** (once)"


def rates(raw, rows, sizes=(100, 1000, 10_000)):
    lines = []
    for key, (name, how) in rows.items():
        measured = raw["rates"][key]
        line = [name, how.format(parts=raw["servers"], cores=raw["machine"]["cores"]), f"**{rounded(per_minute(measured))}**" + ("*" if len(in_all_rounds(measured)) == 1 else "" if len(next(iter(measured.values()))) == 1 else " ({} to {})".format(*map(rounded, rate_range(measured))))]
        for cases in sizes:
            if cases < min(map(int, measured)):
                line.append("-")
                continue
            took, is_calculated = seconds_for(measured, cases)
            line.append(f"({time_of(took)})" if is_calculated else one_or_spread(seconds(measured[str(cases)])))
        lines.append(line)
    return table(["Setup", "How", "Cases per minute", *(f"{n:,} cases" for n in sizes)], lines)


def smaller(searches, limit):
    """What looking for a smaller case took."""
    searches = [s for s in searches if s["found"]]
    over = sorted(s["smaller_seconds"] for s in searches if s["over"])
    says = "" if not over else spread(over) if len(over) > 3 else f"{', '.join(number(x) for x in over)} s"
    rest = len(searches) - len(over)
    return says + (", " if over and rest else "") + (f"{rest} of {len(searches)} not over after {limit} s" if rest else "")


def found(raw, rows):
    lines = []
    for key, name in rows.items():
        starts = raw["found"][key]
        low, middle, high = quartiles([s["cases"] for s in starts])
        line = [name, spread([s["seconds"] for s in starts]), f"**{middle:.0f}** ({low:.0f} to {high:.0f}), at most {max(s['cases'] for s in starts)}"]
        missed = sum(not s["found"] for s in starts)
        if missed:
            line[-1] += f". {missed} of {len(starts)} found nothing in {raw['patience']} s, and count with the cases they ran"
        searches = raw["found"].get(f"{key}-one") or [s for s in starts if "over" in s]
        line.append(smaller(searches, raw["smaller_limit"]) if searches else "doesn't")
        lines.append(line)
    return table(["Setup", "Until a case fails", "Cases until then", "Then looking for a smaller case"], lines)


def short(raw):
    ours, python, rust, go = (per_minute(raw["rates"][k]) for k in ("check-release", "python-skip", "rust-skip", "go"))
    skip, calculated = seconds_for(raw["rates"]["python-skip"], 10_000)
    bug = {k: (median([s["seconds"] for s in raw["found"][k]]), median([s["cases"] for s in raw["found"][k]])) for k in raw["found"]}
    (ours_low, ours_high), (go_low, go_high) = (rate_range(raw["rates"][k]) for k in ("check-release", "go"))
    beside = "That is more than temporal-blood in every round." if go_low > ours_high else "That is fewer than temporal-blood in every round." if go_high < ours_low else "The rounds of the two overlap, so neither is clearly quicker."
    dev, family = (per_minute(raw["rates"][k]) for k in ("python-local", "blood-family-release"))
    return f"""## In short

- **Python with Temporal's time-skipping server** tries about {rounded(python)} random orders a minute on this machine, in {raw["servers"]} processes. 1,000 take {time_of(seconds_for(raw["rates"]["python-skip"], 1000)[0])}, and 10,000 would take about {time_of(skip)}{" (calculated)" if calculated else ""}. So it is slow, but it can be done.
- **Rust with the same server** tries about {rounded(rust)}. 1,000 take {time_of(seconds_for(raw["rates"]["rust-skip"], 1000)[0])}, and 10,000 would take about {time_of(seconds_for(raw["rates"]["rust-skip"], 10_000)[0])} (calculated).
- **temporal-blood** tries about {rounded(ours)} a minute with `--release`: {rounded(ours / python)} times as many as Python and {rounded(ours / rust)} times as many as Rust. Its server is in the test's own process. 10,000 take {time_of(seconds_for(raw["rates"]["check-release"], 10_000)[0])}.
- **Go's test environment** tries about {rounded(go)} a minute. {beside} It has no server and no history, so it checks less.
- **A planted bug** shows after {number(bug["python-skip"][0])} s and {bug["python-skip"][1]:.0f} cases with Python, {number(bug["rust-skip"][0])} s and {bug["rust-skip"][1]:.0f} cases with Rust, {number(bug["check-release"][0])} s and {bug["check-release"][1]:.0f} cases with temporal-blood, and {number(bug["go"][0])} s and {bug["go"][1]:.0f} cases with Go. These are medians of {len(raw["found"]["go"])} starts.
- **Where a full server is needed**, Python with the dev server tries about {rounded(dev)} deliveries a minute, {200 * raw["machine"]["cores"]} at once, and temporal-blood {rounded(family)}."""


def capabilities(raw):
    lines = []
    for what, *servers in raw["capabilities"]:
        lines.append([what, *(verdict + (f": {words}" if words else "") for verdict, words in servers)])
    return table(["What was tried", "Time-skipping server", "Dev server"], lines)


def as_csv(raw):
    lines = ["part,setup,cases,sample,seconds,cases_that_ran"]
    for key, sizes in raw["rates"].items():
        lines += [f"rate,{key},{n},{i},{s['seconds']:.3f},{s['cases']}" for n, samples in sizes.items() for i, s in enumerate(samples)]
    for key, starts in raw["found"].items():
        lines += [f"{'first_failure' if s['found'] else 'nothing_found'},{key},,{i},{s['seconds']:.3f},{s['cases']}" for i, s in enumerate(starts)]
        lines += [f"smaller_case_{'done' if s['over'] else 'stopped'},{key},,{i},{s['smaller_seconds']:.3f},{s['smaller_cases']}" for i, s in enumerate(starts) if "over" in s]
    return "\n".join(lines) + "\n"


def this_run(raw):
    machine = raw["machine"]
    memory = f"{machine['memory_bytes'] / 2**30:.0f} GB" if machine["memory_bytes"] else "unknown"
    versions = ", ".join(f"{name} {version}" for name, version in raw["versions"].items())
    return f"""## This run

- {raw["date"]}, commit {raw["commit"]}
- {machine["cpu"]}, {machine["cores"]} cores, {memory} memory, {machine["system"]}{f", runner image {machine['image']}" if machine["image"] else ""}
- {versions}
- {raw["total_seconds"] / 60:.0f} minutes, seed {raw["seed"]}
- All cases passed in every counted run. At least 95% of those asked for ran: they don't always divide evenly among the processes, and Hypothesis leaves out duplicates. Cases per minute go by those that ran.
"""


def render_main(raw):
    """The rows without faults, measured by themselves."""
    rounds = len(raw["rates"]["go"]["100"])
    ours, python, rust = (per_minute(raw["rates"][k]) for k in ("check-release", "python-skip", "rust-skip"))
    main = {key: ORDERS[key] for key in ("python-skip", "rust-skip", "check-release", "check")}
    bars = [("Python", "python-skip"), ("Rust", "rust-skip"), ("temporal-blood --release", "check-release")]
    return f"""# How many random cases of a workflow can you test?

A property test runs a workflow with random input and random trouble, and checks what must hold each time. The workflow reserves, charges, waits an hour and ships an order, or undoes what it has done. Activities fail up to three times, and half of the customers cancel. The [README](https://github.com/bravehager/temporal-blood/blob/main/benchmarks/testing/README.md#property-tests) says how the setups differ, and whom that favors.

Once running, on this machine with {raw["machine"]["cores"]} cores, temporal-blood with `--release` tries {rounded(ours / python)} times as many cases as Python and {rounded(ours / rust)} times as many as Rust, which both use Temporal's time-skipping server. That server is a program of its own, which the tests call over gRPC. Ours is in the test's own process. This compares whole test setups, not servers.

{rates(raw, main)}

Cases per minute are counted once the tests run, without starting and compiling, with the lowest and highest of {rounds} rounds in brackets. The times are of the whole command, compiled before: medians, with the middle half of the rounds in brackets. For Python and Rust, 10,000 cases ran only once. Their rate comes from 100 and 1,000 cases.

{chart("Seconds for 1,000 cases, with a server", [(label, median(seconds(raw["rates"][key]["1000"]))) for label, key in bars])}

## Go, without a server

Go's test environment calls the workflow's code and moves a clock. There is no server, no history and no replay, so it is apart:

{rates(raw, IN_MEMORY)}

{this_run(raw)}"""


def render(raw):
    machine = raw["machine"]
    rounds, starts = len(raw["rates"]["go"]["100"]), len(raw["found"]["go"])
    bars = [("Python", "python-skip"), ("Rust", "rust-skip"), ("temporal-blood --release", "check-release")]
    return f"""# How many random cases of a workflow can you test?

A property test runs a workflow with random input and random trouble, and checks what must hold each time. This compares how many cases each setup tries, and how soon it finds a bug. The [README](https://github.com/bravehager/temporal-blood/blob/main/benchmarks/testing/README.md#property-tests) says how, and what the workflows do.

Times are of the whole command, compiled before. They are medians of {rounds} rounds for Python and Rust in their main form, `check --release` without faults and Go on all cores, and of {len(raw["rates"]["check"]["100"])} for the rest, with the middle half in brackets. A time that is only in brackets is calculated from the smaller runs. Cases per minute are counted once the tests run, with the lowest and highest of the rounds in brackets, or with starting where there is a *.

{short(raw)}

## An order with an hour's wait

Reserves, charges, waits an hour and ships, or undoes what it has done. Activities fail up to three times, before or after their work, or for good. Half of the customers cancel at a random minute. All setups use all {machine['cores']} cores. They run the same workflow and the same activities, written out in each language and not mocked, on a store in memory. The ranges of the random input, the cancellations and the checks are the same too. None of them has other faults here.

{rates(raw, ORDERS)}

{chart("Seconds for 1,000 cases, with a server", [(label, median(seconds(raw["rates"][key]["1000"]))) for label, key in bars])}

### Go, without a server

Go's test environment calls the workflow's code and moves a clock. There is no server, no history and no replay, so it is apart:

{rates(raw, IN_MEMORY)}

### On one core

With the server on that core too, where there is one:

{rates(raw, ONE_CORE)}

### With faults

Only temporal-blood injects them. Each case does more, so don't compare this with the tables above:

{rates(raw, FAULTS)}

## Finding a planted bug

The workflow forgets to call back a parcel that has left, if it only knows that shipping failed. It shows when the reply of an attempt to ship is lost and the customer cancels before the next attempt. {starts} starts for each setup, with other random cases each time. For `check`, which reports only once it has a small case, the first time is what the cases before the failing one take. The others look for a smaller case in one process, in the first starts only:

{found(raw, BUGS)}

A second bug is in an activity: a refund doesn't stop a charge that comes after it. It needs an attempt that hangs and does its work later. 1,000 cases without such faults pass, with temporal-blood and with Go. The Python, Rust and Go tests can't reach it, as nothing in Temporal's SDKs lets an attempt hang and go on. One would have to write such an activity for the test. With temporal-blood's faults:

{found(raw, LATE)}

## A delivery that needs a full server

A delivery whose child workflow keeps a locker, and frees it once the delivery is over. That is the child's `parent_close_policy`, which the time-skipping server ignores. So Python needs the dev server, which waits in real time. The waits are short: up to half a second, and up to two retries that it rounds up to about a second.

{rates(raw, DELIVERIES, sizes=tuple(sorted(map(int, raw["rates"]["python-local"]))))}

## What the time-skipping server can do

Each was tried in this run, with [capabilities.py](https://github.com/bravehager/temporal-blood/blob/main/benchmarks/testing/python/capabilities.py):

{capabilities(raw)}

{this_run(raw)}"""


if __name__ == "__main__":
    with open(sys.argv[1]) as file:
        print(render(json.load(file)), end="")
