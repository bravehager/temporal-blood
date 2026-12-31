#!/usr/bin/env python3
"""Turns the results.json of run.py into the report that GitHub shows.

usage: benchmarks/testing/report.py results.json > report.md
"""

import json
import statistics
import sys

SETUPS = {
    "python-skip": "Python, time-skipping server",
    "python-skip-v2": "Python, time skipping v2 (experimental)",
    "python-local": "Python, dev server (real time)",
    "go": "Go, in memory",
    "blood": "temporal-blood, in memory",
}
WORKFLOWS = {
    "one": "One activity",
    "ten": "Ten activities in a row",
    "retry": "An activity that fails twice",
    "sleep": "A sleep of a day",
}
HUNDRED = {
    "python-skip/shared": ("python-skip", "one server for all tests"),
    "python-skip/shared-parallel": ("python-skip", "one server for each pytest-xdist process"),
    "python-skip/own": ("python-skip", "a server for each test"),
    "python-skip/own-parallel": ("python-skip", "a server for each test, with pytest-xdist"),
    "python-skip-v2/shared-parallel": ("python-skip-v2", "one server for each pytest-xdist process"),
    "python-local/shared-parallel": ("python-local", "75 tests, one server for each pytest-xdist process"),
    "python-local/own-parallel": ("python-local", "75 tests, a server for each test, with pytest-xdist"),
    "go/plain": ("go", "one after another"),
    "go/parallel": ("go", "with `t.Parallel()`"),
    "blood/plain": ("blood", "as `blood test` runs them"),
}


def quartiles(values):
    """Lower quartile, median and upper quartile."""
    low, middle, high = statistics.quantiles(values, n=4, method="inclusive")
    return low, middle, high


def number(x):
    """Three digits at most, two after the point."""
    return f"{x:.0f}" if x >= 100 else f"{x:.1f}" if x >= 10 else f"{x:.2f}"


def ratio_of(ratios):
    """What the ratios of the rounds say, or that they say nothing."""
    low, middle, high = quartiles(ratios)
    against = min(sum(r < 1 for r in ratios), sum(r > 1 for r in ratios))
    if high / low > 1.5:
        return "varies too much to say"
    if against > len(ratios) // 10:
        return "no clear difference"
    return f"{number(middle)}× ({number(low)} to {number(high)})"


class Results:
    def __init__(self, raw):
        self.raw, self.samples = raw, raw["samples"]

    def seconds(self, key):
        return [s["seconds"] for s in self.samples[key].values()]

    def median(self, key):
        return statistics.median(self.seconds(key))

    def time(self, key):
        low, middle, high = quartiles(self.seconds(key))
        return f"**{number(middle)} s** ({number(low)} to {number(high)})"

    def ratio(self, key, base):
        """`key` compared with `base`, within each round that has both."""
        a, b = self.samples[key], self.samples[base]
        return ratio_of([a[r]["seconds"] / b[r]["seconds"] for r in a if r in b])


def table(head, rows):
    lines = [head, ["---"] * len(head), *rows]
    return "\n".join("| " + " | ".join(line) + " |" for line in lines)


def chart(title, bars):
    """A bar for each (label, seconds)."""
    labels = ", ".join(f'"{label}"' for label, _ in bars)
    values = ", ".join(f"{seconds:.2f}" for _, seconds in bars)
    return f"""```mermaid
---
config:
  xyChart:
    height: {80 + 45 * len(bars)}
    width: 800
    showDataLabel: true
---
xychart-beta horizontal
  title "{title}"
  x-axis [{labels}]
  y-axis "Seconds, median" 0 --> {max(s for _, s in bars) * 1.1:.1f}
  bar [{values}]
```"""


def versus(r, name, key, base):
    """How `name` compares with temporal-blood, as a sentence."""
    ratio = r.ratio(key, base)
    if "×" not in ratio:
        return f"{name} and temporal-blood: {ratio}."
    return f"{name} takes {ratio.split(' ')[0]} as long as temporal-blood."


def short(r):
    def times(python, go, blood):
        return f"{number(r.median(python))} s with Python and the time-skipping server, {number(r.median(go))} s with Go, {number(r.median(blood))} s with temporal-blood"

    one = [f"test/{s}/one" for s in ("python-skip", "go", "blood")]
    many = ["hundred/python-skip/shared-parallel", "hundred/go/parallel", "hundred/blood/plain"]
    change = [f"change/{s}" for s in ("python-skip", "go", "blood")]
    lines = [
        f"- **One test of one activity:** {times(*one)}. {versus(r, 'Python', one[0], one[2])} {versus(r, 'Go', one[1], one[2])}",
        f"- **100 tests, with pytest-xdist and `t.Parallel()`:** {times(*many)}. {versus(r, 'Python', many[0], many[2])} {versus(r, 'Go', many[1], many[2])}",
        f"- **One test after changing a line:** {times(*change)}. {versus(r, 'Python', change[0], change[2])} {versus(r, 'Go', change[1], change[2])}",
        f"- **One test that wasn't selected before:** temporal-blood takes {number(r.median('another/blood'))} s, as it compiles for each new selection. The others don't.",
    ]
    return "## In short\n\n" + "\n".join(lines) + "\n\n0.50× is half as long, 2.00× twice as long."


def one_test(r):
    rows = []
    for setup, name in SETUPS.items():
        row = [name]
        for workflow in WORKFLOWS:
            key = f"test/{setup}/{workflow}"
            if key not in r.samples:
                row.append("can't: it would take a day")
            elif setup == "blood":
                row.append(r.time(key))
            else:
                row.append(f"{r.time(key)}<br>{r.ratio(key, f'test/blood/{workflow}')}")
        rows.append(row)
    bars = [(SETUPS[s], r.median(f"test/{s}/one")) for s in SETUPS]
    return f"""## One test

The time of the whole test command, from the shell, with everything it starts. The code is compiled. The second line of a cell compares it with temporal-blood: 2.00× is twice as long, 0.50× half as long.

{table(["Setup", *WORKFLOWS.values()], rows)}

{chart("One test of a workflow with one activity", bars)}"""


def hundred(r):
    rows = []
    for key, (setup, how) in HUNDRED.items():
        key = f"hundred/{key}"
        ratio = "" if setup == "blood" else "not compared: it skips the sleep" if setup == "python-local" else r.ratio(key, "hundred/blood/plain")
        rows.append([SETUPS[setup], how, r.time(key), ratio])
    chosen = [
        ("Python, one server", "python-skip/shared"),
        ("Python, one server, xdist", "python-skip/shared-parallel"),
        ("Python, server per test", "python-skip/own"),
        ("Python, server per test, xdist", "python-skip/own-parallel"),
        ("Go", "go/plain"),
        ("Go, t.Parallel", "go/parallel"),
        ("temporal-blood", "blood/plain"),
    ]
    bars = [(label, r.median(f"hundred/{key}")) for label, key in chosen]
    return f"""## 100 tests in one command

25 separate tests of each workflow. The dev server runs 75, without the sleep.

{table(["Setup", "How", "Time", "Compared with temporal-blood"], rows)}

{chart("100 tests, with servers that skip time", bars)}

The dev server waits for each retry in real time: three seconds in each of 25 tests."""


def changes(r):
    rows = [
        [SETUPS["python-skip"], r.time("test/python-skip/one"), r.time("test/python-skip/ten"), r.time("change/python-skip"), r.time("first/python-skip")],
        [SETUPS["go"], r.time("test/go/one"), r.time("test/go/ten"), r.time("change/go"), r.time("first/go")],
        [SETUPS["blood"], r.time("test/blood/one"), r.time("another/blood"), r.time("change/blood"), r.time("first/blood")],
    ]
    compiling = [
        [SETUPS[s], *(added(r, f"{what}/{s}", f"test/{s}/one") for what in ("change", "first"))] for s in ("go", "blood")
    ]
    return f"""## Compiling

The same command for one test, in four situations. The first run has an empty compiler cache, and everything is downloaded. Another test means one that wasn't selected before, with nothing changed: temporal-blood compiles that selection first, and the others have nothing to do.

{table(["Setup", "Nothing changed", "Another test", "One line changed", "First run"], rows)}

What compiling adds is the difference to the first column in the same round:

{table(["Setup", "One line changed", "First run"], compiling)}"""


def added(r, key, base):
    a, b = r.samples[key], r.samples[base]
    low, middle, high = quartiles([a[n]["seconds"] - b[n]["seconds"] for n in a])
    return f"**{number(middle)} s** ({number(low)} to {number(high)})"


def faults(r):
    seeds, samples = r.raw["seeds"], r.samples
    each, fitting = [], []
    for n, plain in samples["test/python-skip/one"].items():
        first, all_seeds = (samples[f"faults/random/{k}"][n]["seconds"] for k in (1, seeds))
        each.append((all_seeds - first) / (seeds - 1))
        fitting.append(1 + (plain["seconds"] - first) / each[-1])
    plain, first = r.median("test/python-skip/one"), r.median("faults/random/1")
    says = f"`simulate` runs the workflow with one activity once for each seed. The command with one seed takes {r.time('faults/random/1')}, and each further run adds about {number(statistics.median(each) * 1000)} ms. In some of the runs, no fault comes up."
    says += f"\n\nPython and the time-skipping server take {number(plain)} s for one plain test of that workflow. "
    low, middle, high = quartiles(fitting)
    if middle < 1:
        says += "That is less than the command with one seed takes, so no run with faults fits in that time."
    elif low < 1 or high / low > 2:
        says += f"How many runs with faults fit in that time varied too much between the rounds to say, because one seed takes nearly as long ({number(first)} s)."
    else:
        says += f"In that time, about **{round_to(middle)}** runs with faults fit ({round_to(low)} to {round_to(high)})."
    runs = r.raw["each_fault_runs"]
    rows = [
        [f"`simulate`, one activity, {seeds} seeds", str(seeds), r.time(f"faults/random/{seeds}")],
        ["`each_fault`, one activity", str(runs["faults/each/one"]), r.time("faults/each/one")],
        ["`each_fault`, ten activities", str(runs["faults/each/ten"]), r.time("faults/each/ten")],
    ]
    return f"""## Runs with faults

This is another kind of test, so don't compare it with the tables above. Temporal's SDKs don't inject faults for you. temporal-blood can run a workflow again and again while workers crash, calls fail and timers are late.

{says}

{table(["Test", "Runs of the workflow", "Time of the command"], rows)}"""


def round_to(x):
    """Two digits, as more would say too much."""
    return f"{float(f'{x:.2g}'):.0f}"


def render(raw):
    r = Results(raw)
    machine, few = raw["machine"], len(r.samples["first/go"])
    memory = f"{machine['memory_bytes'] / 2**30:.0f} GB" if machine["memory_bytes"] else "unknown"
    versions = ", ".join(f"{name} {version}" for name, version in raw["versions"].items())
    details = "\n".join(f"{key:42} {len(r.samples[key]):3}  {command}" for key, command in raw["commands"].items())
    return f"""# How long does testing a workflow take?

This compares whole test setups: the language, its test runner, the SDK and the server. It says how long testing these four workflows this way took on this machine, and nothing about how fast a server or an SDK is in production.

Each time is the median of {raw["rounds"]} rounds, with the middle half of them in brackets. In a round, every setup had its turn, in random order. What takes long ran in {few} of the rounds. Ratios are computed within each round, then their median is taken. A ratio is left out if it varied too much, or if the rounds disagree on which setup was faster.

{short(r)}

{one_test(r)}

{hundred(r)}

{changes(r)}

{faults(r)}

## This run

- {raw["date"]}, commit {raw["commit"]}
- {machine["cpu"]}, {machine["cores"]} cores, {memory} memory, {machine["system"]}{f", runner image {machine['image']}" if machine["image"] else ""}
- {versions}
- {raw["total_seconds"] / 60:.0f} minutes, order seed {raw["order_seed"]}
- Every counted run passed all its tests, and none came from a cache. In each setup, a workflow that was broken on purpose failed its test.

<details><summary>The commands, and how many times each was measured</summary>

```text
{details}
```

</details>
"""


if __name__ == "__main__":
    with open(sys.argv[1]) as file:
        print(render(json.load(file)), end="")
