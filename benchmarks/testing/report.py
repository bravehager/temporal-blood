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
    "python-local/shared-parallel": ("python-local", "75 tests, one server for each pytest-xdist process"),
    "go/plain": ("go", "one after another"),
    "go/parallel": ("go", "with `t.Parallel()`"),
    "blood/plain": ("blood", "as `blood test` runs them"),
}


LANGUAGES = {"python-skip": "Python, time-skipping server", "go": "Go, in memory", "blood": "temporal-blood, in memory"}
APP = {
    "all": "All 35 tests",
    "all-parallel": "The same, with pytest-xdist or `t.Parallel()`",
    "all-own": "The same, with a server for each test",
    "one": "One test, nothing changed",
    "another-same": "Another test of the same workflow, not run alone before",
    "another-other": "A test of another workflow, not run alone before",
    "workflow-changed": "One test, after a change to its workflow, a plain function",
    "workflow-changed-unchecked": "The same, where `blood check` never ran",
    "handlers-changed": "One test, after a change to its workflow, which takes updates",
    "handlers-changed-unchecked": "The same, where `blood check` never ran",
    "activity-changed": "One test, after a change to its activity",
    "activity-changed-unchecked": "The same, where `blood check` never ran",
    "restored-workflow": "All tests, first run in CI, with the compiler cache of the commit before, whose job ran only the tests. A workflow changed that is a plain function",
    "restored-activity": "The same, but an activity changed",
    "restored-activity-checked": "The same, where the job before also ran `blood check`",
    "first": "All tests, first run in CI, without a cache",
}
INSIDE = {
    "one": ("The smallest test", "test/{}/one"),
    "hundred": ("100 small tests", "hundred/{}"),
    "app": ("The app's 35 tests", "app/{}/all"),
    "long": ("The long workflow", "long/{}"),
}
# Tests that Python and Go can write and temporal-blood can't yet.
MISSING = [
    "a subscription that is canceled after its third payment",
    "a subscription whose plan changes after the second payment",
    "the status of a subscription during its trial",
    "the status of a subscription after its first payment",
    "an expense that is approved after the reminder",
]


def quartiles(values):
    """Lower quartile, median and upper quartile."""
    low, middle, high = statistics.quantiles(values, n=4, method="inclusive")
    return low, middle, high


def number(x):
    """Three digits at most, two after the point."""
    return f"{x:.0f}" if x >= 100 else f"{x:.1f}" if x >= 10 else f"{x:.2f}"


def spread(seconds):
    low, middle, high = quartiles(seconds)
    return f"**{number(middle)} s** ({number(low)} to {number(high)})"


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

    def inside(self, key):
        """What the tests themselves took: a Go test program is measured whole."""
        return [s.get("inside_seconds", s["seconds"]) for s in self.samples[key].values()]

    def median(self, key):
        return statistics.median(self.seconds(key))

    def time(self, key):
        return spread(self.seconds(key))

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
    def compared(what, key, words=""):
        keys = {language: key.format(language) for language in LANGUAGES}
        times = ", ".join(f"{number(r.median(k))} s with {name}" for k, name in zip(keys.values(), ("Python", "Go", "temporal-blood")))
        return f"- **{what}:** {times}. {versus(r, 'Python', keys['python-skip'], keys['blood'])} {versus(r, 'Go', keys['go'], keys['blood'])}{words}"

    inside = {language: number(statistics.median(r.inside(f"inside/{language}/app"))) for language in LANGUAGES}
    lines = [
        compared("The smallest test", "test/{}/one"),
        compared("All 35 tests of a small app", "app/{}/all"),
        f"- **The same without starting, compiling and linking:** {inside['python-skip']} s with Python, {inside['go']} s with Go, {inside['blood']} s with temporal-blood. They [don't do the same work](#inside-the-test-program).",
        compared("One test of the app after a change to its workflow, a plain function", "app/{}/workflow-changed"),
        compared("One test of the app after a change to its activity", "app/{}/activity-changed", f" Where `blood check` never ran, temporal-blood takes {number(r.median('app/blood/activity-changed-unchecked'))} s."),
        compared("A workflow with 500 activities in a row", "long/{}"),
    ]
    return "## In short\n\nPython is with the time-skipping server.\n\n" + "\n".join(lines) + "\n\n0.50× is half as long, 2.00× twice as long."


def app(r):
    rows = []
    for what, words in APP.items():
        row, ours = [words], f"app/blood/{what}"
        for language in LANGUAGES:
            key = f"app/{language}/{what}"
            if key not in r.samples:
                row.append("as above" if what == "all-parallel" or what.endswith("checked") and language != "python-skip" or what.endswith("-unchecked") else "no compiler, so as below" if what.startswith("restored") else "-")
            else:
                base = ours if ours in r.samples else "app/blood/all"
                compared = "" if language == "blood" or what == "all-own" and language == "go" else f"<br>{r.ratio(key, base)}"
                row.append(r.time(key) + compared)
        rows.append(row)
    compiling = [
        [LANGUAGES[s], *(added(r, f"app/{s}/{what}", f"app/{s}/{base}") for what, base in (("workflow-changed", "one"), ("handlers-changed", "one"), ("activity-changed", "one"), ("restored-workflow", "all"), ("restored-activity", "all"), ("first", "all")))]
        for s in ("go", "blood")
    ]
    bars = [(f"{name}: {words}", r.median(f"app/{s}/{what}")) for what, words in (("all", "all tests"), ("activity-changed", "one, activity changed")) for s, name in (("python-skip", "Python"), ("go", "Go"), ("blood", "temporal-blood"))]
    return f"""## A small app

Five workflows, eleven activities on a store in memory, inputs of a few kilobytes and 35 tests: orders that undo their steps, subscriptions, a month that closes region by region, imports in parallel and expenses that wait for approval. Each language has the same tests, which check the same facts. The [README](https://github.com/bravehager/temporal-blood/blob/main/benchmarks/testing/README.md#the-app) lists them.

The second line of a cell compares it with temporal-blood in the same situation: 2.00× is twice as long, 0.50× half as long.

{table(["Situation", *LANGUAGES.values()], rows)}

An activity and a workflow that takes updates are in a `layer` in Blood. After a change in one, Blood checks more again than after a change to a plain function, and most of all in a project where `blood check` has never run. Our documentation asks for one after edits, so the rows without a remark have had one before the first edit, and none since.

In the two rows about tests that weren't run alone before, all tests have run together, then another one alone, and nothing has changed. Blood compiles for each new selection of tests.

In ten of the tests a client cancels, signals or updates the workflow. With temporal-blood that comes as soon as the workflow waits. With Python and Go a signal or a cancellation comes half an hour to a day later, so they also move the clock that far first. The updates come at once, or in Go within two minutes. What the tests check is the same.

{chart("The app", bars)}

What compiling adds is the difference to the same command with nothing changed, in the same round. For the first three columns that is one test, for the last three all of them:

{table(["Setup", "A workflow changed", "One that takes updates", "An activity changed", "First run with a cache, a workflow changed", "The same, an activity changed", "First run without a cache"], compiling)}

Python and Go also have tests that temporal-blood can't write yet, because the client in its tests can neither wait nor query. They aren't measured: {"; ".join(MISSING)}."""


def long(r):
    row = [f"{r.time(f'long/{s}')}" + ("" if s == "blood" else f"<br>{r.ratio(f'long/{s}', 'long/blood')}") for s in LANGUAGES]
    return f"""## A long workflow

One test of a workflow that runs 500 activities in a row. The time of the whole command:

{table(list(LANGUAGES.values()), [row])}"""


def inside(r):
    rows = []
    for what, (words, whole) in INSIDE.items():
        row = [words]
        for language in LANGUAGES:
            key = whole.format(language) + ({"python-skip": "/shared", "go": "/plain", "blood": "/plain"}[language] if what == "hundred" else "")
            row.append(f"{spread(r.inside(f'inside/{language}/{what}'))}<br>of {number(r.median(key))} s")
        rows.append(row)
    return f"""## Inside the test program

How much of the command is testing. The rest is starting the test runner, checking what has changed, compiling and linking.

{table(["Tests", *LANGUAGES.values()], rows)}

These numbers don't start at the same point, and the three don't do the same work:

- **Python:** what pytest reports for the tests and their fixtures, so also starting the server. The workflow runs on a server in another program, which keeps its history. The worker talks to it over gRPC.
- **Go:** the whole run of the compiled test program. There is no server and no history: the environment calls the workflow's code and moves a clock.
- **temporal-blood:** what `blood test --self-profile` gives as `test_run`. The workflow runs on a server in the same program, which keeps its history. `blood test` compiles without optimizing unless it is told to."""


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
    return f"""## The smallest tests

One test of a tiny workflow whose activities are mocked. The time of the whole test command, from the shell, with everything it starts. The code is compiled. The second line of a cell compares it with temporal-blood: 2.00× is twice as long, 0.50× half as long.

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
    return f"""### 100 of them in one command

25 separate tests of each workflow. The dev server runs 75, without the sleep.

{table(["Setup", "How", "Time", "Compared with temporal-blood"], rows)}

{chart("100 tests, with servers that skip time", bars)}

The dev server waits for each retry in real time: three seconds in each of 25 tests."""


def added(r, key, base):
    a, b = r.samples[key], r.samples[base]
    return spread([a[n]["seconds"] - b[n]["seconds"] for n in a])


def faults(r):
    seeds, samples = r.raw["seeds"], r.samples
    each, fitting = [], []
    for n in samples["faults/random/1"]:
        plain = samples["test/python-skip/one"][n]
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


def as_csv(raw):
    """The quartiles of every command, for a chart or a spreadsheet."""
    r = Results(raw)
    lines = ["command,rounds,lower_quartile_seconds,median_seconds,upper_quartile_seconds,median_inside_seconds"]
    for key, samples in r.samples.items():
        inside = f"{statistics.median(r.inside(key)):.4f}" if key.startswith("inside/") else ""
        lines.append(",".join([key, str(len(samples)), *(f"{x:.4f}" for x in quartiles(r.seconds(key))), inside]))
    return "\n".join(lines) + "\n"


def round_to(x):
    """Two digits, as more would say too much."""
    return f"{float(f'{x:.2g}'):.0f}"


def render(raw):
    r = Results(raw)
    machine, few = raw["machine"], len(r.samples["app/go/first"])
    memory = f"{machine['memory_bytes'] / 2**30:.0f} GB" if machine["memory_bytes"] else "unknown"
    versions = ", ".join(f"{name} {version}" for name, version in raw["versions"].items())
    details = "\n".join(f"{key:42} {len(r.samples[key]):3}  {command}" for key, command in raw["commands"].items())
    return f"""# How long does testing a workflow take?

This compares whole test setups: the language, its test runner, the SDK and the server. It says how long testing these workflows this way took on this machine, and nothing about how fast a server or an SDK is in production.

Each time is the median of {raw["rounds"]} rounds, with the middle half of them in brackets. In a round, every setup had its turn, in random order. What takes long ran in {few} of the rounds. Ratios are computed within each round, then their median is taken. A ratio is left out if it varied too much, or if the rounds disagree on which setup was faster.

{short(r)}

{app(r)}

{long(r)}

{inside(r)}

{one_test(r)}

{hundred(r)}

{faults(r)}

## This run

- {raw["date"]}, commit {raw["commit"]}
- {machine["cpu"]}, {machine["cores"]} cores, {memory} memory, {machine["system"]}{f", runner image {machine['image']}" if machine["image"] else ""}
- {versions}
- {raw["total_seconds"] / 60:.0f} minutes, order seed {raw["order_seed"]}
- Every counted run passed all its tests, and none came from a cache. In each setup, a workflow that was broken on purpose failed its tests.

<details><summary>The commands, and how many times each was measured</summary>

```text
{details}
```

</details>
"""


if __name__ == "__main__":
    with open(sys.argv[1]) as file:
        print(render(json.load(file)), end="")
