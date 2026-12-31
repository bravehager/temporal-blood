# How long does testing a workflow take?

This benchmark runs tests of the same four workflows in several setups and measures the whole test command, as you would wait for it. GitHub runs it every Saturday and on demand ([benchmark.yml](../../.github/workflows/benchmark.yml)). The result is in the summary of [each run](https://github.com/bravehager/temporal-blood/actions/workflows/benchmark.yml), with the raw numbers as an artifact.

## Run it

```sh
benchmarks/testing/run.py
```

It takes about as long as on GitHub, 20 to 25 minutes. You need Python and Go in the versions of [versions.json](versions.json), or the report names yours, and the Blood version of `workspace.blood`. It measures the last commit, not changes that you haven't committed. Leave the computer alone meanwhile. The report goes to `build/benchmark/report.md`. `--rounds 3` is quicker and less certain.

## What is compared

| Setup | What runs the workflow |
|---|---|
| Python, time-skipping server | pytest and `WorkflowEnvironment.start_time_skipping()`: Temporal's test server, which skips waits |
| Python, time skipping v2 | pytest and `start_time_skipping_v2()`: Temporal's dev server, which skips waits for each workflow by itself. The SDK calls it experimental, and the test server above legacy |
| Python, dev server | pytest and `WorkflowEnvironment.start_local()`: Temporal's dev server, in real time |
| Go, in memory | `go test` and `testsuite.WorkflowTestSuite`: no server, and it skips waits |
| temporal-blood, in memory | `blood test` and `temporal.testing.execute_locally`, which runs the workflow once without faults, on our server inside the test |

The workflows are one activity, ten activities in a row, an activity that fails twice and then works under the default retry policy, and a sleep of a day. Each test mocks its activities and checks the workflow's result. They are written as each SDK's documentation and samples do it.

The versions are those that this repository names elsewhere, or else the latest. They are all in [versions.json](versions.json), except for Temporal's CLI ([dev-server.sh](../../tools/dev-server.sh)) and Blood (`workspace.blood`).

## How the tests share a server

- **Python, in one process.** Tests can share a time-skipping server, but not at the same time: the [SDK's reference](https://python.temporal.io/temporalio.testing.WorkflowEnvironment.html#start_time_skipping) says "not concurrently", because time is global to it. pytest runs one test after another, so one server for the session is safe. Temporal's Python samples do that. Its documentation starts one in each test. Both are measured.
- **Python, in parallel.** With pytest-xdist, each process has a server of its own. The Python SDK tests itself that way, with `-n auto --dist=worksteal`, so we do too.
- **Go.** Each test has its own environment, so `t.Parallel()` is safe. Both ways are measured.
- **temporal-blood.** Each test has its own server in memory.

## How it is measured

- Everything runs on one machine in one job. There are ten rounds. In each, every setup has its turn, in a new random order, so that a slow moment of the machine doesn't always hit the same one.
- Before that, every command runs once without being counted.
- What takes long runs in three of the rounds: the dev server's 100 tests, 100 tests with time skipping v2, a time-skipping server for each test without xdist, and first runs.
- The report gives the median and the middle half of the rounds. Ratios are computed within each round. If the middle half of a ratio spreads by more than half, or more than one round in ten disagrees on which setup was faster, the report says so instead of giving a number.
- A run counts only if all its tests passed and none of the results came from a cache. `-count=1` turns Go's cache off, and `BLOOD_NO_VERDICT_CACHE=1` Blood's. Both tools say when they use it anyway, and then the benchmark stops.
- A workflow that is broken on purpose has to fail its test in every setup, before anything is measured.
- The test of a day's sleep ends in seconds only where time is skipped.
- A first run has an empty compiler cache. Packages and servers are downloaded, and probably still in the system's file cache, so a new machine takes longer.

## What it doesn't say

- **Nothing about servers or SDKs in production.** It compares whole test setups. The language and the test runner are part of each, and for a single test they are most of the time.
- **Nothing about other workflows.** These are small. With real activities or long histories, the numbers differ.
- **Nothing about how faithful a test is.** The dev server is the real one. The Go environment and ours aren't.
- **Runs with faults are another kind of test.** The report counts them on their own, and they are in none of the ratios.

## Add a setup

Write the four workflows and their tests in a folder of their own, then add a `prepare_` function to [run.py](run.py) and the setup's name to [report.py](report.py).
