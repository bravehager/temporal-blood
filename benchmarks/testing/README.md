# How long does testing a workflow take?

This benchmark runs the same tests in several setups and measures the whole test command, as you would wait for it. There is a small app with 35 tests, one long workflow, and the smallest tests there can be. GitHub runs it every Saturday and on demand ([benchmark.yml](../../.github/workflows/benchmark.yml)). The result is in the summary of [each run](https://github.com/bravehager/temporal-blood/actions/workflows/benchmark.yml), with the raw numbers as an artifact.

## Run it

```sh
benchmarks/testing/run.py
```

It takes about 45 minutes, as on GitHub. You need Python and Go in the versions of [versions.json](versions.json), or the report names yours, and the Blood version of `workspace.blood`. It measures the last commit, not changes that you haven't committed. Leave the computer alone meanwhile. The report goes to `build/benchmark/report.md`, and its numbers to `summary.csv` beside it. `--rounds 3` is quicker and less certain.

## What is compared

| Setup | What runs the workflow |
|---|---|
| Python, time-skipping server | pytest and `WorkflowEnvironment.start_time_skipping()`: Temporal's test server, which skips waits |
| Python, time skipping v2 | pytest and `start_time_skipping_v2()`: Temporal's dev server, which skips waits for each workflow by itself. The SDK calls it experimental, and the test server above legacy |
| Python, dev server | pytest and `WorkflowEnvironment.start_local()`: Temporal's dev server, in real time |
| Go, in memory | `go test` and `testsuite.WorkflowTestSuite`: no server, and it skips waits |
| temporal-blood, in memory | `blood test` and `temporal.testing.execute_locally`, which runs the workflow once without faults, on our server inside the test |

### The app

Five workflows use eleven activities. The activities have real bodies that work on a store in memory, and the inputs are a few kilobytes of JSON. The app and its tests are the same in each language: [Python](python/app), [Go](go/app) and [Blood](blood/app). `run.py` stops if the names of the tests differ.

| Workflow | Its tests |
|---|---|
| An order: reserves stock, charges, waits an hour, ships, sends a receipt. Undoes its steps if it fails or is canceled | succeeds, adds up its lines, out of stock, card declined, shipping refused, charge retried, shipping times out, receipt fails, canceled, without lines |
| A subscription: two weeks of trial and twelve payments, with two signals and a query | runs its year, canceled in trial, plan changed in trial, two signals, unpaid, charge retried |
| A month that closes: a child workflow for each of five regions, and a summary | succeeds, one region fails, every region fails, without regions, with fake regions, canceled |
| An import: eight parts at once, then a merge | succeeds, part retried, part fails, part times out, keeps the order, one part |
| An expense: waits three days for an update that approves or rejects it, with a reminder | approved, rejected, nobody answers, wrong person, decided twice, canceled, small |

A test checks the result, or how the workflow failed, and everything that the activities did, in order. In ten of the tests an activity has to fail: shipping refused, charge retried (for an order and for a subscription), shipping times out, receipt fails, one region fails, every region fails, part retried, part fails, part times out. Each language does that in its own way, for that activity alone:

- **Python** gives the worker another function with the activity's name, as the SDK's documentation does.
- **Go** mocks it with `OnActivity`. The others are registered with `RegisterActivity`.
- **Blood** provides a layer that fails in place of the service which the activity calls.

Out of stock and card declined need none of that: the activities themselves refuse them.

**What isn't measured yet.** When the app was written, the client in temporal-blood's tests could neither wait nor query. Now it can (`temporal.testing.sleep`, [TESTING.md](../../docs/TESTING.md#with-a-client)), but five tests that need it are still in none of the three: a subscription canceled after its third payment, one whose plan changes after the second payment, the status of one during its trial and after its first payment, and an expense approved after the reminder. In the tests of temporal-blood here, a cancellation, a signal or an update also comes as soon as the workflow waits. In the other two, signals and cancellations come half an hour to a day later.

The app is measured as people use it: all tests, one test, a test that was run before only together with all others, one test after a change to its workflow, to a workflow that takes updates, or to an activity, and the first run on a new machine in CI, with the compiler's cache of the commit before and without one. The change is to a text that no test looks at. The two kinds of workflow are apart because Blood treats them differently: a workflow with handlers and every activity is in a `layer`, and after a change in one, Blood 0.0.28 checks more again than after a change to a plain function. How much depends on whether `blood check` has run in the project before. Our documentation asks for it after edits, so the main rows start from a project where it has run once, before the first edit and untimed. The rows beside them are for one where it never has, and take about twice as long for a `layer`. In CI, the restored cache comes from a job that ran only the tests, and in one row from a job that ran `blood check` too.

### The long workflow

One test of a workflow that runs 500 activities in a row.

### The smallest tests

Four workflows: one activity, ten activities in a row, an activity that fails twice and then works under the default retry policy, and a sleep of a day. Each test mocks its activities. They are measured alone, and 25 times each in one command. The two setups with Temporal's dev server are measured only here, and the experimental one only alone: it takes a second or more for each wait, so 100 tests take over 20 seconds.

The versions are those that this repository names elsewhere, or else the latest. They are all in [versions.json](versions.json), except for Temporal's CLI ([dev-server.sh](../../tools/dev-server.sh)) and Blood (`workspace.blood`).

## How the tests share a server

- **Python, in one process.** Tests can share a time-skipping server, but not at the same time: the [SDK's reference](https://python.temporal.io/temporalio.testing.WorkflowEnvironment.html#start_time_skipping) says "not concurrently", because time is global to it. pytest runs one test after another, so one server for the session is safe. Temporal's Python samples do that. Its documentation starts one in each test. Both are measured.
- **Python, in parallel.** With pytest-xdist, each process has a server of its own. The Python SDK tests itself that way, with `-n auto --dist=worksteal`, so we do too.
- **Go.** Each test has its own environment, so `t.Parallel()` is safe. Both ways are measured.
- **temporal-blood.** Each test has its own server in memory.

## How it is measured

- Everything runs on one machine in one job. There are ten rounds. In each, every setup has its turn, in a new random order, so that a slow moment of the machine doesn't always hit the same one.
- Before that, every command runs once without being counted.
- What takes long runs in three of the rounds: Temporal's dev server with and without time skipping, a time-skipping server for each test without xdist, first runs, tests that weren't run alone before, runs after a change to an activity or a workflow with handlers, and runs with faults. So does the time inside the test program.
- The report gives the median and the middle half of the rounds. Ratios are computed within each round. If the middle half of a ratio spreads by more than half, or more than one round in ten disagrees on which setup was faster, the report says so instead of giving a number.
- A run counts only if all its tests passed and none of the results came from a cache. `-count=1` turns Go's cache off, and `BLOOD_NO_VERDICT_CACHE=1` Blood's. Both tools say when they use it anyway, and then the benchmark stops.
- A workflow that is broken on purpose has to fail its own tests, and no others, before anything is measured. The small workflow with ten activities runs nine, and the subscription charges a cent too much.
- The test of a day's sleep ends in seconds only where time is skipped.
- The time inside the test program leaves out starting, compiling and linking. For Python it is what pytest reports for the tests and fixtures, for Go a run of the compiled test program, and for Blood the `test_run` of `--self-profile`. They don't start at the same point, and don't do the same work: Go's environment has no server and no history, while Python's server is another program, and ours is in the same one.
- A first run has an empty compiler cache. Packages and servers are downloaded, and probably still in the system's file cache, so a new machine takes longer.

## What it doesn't say

- **Nothing about servers or SDKs in production.** It compares whole test setups. The language and the test runner are part of each, and for a single test they are most of the time.
- **Nothing about other workflows.** The app is small, and its activities take no time. With real ones, the numbers differ.
- **Nothing about how faithful a test is.** The dev server is the real one. The Go environment and ours aren't.
- **Runs with faults are another kind of test.** The report counts them on their own, and they are in none of the ratios.

## Add a setup

Write the app, the long workflow and the small ones, with their tests, in a folder of their own, then add a `prepare_` function to [run.py](run.py) and the setup's name to [report.py](report.py).
