# How long does testing a workflow take?

This benchmark runs the same tests in several setups and measures the whole test command, as you would wait for it. It has two parts:

- [Property tests](#property-tests): how many random cases of a workflow each setup tries in a given time, and how soon it finds a bug.
- [Plain tests](#plain-tests): a small app with 35 tests, one long workflow, and the smallest tests there can be.

GitHub runs both every Saturday and on demand ([benchmark.yml](../../.github/workflows/benchmark.yml)), in three jobs: the property tests that compare the languages, all other property tests, and the plain tests. The results are in the summary of [each run](https://github.com/bravehager/temporal-blood/actions/workflows/benchmark.yml), with the raw numbers as artifacts. Machines there differ by half, so compare numbers only within one job.

## Run it

```sh
benchmarks/testing/property.py --main
benchmarks/testing/property.py
benchmarks/testing/run.py
```

The first takes about 20 minutes and the others up to an hour, as on GitHub. You need Python, Go and Rust in the versions of [versions.json](versions.json), or the report names yours, and the Blood version of `workspace.blood`. It measures the last commit, not changes that you haven't committed. Leave the computer alone meanwhile. The reports go to `build/benchmark/main.md`, `property.md` and `report.md`, and the numbers to `main.csv`, `property.csv` and `summary.csv` beside them. With fewer `--rounds` it is quicker and less certain.

## Property tests

A property test runs a workflow with random input and random trouble, and checks what must hold each time. Temporal's SDKs have no such tests of their own, so each language uses its usual library: [Hypothesis](https://hypothesis.readthedocs.io) for Python, [proptest](https://docs.rs/proptest) for Rust and [rapid](https://pkg.go.dev/pgregory.net/rapid) for Go.

The main comparison is Python, Rust and temporal-blood. All three run the workflow against a server that keeps its history and skips waits. Go's test environment has no server, so its numbers are apart.

### In short, for a critical reader

| | Python | Rust | temporal-blood |
|---|---|---|---|
| Server | Temporal's time-skipping server, a program of its own | the same | ours, in the test's process |
| Side by side | 8 processes on 4 cores, each with a server and a worker | 8 threads on 4 cores, each with a server and a worker | `temporal.testing.check`, a thread for each core |
| Command | `pytest -q -n 8 test_orders.py` | `cargo test --release --test orders` | `blood test --release -k "check that no order is left half done" --exact` |
| Tests | [python/property](python/property) | [rust/property](rust/property) | [blood/property](blood/property) |

The commands take `CASES` and `PARTS`, the number of processes or threads, from the environment, and `TEMPORAL_TEST_SERVER`, the path of the server. [property.py](property.py) sets them, along with `DRAW=evenly` for Python's main row.

**What is equal.** The machine and the job. The workflow, written out in each language. The activities: real code on a store in memory, not mocks. The ranges of the input, when the customer cancels, and what is checked. About 8.5 attempts of activities for each case, and 48% to 49% of the orders ship. We counted that once, over 2,000 cases or more for each. None has injected faults in the main table.

**What isn't, and whom it favors.**

- *Ours is in the test's own process.* Temporal's test server is in memory too, but it is a program of its own, and the tests call it over gRPC. That favors us. It is also the point: this is what a user of each gets.
- *It isn't only the server.* We sampled the processor time of a case. Python took 42 ms in the test and 25 ms in the server with one of each, and Rust 9 ms and 15 ms with eight. A reviewer measured 29 and 13 ms for Python, 8 and 11 ms for Rust, and 0.7 ms in all for ours, on another machine. So even with a server that costs nothing, Rust would take about ten times as long as ours. This compares whole test stacks.
- *`check` only tests workflows written in Blood.* It doesn't make Python's or Rust's tests faster.
- *Ours isn't Temporal's server.* It is our own, written to behave the same, and [compared with it](../../docs/TESTING.md#conformance) in tests. The time-skipping server isn't the real one either, but it is Temporal's.
- *Ours shuffles.* `simulate` picks the order in which tasks arrive, and replays the history to check the workflow. The others do neither. That favors them.
- *Python runs without its sandbox* for workflow code and without logs of failed attempts. That favors Python: most projects have both.
- *Rust gets time skipping that its SDK doesn't offer.* The SDK's `testing` module only starts the dev server, which waits in real time. The test starts the time-skipping server through the SDK's core, and moves its clock as the Python SDK does. That favors Rust.
- *Optimized builds.* Rust and temporal-blood run with `--release`. Neither is the default. Without it, ours tries about a quarter as many cases. The table has both.
- *Rates are once running.* Cases per minute leave out starting and compiling. Starting takes longest for Python, whose processes and servers all start first. The times for 100 cases show it.
- *Temporal's server slows down* with the number of cases it has run. The rates of Python and Rust come from up to 1,000 cases, which favors them. 10,000 cases are measured once each.
- *Python draws evenly for speed.* Hypothesis prefers simple values, with which 65% of the orders ship after 7.7 attempts of activities. For the main row each case comes from one random seed, so that it does the same work. Hypothesis's own draw is a row of its own, and it is what finds the bugs, as it can't make a case smaller otherwise.

**How each was tuned.** On December 31, 2026, on a virtual machine with 4 cores (Intel Xeon, 2.1 GHz), single runs of the whole command, before the final version of the tests:

- Python: 1, 2, 3, 4, 6 and 8 processes gave 21, 37, 46, 57, 63 and 66 cases a second. Without the cache for workflows it was half as fast. The sandbox cost a tenth.
- Rust: 1, 2, 4, 6, 8, 12 and 16 servers gave 41, 84, 120, 147, 163, 161 and 147. 1, 2 or 4 threads for each made no clear difference.
- Python with `start_time_skipping_v2`, which is experimental: 4 servers with 200 orders at once on each tried about 2,200 a minute, starting included, which is less than half of the set-up here. With 400 at once, some orders didn't end within a minute. None of these were canceled, to keep it simple.
- temporal-blood: nothing to set.
- Go: 4, 8 and 16 tests at once were equally fast. `GOGC=400` saved a fifth.

**Versions** are in [versions.json](versions.json), and for Rust's packages in [Cargo.lock](rust/property/Cargo.lock). The report names them.

### The order

The workflow reserves stock, charges, waits an hour in which the customer can cancel, ships and sends an email. If it fails or is canceled before it knows that the parcel is on its way, it undoes each step that it has begun. It is the same in [Python](python/property), [Rust](rust/property), [Go](go/property) and [Blood](blood/property), and so are the cases:

- 1 to 20 lines, each with a random article, quantity and price.
- Each activity fails 0 to 3 times first, before it does anything or after its work, so that only the reply is lost. Retries start after a minute. One in eight of the activities that reserve, charge and ship refuses for good.
- Half of the orders are canceled, half a minute before a random minute from 1 to 120.

The property: nothing is charged or shipped twice. If the order shipped, it is paid and its stock is gone. If not, all is as before.

rapid prefers small numbers, so with Go more orders are canceled early, and 41% ship after 7.9 attempts of activities.

### The setups

- **Python with the time-skipping server** is the main comparison, as this is what Temporal offers to test a workflow with long waits. We looked for its quickest form. pytest-xdist runs twice as many processes as there are cores, each with its own server, worker and share of the cases. More processes gave little more. The worker is shared by all cases of a process and keeps workflows in its cache. The sandbox for workflow code is off, which saves a tenth, and so is the log of failed attempts. Hypothesis has no database.
- **Rust with the time-skipping server.** One test starts a thread for each server, as proptest runs one case after another. With 8 of them, a case takes about 15 ms of processor time in the server and 9 ms in the test, so the server is the limit.
- **temporal-blood** in the two ways that [our documentation](../../docs/TESTING.md) describes: `temporal.testing.check`, which tries many cases in one process on all cores, and `blood test --seeds`, which starts a process for each. Both run the same function, in the default build and with `--release`.
- **Go's test environment** has no server, no history and no replay: it calls the workflow's code and moves a clock. It is there because Go users would use it. One test for each core runs at the same time, with activities that are real code and not mocks. More tests at once weren't quicker. `GOGC=400` has the garbage collector run less often, which saves a fifth. Starting a process for each core by hand would save another seventh, but `go test` doesn't do that.
- **On one core**, each setup runs once more with one process, and Python's server is on that core too.
- **Runs with faults** are in a table of their own. Only temporal-blood injects them, and each case does more.

Where the time goes with the time-skipping server: an order takes 6 workflow tasks and 9 attempts of activities on average, and each is a round trip between the server and the worker, of about 3 ms. In a profile, the test's process waits for the server for half of the time. The rest is spread over the SDK: running workflow tasks and activities, turning failures into messages, and starting the sandbox, which was still on then. No single thing stands out.

### Why not several cases at once on one server

The time-skipping server has one clock for all its workflows, and the [SDK's reference](https://python.temporal.io/temporalio.testing.WorkflowEnvironment.html#start_time_skipping) says "not concurrently". We tried anyway. With 8 orders at once, some never end: the clock jumps ahead for one workflow, and the activities and workflow tasks of the others time out. The last row of the table of [what the server can do](#what-the-time-skipping-server-cant-do) shows it with 50 small workflows. Several servers side by side work, and that is what we measure.

### Finding a bug

Two bugs were chosen before anything was measured:

1. **A parcel is forgotten.** The workflow plans to call the parcel back only once it knows that it has left. If the reply of the attempt to ship is lost and the customer cancels before the next attempt, a canceled order is delivered. Every setup can find it. There are 20 starts, each with new random cases. We take the time and the number of cases until one fails, counted over all processes. A start that finds nothing in three minutes counts with the cases it ran, and the report says so. The time to look for a smaller case after that is apart, as `--seeds` doesn't. `check` says nothing until it has a smaller case. So its cases before the one that failed run once more, and that is its time until then.
2. **A late charge.** The payment provider takes a charge that comes after the refund. That needs an attempt that hangs, and does its work once another has long taken its place. Nothing in Temporal's SDKs does that in a test, so the Python, Rust and Go tests can't find it unless one writes such an activity for it. Only temporal-blood with faults is measured.

A failed test prints a small case with Hypothesis, proptest, rapid and `check`, and a way to run it again: `@reproduce_failure`, a seed, or a token. The Rust test here only prints the case. temporal-blood also prints what happened in the case, step by step. With `--seeds` it is the case as it was, and a command that repeats it.

### What the time-skipping server can't do

[capabilities.py](python/capabilities.py) tries what a workflow and its client can ask for, on that server and on the dev server, and the report has the table. With version 1.42.0:

- Child workflows, continue-as-new, signals, queries, updates, starts with either, and search attributes work.
- It ignores the parent close policy: a child goes on although its parent is over and the policy says to terminate or cancel it. The server then also stops skipping time.
- It refuses to list workflows, to reset one, and schedules, batch operations, worker versions and activities without a workflow.

Users have met [the missing list](https://community.temporal.io/t/inability-to-list-workflow-executions-with-test-environment/7471) and [the clock that stands still after an abandoned child](https://community.temporal.io/t/how-can-i-start-and-abandon-a-child-workflow-but-still-make-it-a-skip-time-in-unit-tests/11007) too. Most apps need none of this in a test of a workflow.

So a second, smaller comparison is a delivery whose child workflow keeps a locker until the delivery is over, which only works if the parent close policy does ([Python](python/family), [Blood](blood/family)). There Python needs Temporal's dev server, which waits in real time. The waits in the workflow are short. That server runs many workflows at once without trouble, so there is one for each core, with 200 deliveries at once. That was the quickest of what we tried, and over a hundred times as quick as one delivery after another. Don't compare it with the order: nobody has to use the dev server for that one.

### Two problems with the time-skipping server

Both came up while we wrote the Python test, with version 1.42.0 and the Python SDK 1.38.0, and the test avoids them. This runs into each of them:

```python
@workflow.defn
class Wait:
    @workflow.run
    async def run(self) -> str:
        try:
            # Fails twice. Its retry policy has an initial interval of a minute.
            await workflow.execute_activity(flaky, start_to_close_timeout=timedelta(seconds=10), retry_policy=policy)
        except ActivityError:
            return "canceled"
        return "done"

handle = await env.client.start_workflow(Wait.run, id=str(uuid.uuid4()), task_queue="q")
await env.sleep(30)
await handle.cancel()
await handle.result()
print(await env.get_current_time())
```

- **The clock leaves the calendar.** The workflow is canceled and over after half a minute. But the clock then stands ten years later, which seems to be the longest that a workflow may take. After about 800 such cases, past the year 9999, the server doesn't answer any more. With `execution_timeout=timedelta(days=1)`, the clock goes on by a day each time.
- **A cancellation at the wrong moment.** With that timeout, and `env.sleep(60)` or `env.sleep(180)` in turn, so that the cancellation comes in the same moment as a retry, the fourth case never ends here. With 30 and 150 seconds, 1,500 cases do. That is why the orders are canceled half a minute before a whole minute.

## Plain tests

### What is compared

| Setup | What runs the workflow |
|---|---|
| Python, time-skipping server | pytest and `WorkflowEnvironment.start_time_skipping()`: Temporal's test server, which skips waits |
| Python, time skipping v2 | pytest and `start_time_skipping_v2()`: Temporal's dev server, which skips waits for each workflow by itself. The SDK calls it experimental, and the test server above legacy |
| Python, dev server | pytest and `WorkflowEnvironment.start_local()`: Temporal's dev server, in real time |
| Go, in memory | `go test` and `testsuite.WorkflowTestSuite`: no server, and it skips waits |
| temporal-blood, in-process | `blood test` and `temporal.testing.execute_locally`, which runs the workflow once without faults, on our server inside the test |

#### The app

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

The app is measured as people use it: all tests, one test, a test that was run before only together with all others, one test after a change to its workflow, to a workflow that takes updates, or to an activity, and the first run on a new machine in CI, with the compiler's cache of the commit before and without one. The change is to a text that no test looks at. The two kinds of workflow are apart because Blood treats them differently: a workflow with handlers and every activity is in a `layer`, and after a change in one, Blood 0.0.28 checks more again than after a change to a plain function. How much depends on whether `blood check` has run in the project before. Our documentation asks for it after edits, so the main rows start from a project where it has run once, before the first edit and untimed. The row beside the change to an activity is for one where it never has, and takes about twice as long. In CI, the restored cache comes from a job that ran only the tests, and in one row from a job that ran `blood check` too.

#### The long workflow

One test of a workflow that runs 500 activities in a row.

#### The smallest tests

Four workflows: one activity, ten activities in a row, an activity that fails twice and then works under the default retry policy, and a sleep of a day. Each test mocks its activities. They are measured alone, and 25 times each in one command. The two setups with Temporal's dev server are measured only here, and the experimental one only alone: it takes a second or more for each wait, so 100 tests take over 20 seconds.

The versions are those that this repository names elsewhere, or else the latest. They are all in [versions.json](versions.json), except for Temporal's CLI ([dev-server.sh](../../tools/dev-server.sh)) and Blood (`workspace.blood`).

### How the tests share a server

- **Python, in one process.** Tests can share a time-skipping server, but not at the same time: the [SDK's reference](https://python.temporal.io/temporalio.testing.WorkflowEnvironment.html#start_time_skipping) says "not concurrently", because time is global to it. pytest runs one test after another, so one server for the session is safe. Temporal's Python samples do that. Its documentation starts one in each test. Both are measured.
- **Python, in parallel.** With pytest-xdist, each process has a server of its own. The Python SDK tests itself that way, with `-n auto --dist=worksteal`, so we do too.
- **Go.** Each test has its own environment, so `t.Parallel()` is safe. Both ways are measured.
- **temporal-blood.** Each test has a server of its own, in its process.

### How it is measured

- Everything runs on one machine in one job. There are seven rounds. In each, every setup has its turn, in a new random order, so that a slow moment of the machine doesn't always hit the same one.
- Before that, every command that isn't slow runs once without being counted.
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
