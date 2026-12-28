# Survey: how Temporal's SDKs test workflows

What Temporal's official SDKs and sample repos offer for testing workflows
and activities, checked against their source on 2026-12-28. TESTING.md, not
yet written, will compare against it. Every claim links to a pinned commit,
so it can be rechecked when the SDKs move.

| Repo | Commit |
|---|---|
| [sdk-go](https://github.com/temporalio/sdk-go/tree/291fbda94e3a1c34f4f2850bc9efb490f783ce6a) | `291fbda` |
| [sdk-java](https://github.com/temporalio/sdk-java/tree/616053477d0ed62eda640b539e78d827521dadf6) | `6160534` |
| [sdk-typescript](https://github.com/temporalio/sdk-typescript/tree/6f35fd2af33a8fa074c16d9cac686a65fea48791) | `6f35fd2` |
| [sdk-python](https://github.com/temporalio/sdk-python/tree/93fc7628e7dffbc14f5e97157a7af50a7bada570) | `93fc762` |
| [sdk-dotnet](https://github.com/temporalio/sdk-dotnet/tree/592c0200e69a960f22b0d9b4ba3be6b395d3e4a0) | `592c020` |
| [sdk-rust](https://github.com/temporalio/sdk-rust/tree/7b3b3f47bfa49240a5bb07ed328ab277860ad3f6) | `v1.4.0` |
| [samples-go](https://github.com/temporalio/samples-go/tree/dac9d7d5dd82683f60c2f8870d057ad25713f786) | `dac9d7d` |
| [samples-java](https://github.com/temporalio/samples-java/tree/016353cc6031f57a1c227013b0961f2d8ec45fbe) | `016353c` |
| [samples-typescript](https://github.com/temporalio/samples-typescript/tree/aa9957ad2be8955df864ab66f3cd9910fbb1e6ba) | `aa9957a` |
| [samples-python](https://github.com/temporalio/samples-python/tree/54c984d4dc8456d29ced8c65304a61e0e4e6b41d) | `54c984d` |
| [samples-dotnet](https://github.com/temporalio/samples-dotnet/tree/d290812fba809d187a9d2c7980d98c116046d106) | `d290812` |

samples-rust holds only a README, and the Rust SDK's examples have no tests.

## Test backends

There are two kinds:

- **Go has its own in-process fake.** `TestWorkflowEnvironment` runs the
  workflow with a mock clock and no server. It
  [never replays](https://github.com/temporalio/sdk-go/blob/291fbda94e3a1c34f4f2850bc9efb490f783ce6a/internal/internal_workflow_testsuite.go#L2872-L2875),
  and it records a workflow task timeout without enforcing it.
- **Java, TypeScript, Python and .NET share the Java test server** for time
  skipping: an in-memory gRPC server that the non-Java SDKs
  [download through sdk-core](https://github.com/temporalio/sdk-rust/blob/7b3b3f47bfa49240a5bb07ed328ab277860ad3f6/crates/sdk-core/src/ephemeral_server/mod.rs#L261).
  Python's docs call it a
  [legacy server without feature parity](https://github.com/temporalio/sdk-python/blob/93fc7628e7dffbc14f5e97157a7af50a7bada570/temporalio/testing/_workflow.py#L207-L250),
  and TypeScript's note that
  [time skipping is global to the environment](https://github.com/temporalio/sdk-typescript/blob/6f35fd2af33a8fa074c16d9cac686a65fea48791/packages/testing/src/testing-workflow-environment.ts#L150-L168).
  Every SDK can also run against a local dev server, without time skipping.
  Rust's [`testing` module](https://github.com/temporalio/sdk-rust/blob/7b3b3f47bfa49240a5bb07ed328ab277860ad3f6/crates/sdk/src/testing.rs)
  offers only that, plus an activity environment.

Each SDK also has a **replayer** that checks a workflow against a recorded
history (Go `WorkflowReplayer`, Java `WorkflowReplayer`, TypeScript
`Worker.runReplayHistories`, Python `Replayer`, .NET `WorkflowReplayer`, Rust
`WorkflowReplayer`), and an **activity environment** for heartbeats and
cancellation. Activities are mocked by registering fakes: Go has
`OnActivity(...).Return(...)`, the others register a different
implementation, often a Mockito or similar mock.

## Failure modes

**Simulated** means the framework produces the failure itself. **By hand**
means a test author can only script it, for example with a mock that throws.

| Failure mode | Go | Java, TS, Python, .NET (test server) | Rust |
|---|---|---|---|
| Activity runs twice: worker crashed after its side effect, before reporting | By hand | By hand | By hand |
| Completion arrives after the activity timed out | Partly: timeouts enforced | Rejected as on a real server; no way to inject it | Dev server only |
| Retries with backoff, retries running out | Simulated | Simulated (backoff skipped) | Dev server, real time |
| Worker crash mid-workflow, replay on another worker | No (never replays) | By hand: stop a worker, or cache size 0 | By hand |
| Signals at awkward moments | At times the author picks (`RegisterDelayedCallback`) | By hand | By hand |
| Duplicate signals from client retries | No | No | No |
| Timers firing late | No | No | No |
| Workflow task timeout | No | Real timeout; no way to inject it | Dev server only |
| Server, RPC or persistence faults | No | No | No |
| Seeded exploration of interleavings | No | No | No |
| Code change vs recorded histories | Replayer | Replayer | Replayer |

Go's mock clock
[retries activities with backoff](https://github.com/temporalio/sdk-go/blob/291fbda94e3a1c34f4f2850bc9efb490f783ce6a/internal/internal_workflow_testsuite.go#L1909-L1970).
The Java test server
[rejects a stale completion](https://github.com/temporalio/sdk-java/blob/616053477d0ed62eda640b539e78d827521dadf6/temporal-test-server/src/main/java/io/temporal/internal/testservice/TestWorkflowMutableStateImpl.java#L3788-L3799)
and
[times out workflow tasks](https://github.com/temporalio/sdk-java/blob/616053477d0ed62eda640b539e78d827521dadf6/temporal-test-server/src/main/java/io/temporal/internal/testservice/TestWorkflowMutableStateImpl.java#L433-L441).

**No SDK offers fault injection, fuzzing or seeded exploration to users.** A
search for proptest, quickcheck, fast-check, hypothesis, FsCheck and chaos
across the six SDKs finds nothing. The only randomized tests are the SDKs'
own: Rust core's
[`fuzzy_workflow`](https://github.com/temporalio/sdk-rust/blob/7b3b3f47bfa49240a5bb07ed328ab277860ad3f6/crates/sdk-core/tests/heavy_tests/fuzzy_workflow.rs#L77-L130)
sends random signals from one fixed seed, and Go's
[`TestPartialHistoryReplayFuzzer`](https://github.com/temporalio/sdk-go/blob/291fbda94e3a1c34f4f2850bc9efb490f783ce6a/test/integration_test.go#L9214-L9265)
replays a history cut at every workflow task.

Static and runtime help with determinism exists: Go's
[`workflowcheck`](https://github.com/temporalio/sdk-go/tree/291fbda94e3a1c34f4f2850bc9efb490f783ce6a/contrib/tools/workflowcheck),
Java's beta `temporal-workflowcheck`, Python's workflow sandbox, Rust's
`detect_nondeterministic_futures`, and TypeScript's isolated workflow bundle.

## Sample tests

The samples we port to compare against. Each is described in our words; follow
the link for the code.

| Sample | What it does | Failure modes it reaches |
|---|---|---|
| Go [helloworld](https://github.com/temporalio/samples-go/blob/dac9d7d5dd82683f60c2f8870d057ad25713f786/helloworld/helloworld_test.go#L15-L42) | Mocks the activity's return value and checks the workflow's result; tests the real activity on its own | None: the happy path |
| Go [retryactivity](https://github.com/temporalio/samples-go/blob/dac9d7d5dd82683f60c2f8870d057ad25713f786/retryactivity/retry_activity_workflow_test.go#L23-L46) | An activity heartbeats progress and fails after each third of its batch; the test checks each retry resumes where the last left off | Retries, with failures scripted |
| Go [await-signals](https://github.com/temporalio/samples-go/blob/dac9d7d5dd82683f60c2f8870d057ad25713f786/await-signals/await_signals_workflow_test.go#L20-L61) | Delivers three signals in order, then in reverse, then not at all | Signal timing, one hand-written order per test |
| Go [saga](https://github.com/temporalio/samples-go/blob/dac9d7d5dd82683f60c2f8870d057ad25713f786/saga/workflow_test.go#L13-L31) | One step's mock fails; checks the workflow fails | Retries running out; never checks the compensations ran |
| Go [helloworld replay](https://github.com/temporalio/samples-go/blob/dac9d7d5dd82683f60c2f8870d057ad25713f786/helloworld/replay_test.go#L39-L46) | Replays a checked-in history | Code changes |
| Java [HelloActivityRetry](https://github.com/temporalio/samples-java/blob/016353cc6031f57a1c227013b0961f2d8ec45fbe/core/src/test/java/io/temporal/samples/hello/HelloActivityRetryTest.java#L61-L87) | A mock throws three times, then succeeds; checks four calls | Retries, with failures scripted |
| Java [HelloActivityReplay](https://github.com/temporalio/samples-java/blob/016353cc6031f57a1c227013b0961f2d8ec45fbe/core/src/test/java/io/temporal/samples/hello/HelloActivityReplayTest.java#L29-L97) | Replays a history against the same code, then against code with a sleep added, expecting nondeterminism | Code changes |
| Java [TripBookingWorkflowTest](https://github.com/temporalio/samples-java/blob/016353cc6031f57a1c227013b0961f2d8ec45fbe/core/src/test/java/io/temporal/samples/bookingsaga/TripBookingWorkflowTest.java#L46-L76) | Booking the flight fails; checks every booking was cancelled | A failure path; not a compensation failing, running twice or a crash partway |
| Java [HelloSignal](https://github.com/temporalio/samples-java/blob/016353cc6031f57a1c227013b0961f2d8ec45fbe/core/src/test/java/io/temporal/samples/hello/HelloSignalTest.java#L24-L59) | Sends signals in one fixed order and checks what the workflow collected | Signal timing, one order |
| TS [timer-examples](https://github.com/temporalio/samples-typescript/blob/aa9957ad2be8955df864ab66f3cd9910fbb1e6ba/timer-examples/src/test/workflows.test.ts#L27-L83) | A slow activity lets a reminder timer fire under skipped time; a fast one doesn't | A timer racing an activity |
| Python [hello_cancellation](https://github.com/temporalio/samples-python/blob/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/tests/hello/hello_cancellation_test.py#L17-L58) | Cancels a workflow while its heartbeating activity runs | Cancellation through heartbeats |
| .NET [SleepForDays](https://github.com/temporalio/samples-dotnet/blob/d290812fba809d187a9d2c7980d98c116046d106/tests/SleepForDays/SleepForDaysWorkflowTests.cs#L17-L66) | Skips 90 days of 30-day timers, then signals it to stop | Long timers |

None of the samples reaches an activity running twice, a crash mid-workflow,
late timers, a workflow task timeout, server faults or seeded exploration.

## What Temporal's docs warn authors about

- Activities may run more than once, so they should be idempotent.
  ([activity definition](https://docs.temporal.io/activity-definition#idempotency))
- A timed-out attempt keeps running and its completion is rejected; a retry
  can run alongside it. The default retry policy never gives up.
  ([detecting activity failures](https://docs.temporal.io/encyclopedia/detecting-activity-failures))
- Workflows must be deterministic, and reordering commands breaks running
  executions. ([workflow definition](https://docs.temporal.io/workflow-definition#deterministic-constraints),
  [patching](https://docs.temporal.io/patching))
- Replay recent histories in CI.
  ([Go testing suite](https://docs.temporal.io/develop/go/testing-suite))
- Signal and update handlers can run before the main method, interleave with
  it, and must finish before the workflow completes; signals need your own
  idempotency key.
  ([handling messages](https://docs.temporal.io/handling-messages))
