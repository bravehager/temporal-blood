# The programming model

How workflows and activities are written, registered and called. This is the
one description of the model. The surveys hold the research behind it:
[definitions](survey/definitions.md), [handlers](survey/handlers.md),
[concurrency](survey/concurrency.md), [cancellation](survey/cancellation.md),
[changing code](survey/versioning.md),
and [updates](survey/updates.md).

One rule governs the design. Behavior follows Temporal: what is retried,
when a failure reaches the workflow, what goes on the wire, how names
default, where options go. Blood only changes how the code is written.
Where we depart from the other SDKs, it is because Blood or our execution
model requires it, and the section says why.

## What is built

The model is ahead of the code.

| Part | Status |
|---|---|
| Activities, typed failures, heartbeats | built |
| Local activities | built |
| Finishing an activity later, from elsewhere | built |
| Activities that a client starts without a workflow | built |
| Workflows as plain functions | built |
| `Workflow.recv`, clients, signals and queries from a client | built |
| Workflows with signal and query handlers, `temporal.State` | built |
| `temporal.Worker`, `register_workflow`, `register_activity` | built |
| `temporal.all`, `temporal.both` | built |
| Updates and validators, on the server, in workflows and from a client | built |
| State from the input | designed only in outline |
| Canceling a workflow from a client, and activities that stop | built |
| Cancellation in workflow code | built |
| Patches, for changing a workflow with open runs | built |
| A workflow's memo | built |
| Search attributes, in workflows, from a client and in tests | built. A client can't set a schedule's own |
| Headers | built |
| Interceptors | built, as layers |
| Payload codecs, for encryption and compression | built |
| Summaries of workflows, timers and activities | built |
| Continue-as-new | built |
| Random numbers, UUIDs and what a workflow knows of itself | built |
| Signal-with-start and update-with-start from a client | built |
| Listing and counting workflows from a client | built |
| Child workflows | built |
| Nexus operations, in workflows, from a client, on a worker and [in tests](TESTING.md#with-nexus-operations) | built |
| Signals and cancels from one workflow to another | built |
| Dynamic workflows | built |
| Dynamic handlers | not part of the model yet |

[handlers_tests.blood](../tests/handlers_tests.blood) has the example below
and more workflows with handlers.

## Example

Workflows and activities have the same shape: a service says what there is,
and a layer does it. This is Java's interface and implementing class.

```blood
// Activities
@derive(temporal.ActivityDefinitions)
pub service Greetings {
    fn greet(name: str) -> str;
}

pub layer Greetings.Live: Greetings {
    fn greet(name: str) -> str { "Hello $name!" }
}

// Workflow
@derive(temporal.WorkflowDefinition)
pub service ApprovalWorkflow {
    @temporal.run    fn run(state: temporal.State<ApprovalState>, name: str) -> str fails { temporal.Suspend, temporal.Failure, temporal.Canceled };
    @temporal.signal fn approve(mut s: ApprovalState, by: str);
    @temporal.query  fn approver(s: ApprovalState) -> Option<str>;
}

pub struct ApprovalState { pub approver: Option<str> = .None }

pub layer ApprovalWorkflow.Live: ApprovalWorkflow needs { temporal.Workflow } {
    fn run(state: temporal.State<ApprovalState>, name: str) -> str fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
        state.wait_until { s => s.approver.is_some() }?
        Greetings.execute_greet(name, close_timeouts: .StartToClose(std.time.seconds(10)))?
    }
    fn approve(mut s: ApprovalState, by: str) { s.approver = .Some(by.clone()) }
    fn approver(s: ApprovalState) -> Option<str> { s.approver.clone() }
}

@derive(temporal.WorkflowWorker)
pub fn approval(state: temporal.State<ApprovalState>) -> ApprovalWorkflow.Served needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    provide { ApprovalWorkflow.Live } { ApprovalWorkflow.serve(state)? }
}

// Worker
provide { temporal.Host, temporal.Client.Live(options), Greetings.Live, Greetings.Worker } {
    temporal.Worker.new("approvals")
        .register_workflow(approval_workflow)
        .register_activities(Greetings.activities())
        .run()?
}

// Client
let h = temporal.Client.start_workflow(approval_workflow, "Ann", id: "approval-1", task_queue: "approvals")?
h.approve("Bob")?
let who = h.approver()?
let said = h.result()?
```

What each derive goes on, and what it is for:

| Derive | On | Writes |
|---|---|---|
| `ActivityDefinitions` | a service | typed calls for workflows, and what a worker registers |
| `WorkflowDefinition` | a service | the typed handle, signals and updates |
| `WorkflowWorker` | the function that picks a layer | `approval_workflow`, to start, register, test and run as a child |
| `WorkflowFunction` | a workflow without handlers | `hello_world_workflow`, for the same |

## Activities

A set of activities is declared as a service and implemented as a layer.
This is Java's activity interface and implementing class, in Blood's terms:
the compiler checks that a layer matches its service, and the layer can
`needs` a database or an HTTP client. Tests swap in a different layer.

`@derive(temporal.ActivityDefinitions)` on the service writes two things:

- per operation, typed calls for workflows: `Greetings.execute_greet(name, options)`
  runs the activity and waits for it, and `Greetings.start_greet(name, options)`
  with `Greetings.wait_greet(handle)` do the two halves separately, so that
  several activities can run at once;
- for workers, `Greetings.activities()` and `Greetings.activity_greet()` to
  register, and `Greetings.Worker`, a layer that decodes an activity task's
  arguments, calls the operation and encodes the result. A client starts
  `Greetings.activity_greet()` [without a workflow](#without-a-workflow).

Each parameter of an operation is one activity argument, as it is on the
wire in every SDK. That lets us declare activities written in Go or Java,
which often take several arguments. An operation can also take nothing, or
return nothing; its result is then sent as `null`.

Values are sent as JSON, except bytes (`Vec<u8>`), which are sent as they are.
A protobuf message goes in a `temporal.Protobuf`, or in a
`temporal.ProtobufJson` for the JSON form that the SDKs other than Rust send:

```blood
@derive(temporal.ActivityDefinitions)
pub service Orders { fn store(order: temporal.Protobuf<acme.v1.Order>); }
```

`acme.v1.Order` needs an `impl` of `temporal.ProtoMessage`, whose comment has
an example. It must be in the package of the message or of a type that wraps it.

A type can also say itself how it goes on the wire, for an encoding that a
program in another language made up. It implements `temporal.PayloadConverter`,
and goes in a `temporal.Converted`:

```blood
impl temporal.PayloadConverter for Money {
    fn to_payload(m: Money) -> temporal.api.common.v1.Payload fails { temporal.PayloadConversionError } { temporal.Payload.with_encoding("text/money", std.bytes.of_str("${m.cents}")) }
    fn from_payload(p: temporal.api.common.v1.Payload) -> Money fails { temporal.PayloadConversionError } { .. }
}

pub service Till { fn charge(amount: temporal.Converted<Money>) -> str; }
```

This is Rust's `TemporalSerializable`. The other SDKs have one converter for
all of a client's values, which tries each encoding in turn. There is none here:
each type says how it is sent, so a value is never sent in another way because of
a client's options. To change JSON alone, write the type's `std.Json` by hand. To
encrypt or compress everything, use a [codec](#payload-codecs).

`to_payload` can fail. Then so does what would have sent the value, wherever it
is in it, and nothing is sent:

| Who sends it | What happens |
|---|---|
| A workflow that waits for an activity, or signals another workflow | the call raises a `temporal.Failure` whose `kind` is `PayloadEncode` |
| A workflow that starts a child | the call raises `temporal.ChildWorkflowStartError.PayloadConversion` |
| A workflow that lets either through, or whose result, failure, memo, search attributes or next run can't be sent | its workflow task fails, and is tried again |
| An update or a query | it fails |
| An activity, with its result or failure | the attempt fails, and the retry policy decides |
| An activity, with a heartbeat | the heartbeat goes out without it, and the worker logs a warning, once for each attempt |
| A client | the call fails with `PayloadConversion` |

Workflows call activities explicitly, as in Rust:

```blood
Greetings.execute_greet("Ann", close_timeouts: .StartToClose(std.time.seconds(10)))?
```

The call is visibly a durable step, which can wait for hours or time out.
Passing the wrong input, or reading the result as the wrong type, is a
compile error. Options (timeouts and the retry policy) go on each call, as
in Rust, Python and .NET.

`temporal.ActivityOptions` has Temporal's four timeouts. `close_timeouts` is
required and takes one of the first two, or both:

| Option | Limits |
|---|---|
| `.StartToClose(d)` | One attempt |
| `.ScheduleToClose(d)` | All attempts and the waits between them. One attempt may take all of it |
| `schedule_to_start_timeout` | An attempt's wait for a worker. Not retried |
| `heartbeat_timeout` | The time between heartbeats ([below](#the-running-attempt)) |

```blood
Greetings.execute_greet("Ann",
    close_timeouts: .ScheduleAndStartToClose { schedule_to_close: std.time.seconds(3600), start_to_close: std.time.seconds(60) },
    heartbeat_timeout: .Some(std.time.seconds(5)),
)?
```

Two more options say where it runs and what it is called, and `priority` says
[what goes first](#clients):

- `task_queue`: the queue whose workers run it, this workflow's by default. Those
  workers have to have the activity registered.
- `activity_id`: what history and `get_async_activity_handle` call it. By default
  that is its number among the activities that the run has started. The task fails
  if another activity with the same ID is still open. A replay compares the ID, so
  changing it needs [a patch](#changing-a-workflow) while runs are open.

The retry policy, `retry`, can list failure types that aren't retried.
`TemporalTimeout:StartToClose` and `TemporalTimeout:Heartbeat` stand for these two
timeouts, which are retried otherwise:

```blood
Printing.execute_print(page,
    close_timeouts: .StartToClose(std.time.seconds(60)),
    task_queue: .Some("printers"),
    activity_id: .Some("page-$number"),
    retry: temporal.RetryPolicy { non_retryable_error_types: ["TemporalTimeout:StartToClose"] },
)?
```

Calls that share their options take them as a value, which a function can make:

```blood
fn quick() -> temporal.ActivityOptions { temporal.ActivityOptions { close_timeouts: .StartToClose(std.time.seconds(10)) } }

Greetings.execute_greet("Ann", quick())?
```

This is Rust's `ActivityCloseTimeouts`. Options without a close timeout don't
compile, as in Rust. In Python and TypeScript that is an error when the
workflow runs.

An activity's name defaults to its operation's name, and
`@temporal.ActivityDefinitions(name: "...")` on the operation overrides it. The SDKs default to the function or method name
(Java capitalizes it, .NET drops a trailing `Async`, Rust uses
`Type::method`).

### The running attempt

An activity that needs its attempt number or ids, or sends heartbeats, lists
`temporal.Activity` in its layer's `needs`:

```blood
pub layer Imports.Live: Imports needs { temporal.Activity, Db } {
    fn import(rows: u64) -> u64 fails { temporal.Failure } {
        for i in (temporal.heartbeat_details<u64>()? ?? 0)..rows {
            Db.copy(i)
            temporal.heartbeat(i + 1)
        }
        temporal.Activity.info().attempt
    }
}
```

`Activity.info()` has the workflow's and activity's ids and types, the task
queue, the attempt (from 1), when it was scheduled and started, and its
timeouts. `temporal.heartbeat(v)` records progress as one JSON value, and
`temporal.heartbeat_details<T>()` reads what an earlier attempt recorded.
`Activity.heartbeat` and `Activity.heartbeat_details` take and return
payloads, for details in another shape.

The other SDKs pass a context argument or keep one in thread-local storage.
A Blood layer's needs are resolved where it is provided, so the worker can't
hand each call its own. `temporal.Activity.Live`, part of
`temporal.Worker.Live`, is one layer that keeps a slot for each task being run and finds it
by the Blood task that asks. So call it from the activity's own task: a task
the activity forks has no slot, and asking from there stops the program.

Set `heartbeat_timeout` in the activity's options to have an attempt that
goes silent retried. The worker sends the first heartbeat at once and then
the latest one every 0.8 of the timeout, as the other SDKs do. If the
attempt fails, its answer carries any details not sent yet.

### Stopping when asked

The workflow can want an activity to stop, its time can be up, or its worker can
be shutting down. `Activity.is_canceled()` is true from then on, and
`Activity.cancel_reason()` says why. To stop, clean up and raise
`temporal.Canceled`, which the operation lists in its `fails` row beside any
failures of its own:

```blood
fn import(rows: u64) -> u64 fails { ImportError, temporal.Canceled } {
    for i in 0..rows {
        if temporal.Activity.is_canceled() {
            Db.roll_back()
            fail temporal.Canceled { details: [temporal.Payload.encode(i)] }
        }
        Db.copy(i)
        temporal.heartbeat(i + 1)
    }
    rows
}
```

- The activity decides, as in Rust and Go. If it goes on and completes or
  fails, that is what the workflow gets. A failure isn't retried then.
- What the workflow wants comes with the reply to a heartbeat, and the
  `heartbeat_timeout` decides how soon. An activity that sends none hears of it
  only if the server [has commands for workers](#without-heartbeats).
- Heartbeats go on after the request. Cleanup that takes longer than the
  heartbeat timeout has to send some.
- `details` reach the workflow. `reason` doesn't: Temporal has no place for it.
- Raised when nobody asked, `temporal.Canceled` is an application failure of
  type `UnrequestedCancellation`, retried like any other. The server would
  refuse to record it as canceled.

| `cancel_reason()` | When | What raising `temporal.Canceled` does |
|---|---|---|
| `.Requested` | The workflow canceled the activity. Or it has closed, and a [command](#without-heartbeats) said so | The activity ends as canceled, if its workflow is still open |
| `.TimedOut` | The worker's own clock says that the attempt has timed out, without a heartbeat too. That is five seconds later than on the server, which goes first | Nothing. Whatever the activity answers is dropped |
| `.NotFound` | The server no longer knows the attempt: the workflow has closed, or it has timed out or was reset | Nothing, as above |
| `.WorkerShutdown` | The worker is shutting down, and its [grace period](#stopping-a-worker) is over | The attempt fails with the type `WorkerShutdown`, and is tried again. A [local activity](#stopping-a-worker) starts over |
| `.Paused`, `.Reset` | Somebody paused or reset the activity | The attempt fails with the type `ActivityPaused` or `ActivityReset`, and is tried again when it may |

The first reason stays. An activity that takes long can also ask
`Activity.is_worker_shutdown()`, which is true as soon as the worker begins to shut
down, before the grace period is over. It may save how far it got with a heartbeat
and raise `temporal.Canceled` right then, and the next worker goes on from there:

```blood
if temporal.Activity.is_worker_shutdown() {
    temporal.heartbeat(i)
    fail temporal.Canceled {}
}
```

### Without heartbeats

A server can tell a worker by itself that an activity is canceled. Temporal calls
that a worker command. The worker takes commands if the server has them, so an
activity that sends no heartbeats hears within a moment that the workflow
canceled it or has closed.

**This is off by default, in Temporal's server v1.33.0 and in ours.** Whoever runs
Temporal's has to turn on two settings:

```sh
temporal server start-dev \
  --dynamic-config-value frontend.WorkerCommandsEnabled=true \
  --dynamic-config-value system.enableCancelActivityWorkerCommand=true
```

With the first, the namespace says that it has commands, and the worker asks for
them. With the second, the server sends them. Our server has one option for both,
`--worker-commands`, and so has [`simulate`](TESTING.md#attempts-that-hang),
`worker_commands: true`.

Without this, a worker asks the namespace once and takes no commands, and an
activity has to send heartbeats to hear of anything but the time and a shutdown.

- A command can be lost, or come late. So an activity that runs for long and can
  stop should send heartbeats all the same.
- `cancel_reason()` is `.Requested` in both cases, since a command doesn't say why
  it was sent. A heartbeat tells an activity whose workflow has closed that it is
  `.NotFound`. The first reason stays.
- Pausing or resetting an activity sends no command, and neither does a timeout.
- An activity that [finishes later](#finishing-later) has left the worker, so
  whoever finishes it still has to send heartbeats to hear of a cancellation.

### Finishing later

An activity can return while its work goes on elsewhere: a person decides, or
another system calls back. It passes on what stands for it, and raises
`temporal.WillCompleteAsync`, which the operation lists in its `fails` row:

```blood
fn approve(order: str) -> str fails { ApprovalError, temporal.WillCompleteAsync } {
    Inbox.ask(order, temporal.Activity.info().task_token)
    fail temporal.WillCompleteAsync {}
}
```

The worker has a free slot again, and the workflow goes on waiting. Any program
with a client can then finish the activity:

```blood
let h = temporal.Client.get_async_activity_handle(.TaskToken(token))
if h.heartbeat("asked twice")?.cancel_requested { h.report_cancellation("asked twice")? }
else { h.complete("yes")? }
```

- `h.fail_with(ApprovalError.Refused.to_failure())?` fails the attempt. The
  retry policy says whether there is another, which runs the function again.
- A token stands for one attempt. `.ById { workflow_id, activity_id }` stands for
  the one that runs when the call arrives, and needs nothing but the
  `activity_id` in the activity's info. For an activity
  [without a workflow](#without-a-workflow), that is
  `.ByIdStandalone { activity_id }`.
- The timeouts still count, so set a `StartToClose` that is long enough. With a
  `heartbeat_timeout`, whoever finishes the activity has to send the heartbeats
  too. They are sent as they come.
- Heartbeats that the function recorded and the worker hadn't sent when it
  returned are dropped.
- Once the activity is over, calls fail with `NotFound`. They do between two
  attempts too, except `complete` by ID, which then ends the activity.
- `report_cancellation` fails with `InvalidArgument` if the workflow didn't ask it
  to stop.
- The type of the result isn't checked against the activity's.
- A [local activity](#local-activities) can't be finished later. It fails for
  good.

### Without a workflow

A client can start an activity by itself. For a single step that has to be
retried, that is less to write and to run than a workflow:

```blood
let h = temporal.Client.start_activity(Payments.activity_charge(), ("order-1", 500),
    id: "charge-order-1", task_queue: "payments", close_timeouts: .StartToClose(std.time.seconds(10)))?
let receipt = h.result()?
```

The activity and its worker are the same as for a workflow, and need no change.
The input is checked against the operation: a tuple for several arguments, and
`temporal.NoValue {}` for none.

`temporal.ActivityStartOptions` has the options of a workflow's activity, and
these:

| Option | |
|---|---|
| `id` | What the activity is called. Required. Use what it is about, such as an order |
| `task_queue` | Required, as no workflow has one to pass on |
| `id_conflict_policy` | While an activity with this ID is open, a start fails with `AlreadyExists`. `.UseExisting` returns a handle for that one |
| `id_reuse_policy` | Once it is over, the ID can be used again. `.AllowDuplicateFailedOnly` allows that unless it completed, and `.RejectDuplicate` never does |
| `retry_policy` | `.None`, the default, is the server's: again and again, with a growing wait |
| `start_delay` | A wait before the first attempt. The timeouts count from its end |
| `search_attributes`, `summary`, `static_details` | As for [a workflow](#clients). An activity has no memo |

An activity and a workflow may have the same ID.

The handle, a `temporal.ActivityExecutionHandle`, waits, asks and stops:

| Call | |
|---|---|
| `h.result()` | Waits for the end. Fails with `temporal.Canceled` if the activity stopped because it was asked to, and with `temporal.Failure` if it failed, ran out of time or was terminated |
| `h.describe()` | Its status, attempt, times and more. What can be large has to be asked for: `h.describe(include_outcome: true, include_last_failure: true)` |
| `h.cancel("not needed")` | Asks it to stop. If a worker has it, it hears of that [with a heartbeat](#stopping-when-asked). If none has, it is over at once |
| `h.terminate("stuck")` | Ends it at once. A worker that has it goes on until its next heartbeat, and its answer comes to nothing |

`result` raises a declared failure as a `temporal.Failure`, since a client's call
can't name the operation's failures. `ChargeError.from_failure(f)` gives it back as
it was declared.

Any program can get a handle by the ID, and find activities as it finds
[workflows](#finding-workflows):

```blood
let same = temporal.Client.get_activity_handle(Payments.activity_charge(), "charge-order-1")
for a in temporal.Client.list_activities("ActivityType = 'charge' AND ExecutionStatus = 'Failed'")? {
    std.Log.warn("${a.activity_id()} failed", [])
}
let open = temporal.Client.count_activities("ExecutionStatus = 'Running'")?.count
```

`scan_activities` is there for very many. Lists of workflows don't have these
activities. `start_activity_untyped` and `get_untyped_activity_handle` do without a
definition.

In the activity, `Activity.info()` has no `workflow_id`, `workflow_run_id` and
`workflow_type`. They are optional, as in the Rust SDK, and `activity_run_id` is
set instead.

**An idempotency key** has to be the same for each attempt, and another for
another charge. The IDs of a workflow's activities are numbers that begin again in
each run. An activity without a workflow has an ID of its own. So this key is right
for both:

```blood
let i = temporal.Activity.info()
let key = if i.workflow_run_id is .Some(run) { "$run/${i.activity_id}" } else { i.activity_id.clone() }
```

Don't put `activity_run_id` in it, unless a second start with the same ID is to
charge once more. [Tests](TESTING.md#activities-without-a-workflow) find both
mistakes.

The names are the Rust SDK's, but for the handle: `ActivityHandle` is what a
workflow has here. As in Rust, no handle can delete an activity. The request itself
can, as for [a workflow](#deleting-a-workflow):

```blood
temporal.Frontend.delete_activity_execution(temporal.api.workflowservice.v1.DeleteActivityExecutionRequest { activity_id: "charge-1" })?
```

### Local activities

A worker can run an activity itself, while it holds the workflow task that
calls it. That saves the way over the server and most of the events, so it
suits short calls, such as a lookup. Any activity will do. The derive writes
`execute_local_greet` and `start_local_greet` beside the other two:

```blood
let rate = Rates.execute_local_lookup("EUR", close_timeouts: .StartToClose(std.time.seconds(5)))?
```

`start_local_greet` returns the same handle as `start_greet`, so `wait_greet`,
`cancel`, `wait_any`, scopes and branches treat both alike. The activity is
registered as usual, on every worker that runs the workflow.

| Option of `LocalActivityOptions` | |
|---|---|
| `close_timeouts` | As above, and required |
| `schedule_to_start_timeout` | The longest wait for a free slot on the worker. Not retried |
| `activity_id` | As above |
| `retry` | The retry policy. The worker itself waits and tries again. It can also stop at `TemporalTimeout:StartToClose`, which the Rust SDK ignores here |
| `local_retry_threshold` | A longer wait than this, a minute by default, becomes a timer of the workflow |
| `cancellation` | As for other activities ([below](#cancellation)), but `Abandon` leaves the attempt running and `TryCancel` tells it to stop |
| `include_arguments_in_marker` | Whether history keeps the arguments, which it doesn't by default |
| `summary` | [As for other activities](#summaries) |

- History gets one event, a marker, once the activity has ended for good. If
  the worker is lost before that, another starts it over, from the first
  attempt. So a local activity has to be idempotent, more than others.
- If it takes longer than a workflow task may, the worker answers the task
  shortly before it times out and asks for another. That adds three events
  each time. The workflow sees a signal only when the next task comes, too. So
  what takes long is better an ordinary activity.
- `Activity.info().is_local` is true. Heartbeats do nothing: the worker knows
  whether the activity runs. `Activity.is_canceled()` is true once the
  workflow canceled it, its time is up, its workflow task is lost, or its
  worker [shuts down](#stopping-a-worker).
- A worker runs up to 100 at once
  (`WorkerOptions.max_outstanding_local_activities`).

## Workflows

A workflow is one main function, and optionally handlers for signals, queries
and updates that share its state.

Workflow code reaches the engine with `needs { temporal.Workflow }`, rather
than a context parameter as in Go and Rust. A helper that schedules
activities or waits on timers declares the same need, like any other Blood
dependency.

A new workflow should take one input, a struct if it has several values. Rust
requires this, and Python and .NET recommend it, because a struct can gain
fields compatibly and positional arguments can't. A workflow can also take
[several arguments](#several-arguments), or none.

### Without handlers

A function is enough, as in Go and TypeScript:

```blood
@derive(temporal.WorkflowFunction)
pub fn hello_world(name: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    Greetings.execute_greet(name, close_timeouts: .StartToClose(std.time.seconds(10)))?
}
```

The derive writes `hello_world_workflow`, a definition that clients start and
workers register. A function can't be passed as a value carrying its name,
and nothing else can share its name, so the definition has its own.

### For any type

One function can run every workflow type that the worker has no other for:

```blood
@derive(temporal.DynamicWorkflow)
pub fn anything(args: Vec<temporal.Payload>) -> temporal.Payload needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    let kind = temporal.Workflow.info().workflow_type
    let order = args[0].decode<str>()?
    temporal.Payload.encode("$kind of $order")
}

temporal.Worker.new("orders").register_workflow(ship_workflow).register_dynamic_workflow(anything_workflow)
```

This is Python's `@workflow.defn(dynamic=True)`. A registered workflow goes first,
in whatever order the two are registered, and a worker has at most one dynamic
workflow. Queries, metrics, logs and the server see the real type.

- `anything_workflow` has no name, so starting it doesn't compile. Clients start
  such workflows by name, with `Client.start_workflow_untyped` or a
  [definition by hand](#clients-without-the-workflows-code).
- `anything_workflow.named("Order")` is an ordinary definition whose input is
  the payloads: for tests, for `temporal.replay`, and to continue as new. Its
  result is read as JSON.
- It receives signals with [`recv`](#receiving-signals-in-order) and answers
  queries with [`answer`](#queries-without-a-handler). It has no other handlers,
  so it takes no updates.
- With worker versioning, its behavior is the worker's default.

```blood
simulate(mut tape, anything_workflow.named("Order"), [temporal.text("tea")])?
```

A mistyped name is then no longer an unknown type, whose task fails until a worker has
it. It runs here, so fail for the types that you don't expect.

### With handlers

A service lists the main function and the handlers, each marked with what it
is. A layer implements them, and `@derive(temporal.WorkflowWorker)` writes
`approval_workflow`, which names the workflow as `hello_world_workflow` does.
Clients need only the service, so the workflow can be in another program or
written in another language ([below](#clients-without-the-workflows-code)).

- `@temporal.run` marks the main function. There is exactly one. It can
  return nothing, and the workflow then completes with `null`.
- `@temporal.init` can mark what makes the [state](#where-the-state-starts)
  from the workflow's input.
- `@temporal.signal` marks a handler that returns nothing and can't fail. It
  catches its activities' failures itself, as in Rust, since no one is there
  to receive them. The compiler refuses one that lists a failure other than
  `temporal.Suspend`.
- `@temporal.query` marks one that reads the state and returns an answer. It
  can't change the state, wait or fail, which the compiler checks. If it
  starts an activity or a timer and drops the failure, the query fails. The
  workflow goes on.
- `@temporal.update` marks one that may change the state and returns an
  answer, or fails. What it fails with goes to the client, and the workflow
  goes on. See [Updates](#updates).
- `@temporal.validator(of: "add")` marks the validator of update `add`.

A handler takes the [state](#state) first, if it wants it, and then its
arguments. It should have at most one, for the same reason a workflow should. One
that can wait, for an activity or a timer, lists `temporal.Suspend` in its
`fails` row. This is the difference between `def` and `async def` in Python.

When a signal arrives while the main function waits, its handler runs before
the main function goes on. Handlers run in the order their signals came. If
the main function returns while a handler is still waiting, the handler is
dropped, as in the other SDKs. The main function can
[wait for it](#waiting-for-handlers).

A signal whose input can't be read fails the workflow task, as in Rust: the
workflow waits for a worker that can read it. A query whose input can't be
read fails by itself. A signal without a handler is kept, and the main
function or a handler can receive it with [`recv`](#receiving-signals-in-order).

### Several arguments

Programs in other SDKs have workflows and handlers with several arguments. To
write or call one, list them. Workflows, signals, queries, updates and validators
take up to six:

```blood
@derive(temporal.WorkflowFunction)
pub fn ship(item: str, count: u64) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Canceled } { .. }

@temporal.signal fn move_item(mut s: Cart, item: str, count: u64);
```

The functions that the derives write take the arguments one by one. Calls that
work for any definition take them as a tuple:

```blood
h.move_item("tea", 3)?
ship.execute_child("tea", 3, id: "ship-1")?
temporal.Client.start_workflow(ship_workflow, ("tea", 3), id: "ship-1", task_queue: "orders")?
```

- A tuple owns its values, so one that you only read needs a `.clone()`:
  `(item.clone(), 3)`.
- A workflow function without parameters is started with `temporal.NoValue {}`,
  like one with handlers that takes no input.
- `@temporal.init` and `@temporal.run` take the same arguments if both take
  some, and so do an update and its validator.
- A definition written by hand says how many arguments its tuple is, with
  `temporal.Args2` to `temporal.Args6`. `recv` then gives a tuple:

```blood
pub const moved: temporal.Signal<Shipping, (str, u64), temporal.Args2> = temporal.Signal { name: "moved" }

let (item, count) = temporal.Workflow.recv(moved)?
```

Don't leave out `temporal.Args2`. The tuple is then one argument, sent as the
JSON array `["tea",3]`, and for up to four elements the compiler accepts that.

As in Rust, several arguments have to arrive in exactly that number. Another
number counts as an input that can't be read: a workflow fails, a signal with a
handler fails the workflow task, `recv` skips it, and a query or an update fails.
With one parameter, further arguments are ignored. So adding a parameter breaks
runs that are open, while a new field with a default in a struct doesn't.

### Updates

```blood
@derive(Eq, Show, temporal.FailureType) pub enum CartError { Full { limit: u64 } }

@derive(temporal.WorkflowDefinition)
pub service CartWorkflow {
    @temporal.run    fn run(state: temporal.State<Cart>) -> str fails { temporal.Suspend, temporal.Canceled };
    @temporal.update fn add(mut s: Cart, item: str) -> u64;
    @temporal.validator(of: "add") fn check_add(s: Cart, item: str) fails { CartError };
}

pub layer CartWorkflow.Live: CartWorkflow needs { temporal.Workflow } {
    fn add(mut s: Cart, item: str) -> u64 { s.items.push(item.clone()); s.items.len() }
    fn check_add(s: Cart, item: str) fails { CartError } { if s.items.len() >= 3 { fail CartError.Full { limit: 3 } } }
    ...
}

let count = h.add("tea")?
```

The validator is optional. It takes the same arguments as its update and reads the
state, and it rejects the update by failing. A rejected update leaves nothing in
history. The compiler refuses a validator that changes the state, waits or
returns something. If one starts an activity or a timer and drops the failure,
the workflow task fails. A replay doesn't ask it again, so a stricter validator
doesn't break workflows that are open.

An accepted update is in history, and so is its result. Its handler can wait,
as a signal's can, if it lists `temporal.Suspend` and takes a
`temporal.State`. It can list `temporal.Failure`, `temporal.Canceled` and its own failure
enums. Any of them fails the update and not the workflow. What the handler
changed before it failed stays changed.

These follow the Rust SDK where the SDKs differ:

- In a workflow task, signals are handled before updates.
- All the updates of a task are validated, and handlers that can't wait run in
  their turn. Handlers that can wait start after that. So a validator doesn't
  see what such a handler of the same task changes.
- An update nobody handles is rejected. So is one whose input its validator
  can't read. Without a validator it is accepted, and then fails.
- If the workflow ends while a handler waits, the client's call fails with type
  `AcceptedUpdateCompletedWorkflow`. [Wait for the handlers](#waiting-for-handlers)
  if that matters.

### Waiting for handlers

`temporal.Workflow.all_handlers_finished()` says whether every signal and update
handler that has begun has finished, with what is around it. The main function
waits for that before it returns or continues as new:

```blood
state.wait_until { _ => temporal.Workflow.all_handlers_finished() }?
```

A handler that asks counts itself, so one that waits for this waits forever. An
update that its validator rejects never counts.

If a workflow ends in any way while handlers haven't finished, the worker logs a
warning that names them, once for updates and once for signals. The Rust SDK
doesn't, while those for Python, TypeScript and others do. If a handler may be left, say so in its mark:

```blood
@temporal.signal(unfinished_policy: .Abandon) fn tidy_up(state: temporal.State<Cart>) fails { temporal.Suspend };
```

It works for `@temporal.update` too, whose client then gets the failure above
without a warning. The default is `.WarnAndAbandon`.

### State

Handlers and the main function share a plain struct. Each operation takes it
first, in a form that says what it may do:

| Parameter | For | May |
|---|---|---|
| `s: S` | queries and validators | read |
| `mut s: S` | handlers that can't wait | read and change |
| `state: temporal.State<S>` | the main function, and handlers that can wait | use it between waits |

An operation that doesn't need the state leaves it out. Clients never pass
it: `h.approve("Bob")` is still the call. The service does show them the
state's type.

Code that can wait doesn't hold the struct itself, because others change it
during a wait. It goes through closures, like Rust's async handlers with
`ctx.state(|s| ..)`:

| Call | Does |
|---|---|
| `state.read { s => .. }` | gives what the closure returns |
| `state.update { mut s => .. }` | changes the state, and gives what the closure returns |
| `state.wait_until { s => .. }?` | waits until the closure is true |
| `state.wait_until_within(d) { s => .. }?` | the same, for at most `d`: `true` if it came true in time |

A closure can't wait. The compiler doesn't refuse it, so the workflow task
fails with a message that says so. What was true before a wait may not be
after it, so read the state again.

A condition can also look at `Workflow.now()`, as it is checked in every
workflow task. It must not change or start anything, which fails the task too.

`wait_until` can serve as a lock between handlers: wait until nobody has it,
then take it in an `update`. Nothing else runs in between.

`wait_until_within` starts a timer, and stops it once the condition is true.
If both come in the same workflow task, the condition wins, as in Go's
`AwaitWithTimeout`. Nothing warns you if you ignore what it returns.

### Where the state starts

From its fields' defaults, or from what `@temporal.init` makes of the
workflow's input:

```blood
@derive(temporal.WorkflowDefinition)
pub service CartWorkflow {
    @temporal.init   fn init(order: Order) -> Cart;
    @temporal.run    fn run(state: temporal.State<Cart>) -> str fails { temporal.Suspend, temporal.Canceled };
    @temporal.signal fn add(mut s: Cart, item: str);
}
```

This is Rust's `#[init]`, Python's `@workflow.init` and Java's
`@WorkflowInit`. It runs before anything else, so a signal that came with the
start (`Client.signal_with_start_workflow`), or an update that did, already finds
the input in the state. The fields then need no defaults. A state that has neither doesn't compile.

The workflow's input goes to `init`, to `run`, or to both, and is of one type.
`init` can't wait or fail, and one that starts something and drops the failure
fails the workflow task. It must not use the layer's `state`, which it has yet
to make: that stops the worker.

### The function that picks the layer

`approval` in the example has two jobs. A derive can't name a layer, so
something has to say which one runs. And its `needs` row lists only
`temporal.Workflow`, so a layer that reads the clock doesn't compile:

```
rejected service_wiring: cannot provide layer `ApprovalWorkflow.Live` in a non-entry function without holding its service
```

A plain workflow function is held to the same rule:

```
rejected service_wiring: this call needs `std.sys.Clock`, which the enclosing definition does not hold
```

The other SDKs check determinism at runtime or with an optional checker.
Providing the layer around the worker, as an activity's is, would lose this
check.

### Receiving signals in order

A workflow can also pull signals, as Go does with channels:

```blood
pub const bill.paid: temporal.Signal<bill.Workflow, Receipt> = temporal.Signal { name: "paid" }

let receipt = temporal.Workflow.recv(bill.paid)?
```

`recv` returns the next one in delivery order, or suspends until one arrives.
A signal whose value isn't a `Receipt` is skipped, as Go and Python do.
`bill.Workflow` is the marker type the derive writes for `bill`, so sending
`bill.paid` to a shipping workflow is a compile error. For a workflow with
handlers it is `ApprovalWorkflow.Workflow`.
`Workflow.recv_signal("paid")` is the untyped form. It returns the payloads, and
the signal's [headers](#headers).

### Queries without a handler

A workflow that is a plain function answers a query with
`temporal.Workflow.answer(bill.status) { _ => .. }`, for a `temporal.Query`
constant. It calls it again when the answer changes.

### What a workflow waits for

`temporal workflow stack`, and the stack trace in Temporal's UI, ask the
workflow the query `__stack_trace`. Other SDKs answer with the lines of code
that wait. Blood doesn't keep those, so the answer has one line for the main
function, each of its branches and each handler that hasn't ended:

```
order, branch 0: waits for activity pack (ID 1), scheduled at 2026-05-04T10:00:00Z
order, branch 1.0: waits for timer 2, which fires at 2026-05-04T10:00:30Z
update check (ID u): waits for a condition on the state
```

`branch 1.0` is the first branch in the second one.

### Memo

A memo is a set of named values that goes with a run, such as what to show for
it in a list. A client sets it at the start ([Clients](#clients)), and the
workflow can read and change it:

```blood
let owner = temporal.Workflow.memo().get<str>("owner")? ?? "nobody"
temporal.Workflow.upsert_memo([("stage", .Some(temporal.Payload.encode("paid"))), ("due", .None)])
```

`upsert_memo` sets the keys that have a value, takes away those with `.None`
and leaves the rest. It raises nothing, also in a canceled scope. The server
refuses a change without any key. A change of over 2 MiB, or one that makes
the memo larger than that, terminates the workflow.

A replay checks that the memo changed at this point, and not to what. A query
handler can read it but not change it.

### Search attributes

Search attributes are values that the server [finds workflows](#finding-workflows)
by. A struct says which ones a program uses:

```blood
@derive(temporal.SearchAttributes)
pub struct OrderFields {
    customer: Option<str> = .None
    amount: Option<i64> = .None
}
```

A field is `.None` if the workflow doesn't have the attribute. With `= .None` in
the struct, a value can leave out the fields that it doesn't set.

A namespace has to define an attribute before a workflow can have it. A client
does that once, for example when the program is deployed:

```blood
temporal.Client.add_search_attributes<OrderFields>()?
```

Then a start can set them, and so can the workflow:

```blood
let h = temporal.Client.start_workflow(order_workflow, "tea", id: "order-1", task_queue: "orders", search_attributes: OrderFields { customer: .Some("Ann"), amount: .Some(12) })?

// In the workflow
let fields = temporal.Workflow.search_attributes<OrderFields>()?
fields.amount = .Some(20)
temporal.Workflow.upsert_search_attributes(fields)

// In a client again
let customer = h.describe()?.search_attributes<OrderFields>()?.customer
```

`upsert_search_attributes` sends only what differs from what the run has. `.None`
takes an attribute away. One that isn't in the struct stays as it is, so two
parts of a program can each have a struct of their own. If nothing differs,
nothing is sent. So if you change what the code sets here, open runs need a
[patch](#changing-a-workflow), as when you add or remove an activity.

| Field | Type on the server |
|---|---|
| `Option<str>` | `Keyword`, found as a whole |
| `Option<str>` with `text: true` | `Text`, found by its words |
| `Option<Vec<str>>` | `KeywordList` |
| `Option<i64>`, `Option<f64>`, `Option<bool>` | `Int`, `Double`, `Bool` |
| `Option<std.time.Timestamp>` | `Datetime` |

An attribute has the field's name, unless a mark gives it another one:

```blood
@temporal.SearchAttributes(name: "PlacedAt") placed_at: Option<std.time.Timestamp> = .None
@temporal.SearchAttributes(text: true) note: Option<str> = .None
```

Reading fails with `temporal.Failure` if the attribute is of another type than the
field. An `f64` that isn't finite can't be sent, and fails as [other values that can't
be converted](#activities) do.

The attributes that every namespace has are read in the same way, through a struct
with their names. A client sees them all. A workflow sees those that it or its
start has set, and `TemporalChangeVersion`, which it can't change: `patched`
writes it.

A child gets only what its options say. The next run of a workflow that
continues as new gets all that this one has, unless the options say otherwise.
Both take the values from `to_encoded()`:

```blood
let receipt = send_letter.execute_child(letter, search_attributes: OrderFields { customer: .Some("Ann") }.to_encoded())?

fail temporal.Workflow.continue_as_new(order_workflow, next, search_attributes: fields.to_encoded())
```

`add_search_attributes` leaves alone what the namespace already defines with the
same type, and fails with `AlreadyExists` if the type is another one.
`temporal.Client.list_search_attributes()` gives what the namespace defines, as
`custom`, and what every namespace has, as `system`.
`temporal.Client.remove_search_attributes(["amount"])` removes attributes by
name. Then no workflow shows them any more, and those that set them fail their
tasks.

In a test, `with_search_attributes` [says what the namespace defines](TESTING.md#with-search-attributes).

### Current details

A workflow can say how far it has got, in a text that can have Markdown:

```blood
temporal.Workflow.set_current_details("Waiting for **Ann** to approve")
```

Temporal's UI and `temporal workflow metadata` get it with the query
`__temporal_workflow_metadata`. It isn't in the history, so it can only be seen
while a worker is there to answer. The answer has nothing else: the other SDKs
also list the workflow's handlers, and the Rust SDK doesn't.

`current_details()` gives what was set up to that point, or an empty string. As
with the memo, a query handler can read the details but not set them.

### Headers

Headers are named values that go with a call beside its input, such as a trace
ID or who is asking. The options of every call have them:

```blood
let headers = temporal.Headers.new()
headers.insert("user", "Ann")
let order = temporal.Client.start_workflow(order_workflow, 7, id: "order-7", task_queue: "orders", headers: headers.clone())?
order.handle.signal(OrderWorkflow.signals().pay, 100, headers: headers.clone())?
```

They are read where the call arrives:

```blood
let user = temporal.Workflow.headers().get<str>("user")? ?? "nobody"   // in a workflow or a handler
let user = temporal.Activity.headers().get<str>("user")? ?? "nobody"   // in an activity
```

| Sent with | In the options of | Read with |
|---|---|---|
| a start, also of a schedule's workflows | `StartWorkflowOptions` | `Workflow.headers` in the main function and in `@temporal.init` |
| a signal, from a client or a workflow | `SignalOptions` | `Workflow.headers` in its handler, or what `Workflow.recv_signal` returns |
| signal-with-start | `StartWorkflowOptions` | both of these |
| an update or a query | `UpdateOptions`, `QueryOptions` | `Workflow.headers` in its handler or validator |
| update-with-start | `UpdateWithStartWorkflowOptions`: `start_headers` and `update_headers` | the first as for a start, the second as for an update |
| an activity | `ActivityOptions`, `LocalActivityOptions` | `Activity.headers` |
| a child workflow | `ChildWorkflowOptions` | `Workflow.headers` in the child |
| the next run | `ContinueAsNewOptions` | `Workflow.headers` in that run |

A handler that waits still has the headers of its own call when it goes on.
Every attempt of an activity gets the same ones, and so does every run of a
workflow that is retried or reset. Nothing is passed on by itself: what a
workflow starts, and the run it continues as, get only the headers that they
are given.

A replay doesn't compare headers, so what is sent can change at any time. They
are in history as they are. A local activity's aren't, as no server has a part
in it.

### Summaries

A timer or an activity can say what it is for, in one line that Temporal's UI
shows beside it:

```blood
temporal.Workflow.sleep_with(duration: std.time.seconds(3600), summary: .Some("Time to change your mind"))?
Shop.execute_ship(order, close_timeouts: .StartToClose(std.time.seconds(60)), summary: .Some("Ship order 7"))?
```

`Workflow.start_timer_with` is the same for a timer that is waited for later.
A replay doesn't compare summaries, so they can be reworded at any time.

## Several things at once

To run one activity for each item, start them all and wait for each:
`Greetings.start_greet` and `Greetings.wait_greet`. To run several sequences
of steps side by side, use closures:

```blood
let receipts = temporal.all(orders) { order =>
    let _ = Shop.execute_charge(order, options())?
    Shop.execute_ship(order, options())?
}?

let (paid, packed) = temporal.both({ => pay(order)? }, { => pack(order)? })?
```

Branches can be nested, can fail with typed failures of their own, and run
while handlers do. If one fails, the rest still finish, and then the first
failure in item order is raised.

A branch can do what the code around it can: use the workflow's
[state](#state) and wait for it, receive a signal, and cancel what another
branch waits for. Here the first branch ships each parcel as soon as the second
has packed it:

```blood
let _ = temporal.both({ =>
    for n in 0..parcels {
        state.wait_until { s => s.packed > n }?
        Shop.execute_ship(n, options())?
    }
}, { =>
    for n in 0..parcels {
        Shop.execute_pack(n, options())?
        state.update { mut s => s.packed += 1 }
    }
})?
```

It can't continue the workflow as new. Do that after `temporal.all`.

Branches take turns, and each goes on until it has to wait. In what order is
fixed, as in the Rust SDK's `join_all`: handlers first, then the branches in
item order, and all of them again if one of them changed something. So nothing
else runs between two waits of a branch. If two branches wait for the same
signal, the first in item order gets it.

Share through the state, and not through a variable outside of the branches. A
branch runs again from its start after each wait
([What a wait does to your code](#what-a-wait-does-to-your-code)), and what it
did to such a variable isn't undone. A branch may push to a list outside of it
that is read only after `temporal.all`: that has each item once, in item order.

Blood doesn't accept `temporal.all { .. }` directly in a layer's
operation that returns `str`. It says "unsupported closure". Put the call in a
function of its own.

[concurrency.md](survey/concurrency.md) compares the SDKs.

## What a wait does to your code

The other SDKs pause a function at a wait. Blood can't, so ours leaves it: a
wait that has no result yet raises `temporal.Suspend`, and the workflow runs
again from its start when there is something new. Results it already has come
back at once ([DESIGN.md](DESIGN.md#how-a-workflow-runs)).

From that wait until the code leaves, nothing it does counts. Calls that start
something or wait raise `Suspend` again, no command is sent, and changes to
the state are thrown away. However the code leaves, by returning, failing or
suspending, it is still waiting. So these mean what they say:

```blood
defer    { let _ = Shop.execute_unlock(order, options())? }            // once, when the workflow really leaves
errdefer { let _ = Shop.execute_refund(order, options()) ?? "" }       // once, and only if it fails
```

Both kinds of cleanup may wait. `errdefer` can't use `?`, so a refund that
fails needs an answer there, and `?? ""` hides that it failed.

There are a few things to know:

**Give a default by catching the failure.** Name what you mean, and let
everything else through:

```blood
let n = Shop.execute_count(order, options()) catch { temporal.Failure { .. } => 1, _ => ? }
"${100 / n}"
```

`?? 0` catches everything, so also the wait and a cancel. With it, `n` is 0 each
time the code gets here before the count is known, which is at least once for
every run. The code goes on with that 0, and dividing by it stops the whole
worker, not only this workflow. The compiler doesn't refuse it, but any test
with `temporal.testing.simulate` meets it in its first run, and ends with
`blood trap: division_by_zero`. Keep `??` for an `errdefer`, which can't use `?`.

**A loop has to let a wait through.** This one catches every wait, so it never
leaves:

```blood
loop { if (Shop.execute_ship(order, options()) ?? "") != "" { break } }
```

The worker notices, fails that workflow's task with a message that says so,
and goes on with the others. The workflow makes no progress until a worker
with fixed code runs it. The loop can't be stopped from outside, so each one
keeps a thread. If one is still going when the worker stops, the program ends
with a trap (`stopped_with_workflows_that_never_end`). In a test, the test stops at once
instead (`a_loop_catches_every_wait`). A wait with `?` in the loop fixes it,
such as a sleep between tries.

**`dbg` prints from code that doesn't count**, so a line can appear several
times, or with a default in it. [`std.Log`](#logs) doesn't.

## Random numbers and IDs

Workflow code runs again from its start, and has to do the same each time. So
it draws random numbers and UUIDs from the run, with the names the Rust SDK
has:

```blood
@derive(temporal.WorkflowFunction)
pub fn raffle(entrants: Vec<str>) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    let winner = entrants[temporal.Workflow.random<u64>() % entrants.len()].clone()
    let ticket = temporal.Workflow.uuid4()
    Prizes.execute_send(winner, ticket, quick())?
    "$winner won with $ticket"
}
```

`random` gives an integer of 8 to 64 bits, or an `f32` or `f64` from 0 up to 1,
without 1. `uuid4` gives a UUID in lower case. Neither is fit for a password or
a key: whoever knows the run's ID and the code can work them out.

An added or removed draw changes those after it, which is a change to the
workflow like any other ([Changing a workflow](#changing-a-workflow)). A library
can keep its draws apart from the workflow's with a name of its own:

```blood
let jitter = temporal.Workflow.random_stream("example.com/retries")
let share = jitter.random<f64>()
```

The same name goes on where it was. Each handler and each branch of
`temporal.all` draws numbers of its own too, for `random` and for every name.

A new run draws other numbers, and so does a run that was reset, from that
point on. A query handler, a validator, a wait's condition and `@temporal.init`
can't draw. In a query that fails the query alone.

There are no side effects as in Go. The Rust SDK has none either: a local
activity does the same.

## What a workflow knows of itself

`temporal.Workflow.info()` says which run this is and how it was started:

```blood
let info = temporal.Workflow.info()
let key = "${info.workflow_id}/${info.original_execution_run_id}"
let caller = if info.parent is .Some(p) { p.workflow_id.clone() } else { "nobody" }
```

| | |
|---|---|
| `workflow_id`, `run_id`, `workflow_type`, `task_queue`, `temporal_namespace` | |
| `attempt` | 1 for the first try, by the workflow's own `retry_policy` |
| `first_execution_run_id`, `continued_from_run_id` | the first of the runs that continue each other, and the one before this |
| `original_execution_run_id` | the run this history began with |
| `start_time`, `execution_timeout`, `run_timeout`, `task_timeout`, `retry_policy`, `cron_schedule`, `priority` | |
| `parent`, `root` | for a child, the workflow that started it and the one at the top. `.None` otherwise |

After a reset, `run_id` is the new run's, also for the code before that point,
which runs again. So take `original_execution_run_id` for what goes to history,
like an ID or an activity's input.

What changes while the run goes on has functions of its own. They say what was
so when the current workflow task started, and say it again when the code runs
again:

- `history_length()` is how many events the history had, and `history_size()`
  how many bytes. The server counts the bytes. The Rust SDK doesn't have the
  second.
- `current_deployment_version()` is the [version](#versions) of the worker that
  ran this point of the code first, or `.None` if it didn't say one. In a query
  it is the one that answered the last workflow task. The Rust SDK differs in a
  replay: for a task whose worker said none, it gives the last one before that.
- `continue_as_new_suggested()` is under
  [Continuing as new](#continuing-as-new).

`is_replaying()` differs between those times. It is true while the code runs
again for a task that was answered before, in a query handler and in a
validator. `is_replaying_history_events()` leaves the last two out. They are for
what happens outside the workflow, such as a metric that should count once. A
workflow that acts on them breaks its replay. `std.log` needs neither.

## Changing a workflow

A run that is open when you deploy new code continues on it, against the history
that the old code made. If the new code would have done something else, the
workflow task fails, and the run waits until some code agrees again. A patch
lets each run keep the code it began with:

```blood
@derive(temporal.WorkflowFunction)
pub fn checkout(order: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    let _ = Shop.execute_charge(order, quick())?
    temporal.Workflow.sleep(std.time.seconds(60))?
    if temporal.Workflow.patched("check-address") { let _ = Shop.execute_check(order, quick())? }
    Shop.execute_ship(order, quick())?
}
```

`patched` is false for a run that passed this point before the change, and true
for every other. The first time it is true, it writes a marker to history, so
it stays true.

- **A run has one answer for each ID**, true or false, wherever and however often
  it asks: in a loop, a branch or a signal handler. To decide anew in each round
  of a loop, make the ID differ, such as `"check-$i"`.
- **A run that hasn't come to the call gets true**, however long ago it started.
  So the new code has to be right for a run that did everything before it the
  old way.
- **One change needs one ID.** With two, a run can get the old half of one and the
  new half of the other
  ([TESTING.md](TESTING.md#change-the-code-of-open-runs) has an example).
- **A later change needs an ID of its own**, since a run may already have an
  answer for the first.

When no run needs the old code, `deprecate_patch` replaces the `if`. It writes a
marker that code without the call can ignore:

```blood
temporal.Workflow.deprecate_patch("check-address")
let _ = Shop.execute_check(order, quick())?
```

Once no run has the first kind of marker, that call can go too. Each step is a
deployment of its own. Skipping one stops the runs that needed it.
`deprecate_patch` returns what `patched` would. False means that the run still
needs the old code.

Neither can be called in a query handler, which must not add to history. Ask in
the workflow, and keep the answer in the state.

Every patch of a run is also in its search attribute `TemporalChangeVersion`. This
query [finds](#finding-workflows) the open runs without any:

```
WorkflowType = "checkout" AND ExecutionStatus = "Running" AND TemporalChangeVersion IS NULL
```

These are the Rust SDK's patches, in name, behavior and history. That SDK's
experimental callback, which holds a new patch back during a rolling deployment,
isn't built. [versioning.md](survey/versioning.md) compares the SDKs.

## Child workflows

A workflow can run another as its child. It takes the same definitions as a
client does. A function that a derive writes for each workflow waits for the
result, and raises the failures that the child declares as themselves:

```blood
@derive(temporal.WorkflowFunction)
pub fn charge(order: str) -> str needs { temporal.Workflow } fails { ChargeError, temporal.Suspend, temporal.Failure } { ... }

@derive(temporal.WorkflowFunction)
pub fn checkout(order: str) -> str needs { temporal.Workflow } fails { temporal.ChildWorkflowStartError, temporal.Suspend, temporal.Failure, temporal.Canceled } {
    charge.execute_child(order, id: "charge-$order") catch {
        ChargeError.CardDeclined { code } => "declined: $code",
        ChargeError.PaymentsDown => "try later",
        _ => ?,
    }
}
```

A workflow with handlers has the same function: `ApprovalWorkflow.execute_child("Ann", ..)`.
If nothing about the child needs saying, pass `temporal.ChildWorkflowOptions {}`.

To do something else in the meantime, start it and keep the handle:

```blood
let child = temporal.Workflow.start_child_workflow(charge_workflow, order, id: "charge-$order", parent_close_policy: .Abandon)?
let timer = temporal.Workflow.start_timer(std.time.seconds(60))?
if temporal.Workflow.wait_any([child.handle, timer])? == 1 { child.cancel("too slow") }
let receipt = charge.child_result(child)?
```

`start_child_workflow` returns once the child has started. For a workflow with
handlers, it takes `approval_workflow`. `child.result()?` also gives the result,
but a failure the child declares is then a `temporal.Failure`, as it is for `temporal.Workflow.execute_child_workflow(charge_workflow, order, ..)`,
which does both steps for any definition.

Without a definition, `start_child_workflow_untyped("Ship", [payload], ..)` starts
a workflow by name, and its result is JSON.

The options are those of the other SDKs:

- `id`: without one, the child gets a UUID. It is the same each time the code
  runs again, and another one after a reset.
- `parent_close_policy`: what happens to the child when this workflow closes:
  `Terminate` (default), `Abandon` or `RequestCancel`. A child that this workflow
  starts in its last workflow task never runs, whatever the policy is. So wait for
  `start_child_workflow` before you end.
- `cancellation`: see [Cancellation](#cancellation).
- `task_queue`: this workflow's by default.
- `id_reuse_policy`, `execution_timeout`, `run_timeout`, `task_timeout`,
  `retry_policy`, `memo`, `static_summary` and `static_details`, as for a client.
  A child isn't retried unless it has a retry policy.
- `search_attributes`: `fields.to_encoded()`, see [Search attributes](#search-attributes).
  The child doesn't get its parent's.
- `priority`, as for a client. What isn't set is this workflow's.
- `cron_schedule`, as for a client. This workflow hears of the child's end only
  once no other run follows. So don't wait for the result, also not in
  `temporal.testing.simulate`, where such a wait fails with `WorkflowStuck`.

A child that doesn't start raises `temporal.ChildWorkflowStartError`:
`AlreadyStarted` if a workflow with its ID is running, and otherwise `Failed` with
the server's cause. Any other bad end is a `temporal.Failure`, whose `child` says
which child it was. That goes for one that somebody else canceled, too.
`temporal.Canceled` means that this workflow canceled it.

A start is compared with history by the child's ID and workflow type. An ID that
the engine made can't differ.

## Nexus operations

A workflow can have another team's service do something, without knowing whether
an activity, a workflow or something else does it there. The service can be in
another namespace. What both sides share is a service whose operations are Nexus
operations:

```blood
@derive(temporal.FailureType) pub enum PaymentError { Declined { code: str } }

@derive(temporal.NexusService)
pub service Payments {
    fn quote(order: str) -> u64 fails { PaymentError };
    fn charge(order: str) -> str fails { PaymentError };
}
```

A workflow calls one through an endpoint, a name under which the server knows a
namespace and a task queue (`temporal operator nexus endpoint create`):

```blood
Payments.execute_charge(order, endpoint: "payments", schedule_to_close_timeout: .Some(std.time.seconds(3600))) catch {
    PaymentError.Declined { code } => "declined: $code",
    _ => ?,
}
```

That waits for the result. To do something else in the meantime, start the
operation and keep the handle:

```blood
let charge = Payments.start_charge(order, endpoint: "payments")?
let timer = temporal.Workflow.start_timer(std.time.seconds(60))?
if temporal.Workflow.wait_any([charge.handle, timer])? == 1 { charge.cancel() }
let receipt = Payments.wait_charge(charge)?
```

`start_charge` returns once the handler has started the operation, or has done it.
An operation that goes on has an `operation_token` then, which is what the handler
calls it. If the operation fails before that, `start_charge` raises the failure.
`charge.result()` waits as well, like a child's handle. A declared failure then arrives as
a `temporal.Failure`.

An operation takes one argument or none, as Nexus carries one value. On the wire,
the service and its operations have the names that they have in the code.
`@temporal.NexusService(name: "...")` on either gives it another.

The options are the Rust SDK's:

- `endpoint`, which has to be given. If the server has none of this name, the
  workflow task fails.
- `schedule_to_close_timeout`: how long all of it may take. Without one, it may
  take as long as the workflow. The server calls the handler again and again until
  then, unless the handler says that this is no use.
- `schedule_to_start_timeout`: how long it may take until the handler has started
  it or done it.
- `start_to_close_timeout`: how long it may go on after that.
- `cancellation`: see [Cancellation](#cancellation).
- `headers`: names and values for the handler to read. No
  [payload codec](#payload-codecs) encodes them, and they stay in the workflow's
  history, so they are no place for secrets.

A failure that the operation declares arrives as itself. Any other bad end is a
`temporal.Failure`, whose `nexus_operation` says which operation it was. That goes
for one that somebody else canceled, too. If the handler couldn't do the call,
`nexus_operation.handler_error` is the kind of error that it gave, such as
`.NotFound`, or `.Other(word)` for a word that Nexus doesn't have. `temporal.Canceled` means that this workflow canceled it.

A call is compared with history by its service and operation. The endpoint can
change while workflows are open, as in the Rust SDK.

### Doing them

The handlers of a service are a layer, as activities are. An operation that is done
in a few seconds returns its result. One that takes longer is done by a workflow, and
returns a `temporal.NexusResult`:

```blood
@derive(temporal.NexusService)
pub service Payments {
    fn quote(order: str) -> u64 fails { PaymentError };
    fn charge(order: str) -> temporal.NexusResult<str> fails { PaymentError, temporal.Error };
}

pub layer Payments.Live: Payments needs { temporal.Nexus } {
    fn quote(order: str) -> u64 { 500 }
    fn charge(order: str) -> temporal.NexusResult<str> fails { temporal.Error } {
        temporal.Nexus.start_workflow(charge_workflow, order, id: "charge-$order")?
    }
}
```

The worker polls the task queue that the endpoint leads to. `Payments.Worker`, which
the derive writes, is provided beside the handlers:

```blood
provide { temporal.Host, temporal.Client.Live(options), Payments.Live, Payments.Worker } {
    temporal.Worker.new("payments")
        .register_nexus_service(Payments.nexus_service())
        .register_workflow(charge_workflow)
        .run()?
}
```

`temporal.Nexus.start_workflow` starts the workflow, through the worker's own client,
and returns `.Started`. However the workflow ends, the operation ends the same way, and
canceling the operation cancels the workflow. Choose the ID by what the operation is for,
and never the same for two operations, unless one workflow is to do both: then pass
`id_conflict_policy: .UseExisting`. The other options are those of a
client's start, in `temporal.NexusWorkflowOptions`. Without a `task_queue`, the workflow runs on the handler's own.

A handler that has the result already returns `.Done("receipt-7")`, and so can one in a
test. Callers see no difference: `Payments.execute_charge` gives them a `str` either way.
If the workflow returns nothing, write `temporal.NexusResult<temporal.NoValue>`. Callers
then get nothing.

If the server doesn't start the workflow, `start_workflow` fails with a
`temporal.Error`. Without a `catch`, the caller's server makes the call again or not, by
what went wrong. A handler can also answer something else:

```blood
fn charge(order: str) -> temporal.NexusResult<str> fails { temporal.Error } {
    temporal.Nexus.start_workflow(charge_workflow, order, id: "charge-$order") catch {
        temporal.Error { already_started: .Some(_), .. } => .Done("$order is being charged"),
        _ => ?,
    }
}
```

Call it in the handler itself, not in a task that the handler forks: the worker knows a
call by the task that does it. That goes for `temporal.Nexus.info()` too.

What a handler raises says what becomes of the operation:

| The handler raises | The operation |
|---|---|
| a failure that it declares | **fails at once**, and the caller gets that failure |
| `temporal.Canceled` | ends as canceled |
| `temporal.Failure` | goes on: the server calls the handler again, unless the failure is `non_retryable` |
| `temporal.HandlerError` | goes on or fails, by its kind |
| `temporal.Error` | goes on or fails, by its kind |

**The first row differs from activities**, where a declared failure is tried again
like any other. Nexus separates an operation that failed from a call that did, and a
declared failure means the first. To have the server try again, raise a
`temporal.Failure` or a `temporal.HandlerError` instead.

A `temporal.HandlerError` says why the call couldn't be done, in Nexus's words, such
as `.BadRequest` or `.Unavailable`. Its `is_retryable` overrides what the kind says.

A handler that calls Temporal itself can let a `temporal.Error` pass. It then counts as
`temporal.HandlerError.from_error(e)`:

```blood
fn hold(order: str) fails { temporal.Error } { stock.signal(hold, order)? }
```

Callers see neither of the two. They get a `temporal.Failure` whose
`nexus_operation.handler_error` says which kind it was.

- A handler has ten seconds at most, and less if a timeout of the operation is
  sooner. `temporal.Nexus.info().deadline` says when the server gives up. It then
  makes the call again, and the late answer is dropped.
- So each call can come twice. `temporal.Nexus.info().request_id` is the same each
  time. A workflow is started only once for it.
- `temporal.Nexus.info()` also has the caller's `headers`, the endpoint, and the
  names of the service and the operation. `info.header("trace")` finds a header
  however it is capitalized.
- Five polls for Nexus tasks wait at the server, and up to 100 calls are done at once.
  `nexus_task_poller_behavior` and `max_outstanding_nexus_tasks` change that, also for
  a worker with a tuner. A worker with no Nexus service makes no such polls.
- A worker that stops finishes the calls it has.
- It logs each call that failed, and each operation that did.

[Tests](TESTING.md#with-nexus-operations) run a workflow with its handlers, find a
handler that does its work twice, and need no endpoint.

### Operations that a client starts

A client can start an operation too, without a workflow that waits for it. The handlers
are the same:

```blood
let h = temporal.Client.start_nexus_operation(Payments.operation_charge(), "order-1", id: "charge-order-1", endpoint: "payments")?
let receipt = h.result()?
```

`@derive(temporal.NexusService)` writes `Payments.operation_charge()`. For a service of
another program, write `temporal.NexusOperationDef<str, str> { service_name: "Payments",
operation: "charge" }`.

The server keeps the operation by its ID until the namespace's retention is over. It
calls the handler again as it does for a workflow, so a program that stops loses
nothing: `temporal.Client.get_nexus_operation_handle(Payments.operation_charge(),
"charge-order-1")` finds the operation again.

| Call | What it does |
|---|---|
| `h.result()` | waits until it is over. Fails with `Canceled`, or with the `Failure` that ended it |
| `h.operation_token()` | waits until its handler has started it |
| `h.cancel(reason)` | asks its handler to cancel it, once that has started it |
| `h.terminate(reason)` | ends it at once. The handler isn't told |
| `h.describe()` | its status, calls, last failure and links, and on request its input and outcome |
| `temporal.Client.list_nexus_operations(query)`, `scan_nexus_operations`, `count_nexus_operations` | find operations, such as by `Endpoint = 'payments' AND ExecutionStatus = 'Running'`. They also know `Service`, `Operation`, `OperationId` and search attributes |

- The ID works as for [activities](#without-a-workflow): only one open
  operation has it, and `id_conflict_policy` and `id_reuse_policy` say what a second
  start does.
- The three timeouts are those of a workflow's operation, and none is set by default. An
  operation whose handler never answers is then tried until somebody ends it.
- A failure arrives as the handler raised it: `PaymentError.from_failure(f)` tells
  which. One of kind `NexusHandlerFailure` says that the handler couldn't be called.
- Terminating an operation leaves the workflow that does it running. To stop both,
  `cancel` it.

Temporal's command line, which has the same calls in `temporal nexus operation`, names
them experimental.

## Other workflows

A workflow can signal its child through the child's handle, and any other
workflow through a handle that it gets by ID:

```blood
child.signal(ApprovalWorkflow.signals().approve, "Bob")?

let stock = temporal.Workflow.get_external_workflow_handle(stock_workflow, "stock")
stock.signal(StockWorkflow.signals().reserve, order)?
stock.cancel("sold out")?
```

A handle is for whichever run is current, or for one run if it has a run ID. It
doesn't ask whether the workflow exists. `get_external_workflow_handle_untyped("stock")`
needs no definition, and its signals are `temporal.Signal<temporal.Untyped, T>`.

`signal` returns once the other workflow has the signal in its history, and
`cancel` once it has been asked to stop, not once it has stopped. If there is no
such workflow, both raise a `temporal.Failure` whose `kind` is
`ExternalWorkflowExecutionNotFound`. A signal to one that has closed raises that
too, and a cancel doesn't.

What has been sent can't be taken back, so a wait for it goes on when this
workflow is canceled. `cancel` works in cleanup, without
`temporal.Workflow.Detached`. `child.cancel(reason)` returns at once, and the
child's [cancellation type](#cancellation) says what a wait for the child does then.

## Continuing as new

A run's history can't grow forever, and a long one is slow to replay. So a
workflow that goes on for months ends its run now and then, and starts the
next with what it still needs to know. This is `workflow.ContinueAsNew` in Go
and `ctx.continue_as_new` in Rust:

```blood
@derive(temporal.WorkflowFunction)
pub fn collect(collected: u64) -> u64 needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    let total = collected
    while !temporal.Workflow.continue_as_new_suggested() {
        total += Bank.execute_collect(quick())?
        if total >= GOAL { return total }
        temporal.Workflow.sleep(std.time.seconds(86400))?
    }
    fail temporal.Workflow.continue_as_new(collect_workflow, total)
}
```

`Workflow.continue_as_new` takes a workflow and its input, both checked
against each other. The workflow can be another one.
[Several arguments](#several-arguments) are a tuple.

It returns what ends the run, so it needs `fail`, as it needs `return` in Go.
If the function returns its result instead, the workflow task fails with a
message that says so. Only the main function can end the run: a handler or a
branch of `temporal.all` that tries fails its workflow task.

`continue_as_new_suggested()` turns true when the server thinks the history is
getting long: at 4096 events, 4 MiB or 1800 updates.

`ContinueAsNewOptions` can change the task queue, timeouts, memo and search
attributes, and delay the next run:

| | If it isn't set |
|---|---|
| `task_queue`, `run_timeout`, `task_timeout`, `retry_policy` | as for this run |
| `memo` | what this run started with, without its own changes |
| `search_attributes` | what this run has at its end, with its own changes |
| `backoff_start_interval` | the next run starts at once, or a second after this one did |
| `initial_versioning_behavior` | on a [versioned worker](#versions), a pinned workflow stays on its version. `.AutoUpgrade` starts the next run on the current one, and `.UseRampingVersion` on the one that is being ramped up |

What happens to everything else is Temporal's doing:

- The workflow ID stays, and the run ID changes. A client that waits for the
  result gets that of the last run.
- A signal that arrives while the workflow continues as new isn't lost. The
  server refuses, and the workflow gets a new task with the signal. What the
  run has received by then is gone unless the input has it, also a signal
  that nothing has taken with `recv`.
- An update that the workflow hasn't accepted goes to the next run. One it has
  accepted and not finished fails, so [wait for the handlers](#waiting-for-handlers)
  first.
- A request to cancel is for one run. The next wait raises it, so a workflow
  that continues as new without another wait loses it.
- Timers and activities end with the run too. A running activity finds out at
  its next heartbeat, or from a [command](#without-heartbeats).
- The execution timeout counts all runs together, and the run timeout each of
  them.
- A [cron schedule](#clients) isn't passed on, so the next run is the last. The
  Rust SDK does the same.
- `defer` and `errdefer` both run.

## Failures

Retries work as in every Temporal SDK. A failed activity is retried under
its retry policy unless the failure is non-retryable: raised with the
non-retryable flag, or with a type listed in the policy's
`non_retryable_error_types`. The workflow sees the failure when retries run
out, or immediately if it is non-retryable.

What Blood adds is a typed failure on the workflow side. An operation
declares its failures as an enum:

```blood
@derive(Eq, Show, temporal.FailureType) pub enum ChargeError {
    CardDeclined { code: str }
    PaymentsDown
}

@derive(temporal.ActivityDefinitions)
pub service Billing {
    fn charge(inv: Invoice) -> Receipt fails { ChargeError };
}
```

A workflow catches them by name:

```blood
let receipt = Billing.execute_charge(inv, options) catch {
    ChargeError.CardDeclined { code } => ...,
    ChargeError.PaymentsDown => ...,
    _ => ?,
}
```

On the wire, `CardDeclined` is an ApplicationFailure of type `CardDeclined`,
the bare variant name, whose details hold one payload per field. Java,
Python and the other SDKs read and write that form, so either side can be in
another language. The message is the variant's `message` field if it has
one, and otherwise the variant's name. `@derive(temporal.FailureType)`
writes the conversions both ways. It refuses variants named like Temporal's
own failures (`TimeoutFailure`, `CanceledFailure`), and an operation can't
declare two enums that share a variant name.

Declared failures are retried like any other. To stop at one, list its type
in the retry policy: `non_retryable_error_types: ["CardDeclined"]`.

Failures the activity didn't declare arrive as `temporal.Failure`: timeouts,
cancellation, an unknown activity type, a failure type from a worker running
different code, or a declared type whose details don't decode. The compiler
requires the workflow to handle them or pass them on. An operation may also
list `temporal.Failure` in its row, to raise one itself.

A workflow can declare failure enums too. One it raises and doesn't catch
fails the workflow as an ApplicationFailure with that type and details.

With `fails { ChargeError, temporal.Suspend, temporal.Failure }`, a workflow
can also let an activity's failure through. As in the other SDKs, it then
fails with an ActivityFailure that says which activity it was and why it
wasn't retried, with the original failure as its cause.

`temporal.Failure` puts the two together: `kind`, `message` and `details` are
the original's, and `activity` says which activity it was. It is `.None` for a
failure the workflow raised itself. In the same way, `child` says which child
workflow failed.

A declared failure is a plain value, so it can't carry that. When a workflow
ends with one, the engine takes it to be an activity's if an activity gave the
workflow an equal one. So a workflow that catches an activity's failure and
raises a new, identical one is recorded as passing it on.

A failure can say more than what it is. The functions work on a declared one too,
once `to_failure()` has made it a `temporal.Failure`, which the operation then has
to list in its `fails` row:

```blood
fail BankError.Busy.to_failure().with_next_retry_delay(std.time.seconds(30))
fail temporal.Failure.application("no receipt").with_cause(why)
```

- `next_retry_delay` is how long to wait before the next attempt. It counts before
  the retry policy's own wait, also where that has a longest one. The policy still
  says whether there is a next attempt. In the workflow, the first of these is
  still a `BankError.Busy`. For a workflow with a retry policy it works too.
- `cause` is the failure that brought this one about, and may have one itself:
  `if e.cause is .Some(why) { why.get().message }`. For an activity that timed out,
  it is what its last attempt failed with.
- `stack_trace` is what the SDK that raised it says of where that was. Blood can't
  tell where in the code a failure is raised, so ours have none. To show one's own
  text there, set the field.

What a failure had that `temporal.Failure` doesn't, such as which timeout it was,
stays with it when it is passed on or made a cause, unless it is changed.

To change every failure that a program sends or gets, whatever raised it, use
[a codec](#payload-codecs). The other SDKs have a failure converter for that. To
change how one type is sent, implement `temporal.FailureType` for it by hand
instead of deriving it.

Blood doesn't allow a type parameter in a `fails` row, so only the derived
per-activity functions are typed. The generic `temporal.execute_activity`,
for an `ActivityDef` written by hand, fails with `temporal.Failure`.

## Cancellation

A client asks a workflow to stop with `h.cancel("changed my mind")?`. From
then on every wait in the workflow raises `temporal.Canceled`: a sleep, an
activity, a signal or a state. So does starting an activity or a timer. If the
workflow lets it through, it closes as Canceled, and the client's `h.result()`
raises `temporal.Canceled` too. A workflow that waits lists it:

```blood
@derive(temporal.WorkflowFunction)
pub fn fulfill(order: str) -> str needs { temporal.Workflow } fails { ShipError, temporal.Suspend, temporal.Failure, temporal.Canceled } {
    let _ = Shop.execute_charge(order, quick())?
    Shop.execute_ship(order, stoppable()) catch {
        temporal.Canceled { reason, details } => {
            provide { temporal.Workflow.Detached } { let _ = Shop.execute_refund(order, quick())? }
            fail temporal.Canceled { reason: reason.clone(), details: details.clone() }
        },
        _ => ?,
    }
}
```

An `errdefer` does the same for every failure after it, a cancel included. It
can't fail itself, so what it runs needs a default:

```blood
errdefer { provide { temporal.Workflow.Detached } { let _ = Shop.execute_refund(order, quick()) ?? "" } }
let _ = Shop.execute_charge(order, quick())?
Shop.execute_ship(order, stoppable())?
```

Write it before the step that it undoes. A charge can fail for the workflow and
still have taken the money, if its worker crashed before it could say so. So the
refund also runs for an order that was never charged, and has to accept that. A
charge that hung can even finish after the refund. The refund should leave a
mark for the order, and the charge do nothing if it finds one.

- It is a failure of its own. Code that handles a failed activity by catching
  `temporal.Failure` can't swallow a cancellation by accident. A `??` or a
  `_ =>` that returns a value does swallow it, until the next wait.
- It lasts. Every later wait raises it again, so cleanup that waits goes in
  `provide { temporal.Workflow.Detached }`, which nothing cancels.
- What has already ended keeps its result, also when it ended in the same
  workflow task as the cancel. So an order that has shipped isn't refunded.
- A workflow closes as Canceled only if a client asked. Raised without that,
  `temporal.Canceled` fails the workflow.

`cancellation` in an activity's options says what a cancel does to it:

| | Asks the activity to stop | The workflow |
|---|---|---|
| `TryCancel` (default) | yes | goes on at once |
| `WaitCompleted` | yes | waits to see how the activity ends |
| `Abandon` | no | goes on at once |

For a child workflow it is one of these:

| | Asks the child to stop | The workflow |
|---|---|---|
| `WaitCancellationCompleted` (default) | yes | waits to see how the child ends |
| `WaitCancellationRequested` | yes | goes on once the server has passed that on |
| `TryCancel` | yes | goes on at once |
| `Abandon` | no | goes on at once |

A child that finishes all the same gives its result.

A Nexus operation has the same four, with its handler in place of the child. With
`WaitCancellationRequested`, the workflow goes on once the handler has heard of it.
If the handler can't cancel the operation, the wait fails. The handler is only asked
once the operation has started.

With `TryCancel`, a workflow that lets the cancel through closes in the same
workflow task. Temporal passes nothing on for a workflow that has closed, so
only the `parent_close_policy` reaches the child. With `Abandon` there, the
child is never asked to stop.

`stoppable()` in the example uses `WaitCompleted`. With the default, it could
refund an order that ships anyway. An activity finds out from its
heartbeats, so one that doesn't send any never does.

A workflow can also cancel part of its own work. `cancel` on a handle stops
one timer, activity, child workflow or Nexus operation:

```blood
let ship = Shop.start_ship(order, quick())?
temporal.Workflow.sleep(std.time.seconds(3600))?
ship.cancel()
```

A scope stops everything that was started in it, and in scopes made inside it:

```blood
let quotes = temporal.CancellationScope.new()
let (a, b) = provide { temporal.Workflow.In(quotes) } { (Shop.start_quote("a", quick())?, Shop.start_quote("b", quick())?) }
let first = temporal.Workflow.wait_any([a.handle, b.handle])?
quotes.cancel("one is enough")
```

Canceling what has ended does nothing. What is canceled in the workflow task
that started it is never sent to the server, as in the other SDKs.

A handler that is waiting gets `temporal.Canceled` as well, as in Rust. A
signal handler has to catch it, like any other failure:

```blood
fn item(name: str) fails { temporal.Suspend } {
    let price = Shop.execute_price(name, quick()) catch {
        temporal.Failure { .. } => return,
        temporal.Canceled { .. } => return,
        _ => ?,
    }
    state.update { mut t => t.owed += price; t.items += 1 }
}
```

An update handler can let it through, which fails the update. Neither closes
the workflow. Only the main function does, so its cleanup always gets to
finish.

[cancellation.md](survey/cancellation.md) compares the SDKs and explains the
choices.

## Workers

A worker has a task queue and the workflows, activities and [Nexus
services](#doing-them) registered on it, as in every SDK:

```blood
temporal.Worker.new("approvals")
    .register_workflow(approval_workflow)
    .register_workflow(hello_world_workflow)
    .register_activity(Greetings.activity_greet())
    .run()?
```

`register_activities(Greetings.activities())` registers all of a service's.

Registering says what to serve and under what name. The activities' layers
are still provided around the worker, because they can need the network, a
database or the clock. `run` fails before it polls if a name is registered
twice, or if nothing provides a registered activity:

```
workflow hello_world is registered twice
activity greet is registered, but nothing provided runs samples.Greetings.greet: provide its service's Worker layer
```

An `External` workflow has no code here, so registering one doesn't compile.

As in Rust and Python, a worker polls only for what is registered on it. One
with workflows alone leaves activity tasks to other workers, and one with
nothing registered doesn't start.

`run` works until the program is stopped with Ctrl-C or SIGTERM. The worker then
takes no more tasks, finishes those it has, and returns. A second signal ends
the program at once. Call `run` before the program starts tasks of its own, and
not from one: a thread that runs already would still be ended by the signal, and
the program with it. `run` checks this, and fails with an error.

A program that has other work, or several workers, decides itself when they
stop. `run_until` takes a token to cancel:

```blood
scope {
    let stop = std.tasks.scope_token()
    let orders = fork { temporal.Worker.new("orders").register_workflow(order_workflow).run_until(stop)? }
    let letters = fork { temporal.Worker.new("letters").register_activities(Letters.activities()).run_until(stop)? }
    ..
    stop.cancel()
    orders.join()?
    letters.join()?
}
```

In a program, `temporal.Host` provides what the worker and the client need from
the computer: the network, the clock, threads and a logger. It has
`temporal.Worker.Live`, which a test provides by itself. Each service adds its
own two layers, in any order:

```blood
provide { temporal.Host, Greetings.Live, Greetings.Worker, Letters.Live, Letters.Worker } {
```

Tests that run activities without a worker, such as
`temporal.testing.execute_locally`, provide the same layers and register
nothing. They fail at once if a workflow calls an activity nobody provides,
as Go's test environment does, where a worker would retry it.

### How many polls

A worker keeps five polls for workflow tasks waiting at the server, and five
for activities. Each brings one task at a time, so with a server that takes long to
answer, they limit how much a busy worker gets to do. More of them cost threads
and connections, also while there is nothing to do. The server can say how many it
takes:

```blood
let polls: temporal.PollerBehavior = .Autoscaling { minimum: 1, maximum: 50, initial: 5 }
worker.run(workflow_task_poller_behavior: polls, activity_task_poller_behavior: polls)?
```

- The worker begins with `initial` polls. While tasks wait at the server there are
  more, up to `maximum`, and when polls wait for tasks there are fewer, down to
  `minimum`.
- For workflow tasks the numbers count twice, as in Rust: once for the task queue,
  and once for the worker's own queue, where the next tasks of the workflows come
  that it keeps in memory. With `max_cached_workflows: 0` there is only the first.
- A poll also needs room for the task that it may bring, so the
  [limits on tasks](#how-many-tasks-at-once) are limits on polls too. While a tuner
  finds the machine full, there are fewer.
- Each poll takes a thread, of which a process has about 250
  ([DESIGN.md](DESIGN.md#threads)). Keep `maximum` well below that.
- `.SimpleMaximum(n)` has the same number of polls all the time. For workflow tasks
  both queues share it.

### How many tasks at once

A worker runs up to 100 workflow tasks, 100 activities and 100 local activities at
once. `max_outstanding_workflow_tasks`, `max_concurrent_activities` and
`max_outstanding_local_activities` change that. If you can't say how many the
machine can take, let the worker find out:

```blood
worker.run(tuner: .Some(temporal.ResourceBasedTuner { target_memory_usage: 0.8, target_cpu_usage: 0.9 }))?
```

It then takes more tasks while memory and processors are used less than that, and
no more once they are used as much. What already runs goes on. Each kind of task can have
its own rules, or a fixed number:

```blood
worker.run(
    tuner: .Some(temporal.ResourceBasedTuner {
        target_memory_usage: 0.8
        target_cpu_usage: 0.9
        workflow_task_slots: .FixedSize(50)
        activity_task_slots: .ResourceBased { minimum: .Some(2), maximum: .Some(60), ramp_throttle: .Some(std.time.millis(200)) }
    }),
    activity_task_poller_behavior: .Autoscaling { minimum: 1, maximum: 20, initial: 5 },
)?
```

| | Workflow tasks | Activities, local ones too | |
|---|---|---|---|
| `minimum` | 2 | 1 | So many run however busy the machine is |
| `maximum` | none | none | Never more than this |
| `ramp_throttle` | 10 ms | 50 ms | The wait before one more is taken, so that the last one's load can show |

- **Many short activities need a shorter `ramp_throttle`.** With 50 ms a worker takes
  at most 20 activities a second beyond the minimum, as in Rust. If they take a
  tenth of a second or less, set it to 0 or use a fixed number.
- A long throttle is for activities that take much memory, but not at once. Until it
  shows, the worker takes more of them.
- **There is a third limit: threads.** A process has about 250, and an activity takes
  two. A tuner takes no task that would have none
  ([DESIGN.md](DESIGN.md#slots-by-the-machines-load)). It only counts its own
  worker's, so with several workers in a process give each a `maximum`.
- Which one decides depends on the activities. On a machine with 4 processors and
  16 GB, activities of 10 seconds that hold 200 MB each stopped at 58 at once, by
  memory. Those that only wait stopped at 114, by threads. Processors rarely decide,
  since Blood runs only as many tasks at a time as there are processors, and
  the others wait for their turn.
- In a container with limits, memory and processors are those of the container. A
  limit that is set elsewhere isn't seen, such as `MemoryMax` of a systemd service.
  Then choose the target so that it stays below that limit.
- **The target for memory isn't a hard limit.** Activities that were just taken can
  still grow, and those that run aren't stopped. So leave room above it, and more if
  yours take their memory late.
- A poll that waits has its place already. So up to as many activities as there are
  polls, five, may still come after the machine has got full.
- With a tuner the three fixed limits aren't used. The worker doesn't start if one
  of them is set too, and says what to write in the tuner.
- **It needs `temporal.Host`, on Linux.** Nothing else reads the machine, so without
  it the worker doesn't start, unless each kind has a `FixedSize`.
- The metrics `temporal_resource_slots_mem_usage` and
  `temporal_resource_slots_cpu_usage` say what the tuner sees, in percent.

### Stopping a worker

A worker that is told to stop tells the server, which gives it no more tasks. It
then waits for those it has. Activities may take long, so give them a limit:

```blood
worker.run(graceful_shutdown_period: .Some(std.time.seconds(20)))?
```

- Activities that still run after that are [told to stop](#stopping-when-asked). They
  fail with the type `WorkerShutdown`, and another worker tries them again.
- Without the option they are never told, as in Rust, and the worker waits for as
  long as they take.
- An activity that doesn't ask keeps the worker from stopping. The worker logs
  which ones it waits for, after ten seconds and then every minute.
- Local activities are told too. One that raises `temporal.Canceled` for that
  leaves nothing in history, and doesn't use up an attempt: the next worker
  starts it over, from the first attempt. So does one that still waits for a
  slot or for its next attempt then. A result is recorded, and so is a failure
  that isn't tried again. Once none runs any more, the worker answers the
  workflow task, so the next worker needn't wait for a timeout. Rust's worker
  tells them nothing, and only waits for them.
- Whoever stops the program often kills it after a while. Kubernetes does after 30
  seconds unless told otherwise. Choose a shorter period, so that activities have
  time to stop and the answers to get out.

### Seeing the workers

A worker tells the server about itself every minute, so the `temporal` CLI can
say which ones are connected:

```sh
temporal worker list
temporal worker list --query "TaskQueue = 'orders' AND Status = 'Running'"
temporal worker describe --worker-instance-key <key from the list>
```

`describe` shows how many slots are in use and polls are waiting, how many tasks
were done and failed, how many histories are kept, and how busy the computer is.
Temporal calls this worker heartbeats. They have nothing to do with those of an
activity. Temporal's server v1.33.0 takes them, and so does ours. A worker asks the
namespace, and sends none to a server that doesn't.

Two of the client's options are about this:

```blood
provide { temporal.Host, temporal.Client.Live(target: "temporal:7233", worker_heartbeat_interval: .Some(std.time.seconds(10)), disable_environment_info: true), .. } {
```

| Option | Default | |
|---|---|---|
| `worker_heartbeat_interval` | 60 s | From 1 s to 60 s. `.None` sends none |
| `disable_environment_info` | `false` | Leaves out the operating system, the processor and where the program runs, such as Kubernetes or AWS Lambda |

- All workers of a client share one call, however many there are.
- A worker that stops is listed as `ShuttingDown`. The server forgets a worker
  that it hasn't heard of for five minutes, so one that stopped or crashed stays
  in the list that long.
- A heartbeat that fails is logged, and the worker goes on as if nothing had
  happened. The next one has what it would have said.
- **A program without `temporal.Host` sends heartbeats that say nothing about the
  computer**: no name, process ID, memory, processor or environment. It is
  `temporal.Host` that reads them. Memory and processor are read on Linux only.
  In a container with limits, they are shares of those limits.

### When a worker crashes

A trap, such as an index out of bounds or a failed `assert`, ends a Blood
program at once. No code can catch it, and `defer` doesn't run. Everything the
worker had in progress is lost, and the server only notices when it times out.
If a workflow's own code traps, every worker that takes the workflow ends too.

There are two ways to go on after a trap. Both are off unless you ask for them, and
a program can use both:

| | `temporal.runners.Forked` | `temporal.with_restarts` |
|---|---|---|
| **Use it if** | one workflow must not get in the way of the others | activities may trap, or the system may end the worker |
| **Helps if** | a workflow, a handler, a validator or a query traps or never ends | anything on the worker traps |
| **What is lost** | only that workflow task, update or query | the worker, with an attempt of each activity it ran |
| **How** | workflow code runs in processes of its own | the whole worker does, and a new one is started |
| **Costs** | [0.2 to 1.4 ms](DESIGN.md#workflow-code-in-runners) for each workflow task, and memory | nothing until there is a crash |
| **Needs** | the package `temporal.runners`, with `allow_ffi: true` | a directory to write to |

Without either, use a supervisor that starts the program again.

#### Workflow code in processes of its own

```blood
pub fn main() {
    provide { temporal.Host, temporal.runners.Forked } {
        // The client and the worker, as before.
    }
}
```

The layer is in a package of its own, as it calls C functions to fork processes. Add
that package to the `deps` of your `package.blood`, and allow it to do so:

```blood
Dep { name: "temporal.runners", source: .Git { url: "https://github.com/bravehager/temporal-blood", branch: "main", path: "pkg/temporal/runners" }, allow_ffi: true, caps: [.Clock, .Env, .Fs, .Net, .Process, .Random, .Scheduler, .Stdio] }
```

If `allow_ffi` is missing, `blood pkg lock` says "direct dependency 'temporal.runners'
requires allow_ffi: true". Nobody else has to allow anything: `temporal` itself calls no C
functions. Provide the layer in the body of `main` itself, as only `main` may do that.

`Worker.run` then starts a few processes, the runners, which run the code of
workflows for it. Activities, local ones too, stay in the worker. If code traps, its
runner ends, and the next is there in less than a millisecond:

- **In a workflow, or in a signal's or update's handler:** the workflow task fails, as in
  the Rust SDK. The workflow stays open, the server tries the task again, and it
  goes on once a worker has code that is put right. The failure says what kind of trap
  it was, and the function, the file and the line. Numbers that Blood adds, such as
  an index, are only in the worker's log.
- **In an update's validator:** the update is rejected.
- **In a query:** the query fails.

What else came with the same workflow task goes on as if nothing had happened.

A workflow may compute for two seconds for one workflow task. Then its runner is
ended too, and the task fails. The time that it waits for the processor doesn't
count. The Rust SDK has no such limit. In Go it is one second and in Python two.

**What to know:**

- Call `run` before the program starts tasks, and before it provides a layer that has a
  thread of its own. A program can't be copied once it has threads, so `run` fails
  then, and says so. `run_until` works too, if it comes first.
- Files, connections and a logger that are open before `run` are safe: each
  runner closes its copies, which does nothing to the worker's.
- There are as many runners as processors, or `max_outstanding_workflow_tasks` if that is
  less. They keep [histories](DESIGN.md#kept-histories) as the worker does, so with many
  open workflows both together take up to twice as much memory.
- The runners stop with the worker, also if that is killed.
- It is for one worker in a program at a time.
- Should something end the processes that start the runners, `run` fails once none is
  left, rather than run the code in the worker.
- This was tried on Linux only. On macOS, copying a program is risky if the system's
  own libraries have started threads, and nobody has tested it.

#### Starting a worker again

`temporal.with_restarts` runs the worker in a process of its own, and starts a
new one if it crashes:

```blood
pub fn main() -> u8 {
    provide { temporal.Host } {
        temporal.with_restarts() {
            provide { Greetings.Live, Greetings.Worker } {
                // The client and the worker, as before.
            }
        }
    }
}
```

**Code before the block runs twice**, once in each process, because the second
runs the program from its start. So put everything into the block. The first
process, the parent, runs none of it, and opens none of your connections. The
block has to start its worker with `run`: `run_until` is refused.

After a crash, the parent:

- **Fails the tasks that were lost,** so that the server gives them out again
  without waiting for a timeout. The failure has the type `WorkerCrashed`, and
  says where the code trapped. The parent has no [payload codec](#payload-codecs),
  so this is in plain text: the kind of trap, the function, the file and the line,
  and the type of the activity. Numbers that Blood adds, such as an index, are only
  in the program's own log.
- **Starts the next worker** after a second. The wait doubles with each crash, up to
  five minutes, until a worker has run for a minute.
- **Sets a workflow aside** whose task was in progress in two crashes. No worker of
  this program runs it any more, so the others can go on. With
  `temporal.runners.Forked` only a workflow whose local activities ran on the worker can be
  the cause, so the others are never set aside.

To have both, provide the runners around it:

```blood
provide { temporal.Host, temporal.runners.Forked } { temporal.with_restarts() { .. } }
```

A signal that nobody sent through the parent is a crash too, as when the system
ends the worker because memory runs out. Any other exit code is the program's
own, and ends it.

**Releasing a workflow.** The parent logs which workflow it set aside and why, and
the worker logs it again each time it is offered one of its tasks. Fix the code
first. Then:

- Start the program anew, for example with the new version. That releases every
  workflow, as the list is only in the parent's memory.
- Or release one alone. `temporal workflow show` lists its history. Give the ID of
  the last `WorkflowTaskFailed` or `WorkflowTaskTimedOut` to
  `temporal workflow reset --event-id`. That starts a new run, which the parent
  doesn't know. Don't use `--type LastWorkflowTask`: it goes further back, and
  activities that had finished run again.

A workflow can be set aside by chance, because it was in progress each time
another one crashed. The log shows that if several are set aside at once, or if
the trap is in the code of another workflow. Only a person can tell.

**What this can't save:**

- Every activity that ran on the worker loses an attempt, not only the one that
  crashed. It may have done its work, so activities have to be safe to run twice, as
  always. If its retry policy lists `TemporalTimeout:StartToClose` or
  `TemporalTimeout:Heartbeat`, it isn't tried again after a crash either.
- An activity on its last attempt fails with `WorkerCrashed`, not with a timeout.
- Heartbeat details that weren't sent yet are lost, and local activities of the
  workflow task run again.
- A task that was on its way to the worker has to time out. So has a workflow task
  after its first attempt.
- If the parent is killed, nothing is reported or started again. The worker notices,
  finishes its tasks and stops.
- A program with several workers can't use this yet. The block needs `run`, which
  runs one, and `run_until` fails there with an error that says so.
- Each program has its own list. With ten copies of it, a workflow can crash each
  of them twice.

The parent needs a directory to write to, `/tmp` or what `TMPDIR` says, and doesn't
start without one. Its file has the server's address and the IDs of workflows, but no arguments and no
secrets. Only the user that runs the program can read it, and it is removed when the
program ends, unless that is killed. The worker
reads nothing from stdin, and takes no first tasks with
`enable_eager_workflow_start`. This was tried on Linux. It should work on macOS, but
nobody has tested it there.

### Code that doesn't fit its history

A workflow whose code was changed in a way that
[its history contradicts](#changing-a-workflow) fails its workflow task. It stays
open, and goes on once a worker has code that fits. To have such workflows fail
instead, say so for all or for some:

```blood
worker.run(workflow_failure_errors: [.Nondeterminism])?
worker.run(workflow_types_to_failure_errors: [("order", [.Nondeterminism])])?
```

A failed workflow can't go on, so this suits those that are easily started again.

### Logs

Workflows and activities log with Blood's `std.Log`:

```blood
@derive(temporal.WorkflowFunction)
pub fn order(id: str) -> str needs { temporal.Workflow, std.Log } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    std.Log.info("received", [.Str("order", id)])
    Shop.execute_charge(id, options())?
}
```

`temporal.Host` writes that to stderr, from the level `Info` up. For another
level, format or place, provide a logger of your own inside it. Blood's `log`
package has some, and any other layer of `std.Log` will do. `temporal.Activity.Logs`
comes after it:

```blood
provide { temporal.Host } {
    provide { std.Log.Null, log.Stderr(log.Stderr.Config { min_level: .Debug }), temporal.Activity.Logs, Shop.Live, Shop.Worker } {
```

```
INFO  temporal.worker: Worker starting task_queue=orders namespace=default server=127.0.0.1:7233
INFO  temporal.workflow: received order=7 workflow_id=order-7 run_id=01a2c288-3f82-746e-bad7-4d099b3b88a5 workflow_type=order attempt=1
```

The worker adds which run a workflow's line is from, and in an update's handler
which update. `temporal.Activity.Logs` does the same for the attempt an
activity is running. A line has the target `temporal.workflow` or
`temporal.activity` unless the code gives it another.

A workflow's code runs again and again, but logs each line once: a replay is
silent, and so is a handler that repeats what it did before a wait. As in the
other SDKs, there are cases where you see a line twice:

- A workflow task that failed, timed out or was lost with its worker is done
  again, and logs again. The `attempt` tells them apart.
- An activity that is tried again logs again.
- A condition of `wait_until` is checked many times.
- A query logs each time it is asked.

The lines of a workflow task are written once its code has run, or waits for a
local activity. If the code traps, they are lost, and the worker stops. At the
level `Debug` it logs `Running workflow task`, `Running activity` or `Running
local activity` before the code starts, so the last of those point at the
culprit.

The worker's own lines have the target `temporal.worker`: when it starts and
stops, when the server can't be reached, why a workflow task or an activity
failed, and why a heartbeat can't be encoded. A program that provides no logger logs nothing.

### Metrics

The worker and the client count and measure what they do for the layer of
`temporal.Metrics` that is provided. `temporal.Host` brings one that takes
nothing, and `temporal.Metrics.Memory`, inside it, keeps everything in memory:

```blood
provide { temporal.Host } {
    provide { temporal.Metrics.Memory, temporal.Client.Live(options), Shop.Live, Shop.Worker } {
```

The client measures for the layer that it is provided after, so
`temporal.Metrics.Memory` comes before it.

`temporal.Metrics.prometheus()` gives it as the text that Prometheus reads. A
program serves that itself:

```
# TYPE temporal_workflow_completed counter
temporal_workflow_completed{namespace="default",task_queue="orders",workflow_type="order"} 2
```

To send them elsewhere, write a layer of `temporal.Metrics`. Many threads may
call it at once. The names, labels and buckets are the Rust SDK's, with
durations in milliseconds. The labels `namespace` and `task_queue` are on all
that the worker measures:

| Metric, after `temporal_` | Kind | Labels |
|---|---|---|
| `workflow_completed`, `workflow_failed`, `workflow_canceled`, `workflow_continue_as_new` | counter | `workflow_type` |
| `workflow_endtoend_latency` | histogram | `workflow_type` |
| `workflow_task_schedule_to_start_latency`, `workflow_task_execution_latency` | histogram | `workflow_type` |
| `workflow_task_execution_failed` | counter | `workflow_type`, `failure_reason` |
| `workflow_task_queue_poll_succeed`, `workflow_task_queue_poll_empty` | counter | |
| `activity_schedule_to_start_latency`, `activity_execution_latency`, `activity_succeed_endtoend_latency` | histogram | `activity_type`, `workflow_type` |
| `activity_execution_failed` | counter | `activity_type`, `workflow_type`, `failure_reason` |
| `local_activity_total`, `local_activity_execution_cancelled` | counter | `activity_type`, `workflow_type` |
| `local_activity_execution_latency`, `local_activity_succeed_endtoend_latency` | histogram | `activity_type`, `workflow_type` |
| `local_activity_execution_failed` | counter | `activity_type`, `workflow_type`, `failure_reason` |
| `activity_task_received` | counter | `activity_type`, `workflow_type`, `eager` |
| `activity_poll_no_task` | counter | |
| `nexus_poll_no_task`, `nexus_task_execution_failed` | counter | |
| `nexus_task_execution_latency` | histogram | |
| `worker_start` | counter | |
| `worker_task_slots_available`, `worker_task_slots_used` | gauge | `worker_type` |
| `num_pollers` | gauge | `poller_type` |

The client's have the labels `operation`, which is the name of the call, such as
`StartWorkflowExecution`, and `namespace`. Polls and starts also have
`task_queue`:

| Metric, after `temporal_` | Kind | Labels |
|---|---|---|
| `request`, `long_request` | counter | |
| `request_latency`, `long_request_latency` | histogram | |
| `request_failure`, `long_request_failure` | counter | `status_code` |

The long requests are those that the Rust SDK counts as such: a worker's polls,
`UpdateWorkflowExecution`, `ExecuteMultiOperation`, and the wait for a workflow's
result.
`PollWorkflowExecutionUpdate`, which waits for an update's result, is a plain
`request` there and here. A call is counted again when it is sent again.
`status_code` is gRPC's, such as `NOT_FOUND`, or `TRANSPORT_ERROR` if the
connection failed.

Workflows and the layers of activities can use `temporal.Metrics` for metrics
of their own:

```blood
@derive(temporal.WorkflowFunction)
pub fn order(id: str) -> str needs { temporal.Workflow, temporal.Metrics } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    temporal.Metrics.count("orders", [("size", "large")], 1)
    let from = temporal.Metrics.clock() ?? 0u64
    let got = Shop.execute_charge(id, options())?
    temporal.Metrics.record("charging", [], std.time.nanos((temporal.Metrics.clock() ?? 0u64) - from))
    got
}
```

To those of a workflow the worker adds the labels `namespace`, `task_queue` and
`workflow_type`. A workflow's code runs again and again, but each change
counts once, as each line is [logged once](#logs), with the same exceptions: a
workflow task that is done again counts again, and so does a query each time it
is asked.

In a workflow, `temporal.Metrics.clock()` is the workflow's own time, so it says
the same in a replay and can measure across a wait. It is there whether or not
anything takes metrics, and `temporal.Metrics.prometheus()` is always empty. So
metrics never change what a workflow does. `temporal.testing.simulate` drops
them.

### Versions

A worker can say which version of the program it is. The server then sends each
workflow to a version that may run it, so that new code doesn't meet runs it
wasn't made for:

```blood
temporal.Worker.new("checkout").register_workflow(order_workflow).run(temporal.WorkerOptions {
    deployment_options: .Some(temporal.WorkerDeploymentOptions {
        version: temporal.WorkerDeploymentVersion { deployment_name: "checkout", build_id: "2024-06-01" },
        use_worker_versioning: true,
        default_versioning_behavior: .Some(.Pinned),
    }),
})?
```

Such a worker gets nothing until its version is made the current one, or is
ramped up ([Worker deployments](#worker-deployments)). When another version
takes over, the behavior says what the open runs do:

- **`Pinned`**: a run stays with the version that it started on. Keep workers of
  that version until its runs have closed. One that never closes can move when
  it [continues as new](#continuing-as-new), and then needs no patches.
- **`AutoUpgrade`**: a run moves to the new version with its next workflow task.
  The code still needs patches ([Changing a workflow](#changing-a-workflow)).

The behavior is for all of the worker's workflows. A versioned worker that has
workflows and no `default_versioning_behavior` doesn't start. The Rust SDK lets
it start, and Go's doesn't.

Without `use_worker_versioning`, the worker gets any task, and the version is only
written to history, for people to see. `WorkerDeploymentOptions.from_build_id(..)`
is that with nothing but a build ID.

One workflow can go elsewhere, if its start says so. That is for trying a new
version on one run, or for moving a kind of workflow off a bad one:

```blood
let version = temporal.WorkerDeploymentVersion { deployment_name: "checkout", build_id: "2024-06-08" }
let trial = temporal.Client.start_workflow(order_workflow, order, id: "trial", task_queue: "checkout",
    versioning_override: .Some(.Pinned(version)))?
```

`.Pinned(version)` keeps it on that version and `.AutoUpgrade` on the current one,
whatever the behavior of the worker. `.OneTime(version)` is for its first task
only. The start of a child and of a schedule's workflow take the same option.
Without it, the child of a pinned workflow starts on its parent's version, and
any other goes where the deployment sends new workflows.

`.Pinned` also holds for the workflow's children and for every run that follows
it, by a continue-as-new, a retry or a cron schedule. A child or a run on another
task queue only keeps the version if a worker of that version polls the queue. A
start fails if its override names a version that no worker of the task queue has
had.

A client can change the override of a workflow that is open. That moves a run to a
version with a fix, or lets one that is pinned upgrade:

```blood
trial.update_workflow_execution_options(versioning_override: .Set(.Pinned(version)))?
trial.update_workflow_execution_options(versioning_override: .Set(.AutoUpgrade))?
trial.update_workflow_execution_options(versioning_override: .Remove)?
```

The next workflow task goes to the new version, and so do the activities that no
worker has yet. A task that a worker has already goes on where it is. The code of
the new version has to run the history of the old one, so it needs patches
([Changing a workflow](#changing-a-workflow)), and `simulate` can
[test that](TESTING.md#moving-open-runs). `.Remove` takes the override away: the
workflow does what its worker says again. Left out, the override stays as it is,
and the call only returns the options that the workflow has. The names are the Go
SDK's, as the Rust SDK has none.

A query of a pinned workflow needs a worker of its version, also once it has
closed: if none has polled for 20 seconds, the query fails with
`FailedPrecondition` just before the client would give up, and it fails at once if
the version has drained and no worker polls the task queue at all.

A change of the override fails with `NotFound` if the workflow has closed, and with
`FailedPrecondition` if no worker of the version has polled the task queue. The
priority of an open workflow and the options of a reset can only be changed with
`temporal.Frontend`, or with the `temporal` command.

### Names

On the wire, a thing has its Blood name: a function's or operation's for
activities, signals, queries, updates and plain workflows, and the service's
for a workflow with handlers. To work with code in another SDK that says it
differently, or that Blood couldn't say, give it a name:

| | |
|---|---|
| Workflow with handlers | `@temporal.run(name: "Approval")` |
| Signal | `@temporal.signal(name: "add-item")` |
| Query | `@temporal.query(name: "getStatus")` |
| Update | `@temporal.update(name: "addItem")` |
| Activity | `@temporal.ActivityDefinitions(name: "Greet")` on the operation |
| Workflow that is a plain function | `.named("Hello")`, where it is registered, and where a client or a parent starts it |

In Blood nothing changes its name: `handle.add(..)` sends `addItem`, and a
validator is still `of: "add"`. Names have to differ among a workflow's signals,
and so among its queries and its updates. Those that start with `__temporal_`
are Temporal's. Blood has no attributes on functions for a derive to read, so a
plain workflow is named as in Go.

`.named` also gives one registration another name, like Go's
`RegisterOptions.Name`:

```blood
.register_workflow(hello_world_workflow)
.register_workflow(hello_world_workflow.named("OldHello"))   // still serve the old name
.register_activity(Letters.activity_greet().named("letter_greet"))
```

This also separates two services that have an operation of the same name, and
two implementations of one workflow. It doesn't change what a workflow
calls.

## Interceptors

Code that has to be around every call, such as tracing or checking who asks,
is a layer around a service. There is no other kind of interceptor. A layer
has the operations it changes, passes on the rest with `..`, and calls the
service under it to go on:

```blood
/// Hands on the trace ID that this code got to every activity it starts.
pub layer temporal.Workflow.Traced: temporal.Workflow needs { temporal.Workflow } {
    fn start_activity(activity_type: str, args: Vec<temporal.Payload>, options: temporal.ActivityOptions) -> temporal.Handle fails { temporal.Suspend, temporal.Canceled } {
        let headers = options.headers.clone()
        if temporal.Workflow.headers().payload("trace-id") is .Some(id) { headers.insert_payload("trace-id", id) }
        temporal.Workflow.start_activity(activity_type, args, temporal.ActivityOptions { headers, ..options.clone() })?
    }
    ..
}
```

| To be around | The service | Provided |
|---|---|---|
| a client's calls | `temporal.Frontend` | after `temporal.Client.Live` |
| what a workflow asks for: activities, children, timers, the next run | `temporal.Workflow` | in the workflow |
| what a workflow with handlers is given and gives | `temporal.Workflow`: `call` has the input, and `call_done` takes the result | in the workflow |
| activities, local ones included | `temporal.Activities` | after the activities' `Worker` layers |

In a `provide`, a layer is around those before it. With
`{ temporal.Client.Live(options), A, B }` a call goes to `B`, then `A`, then the
server, and its answer comes back the other way.

[samples/trace_id](../samples/trace_id/) carries a trace ID from a client
through a workflow into its activities and children, with a layer of each kind.
A layer for a client names the requests of Temporal's API, so its package
lists `temporal.api` in `deps`.

### A workflow names its own

In other SDKs a worker has a list of interceptors for all of its workflows.
Here each workflow says which ones it has, in
[the function that picks the layer](#the-function-that-picks-the-layer), or in
its own code if it has no handlers:

```blood
@derive(temporal.WorkflowWorker)
pub fn order(state: temporal.State<Order>) -> OrderWorkflow.Served needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    provide { temporal.Workflow.Traced, OrderWorkflow.Live } { OrderWorkflow.serve(state)? }
}

@derive(temporal.WorkflowFunction)
pub fn ship(item: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    provide { temporal.Workflow.Traced } { Shop.execute_pack(item, soon())? }
}
```

An interceptor in a workflow is workflow code. It has to do the same on a
replay, and one that starts a timer or an activity changes what is in history.
Named here, the compiler holds it to the same rule: one that reads the clock
is refused. It also means that a workflow does the same in a test, in a replay
and on each worker, and that changing its interceptors is a change of the
workflow, which open runs may need [a patch](#changing-a-workflow) for.

To share a set, give it a name. Then each workflow lists that one name, and
adding to the set changes them all:

```blood
pub layer Ours = { temporal.Workflow.Traced, temporal.Workflow.Audited }

provide { Ours, OrderWorkflow.Live } { OrderWorkflow.serve(state)? }
```

### Around a whole call

Code before and after `serve` is around the call. `temporal.Workflow.call().key`
says which one: `run`, `init`, `signal:gift`, `update:pay`, `validator:pay` or
`query:status`, with the names on the wire. It can wait, as the handler could,
and it sees how a call failed:

```blood
let key = temporal.Workflow.call().key
OrderWorkflow.serve(state) catch { temporal.Failure { message, .. } => fail temporal.Failure.application("$key: $message"), _ => ? }
```

A handler that waits runs again from its start, and so does what is around it.
A layer's own fields start anew with each run of the code, so it can count
what its workflow does and get the same count on a replay.

In a workflow without handlers the layer is around what the function does, and
not around its own input and result, which the function has at hand.

## Clients

`temporal.Client` is how a program reaches Temporal. A function that starts,
signals or asks workflows needs it, and a layer connects it:

```blood
fn greet_all(names: [str]) needs { temporal.Client } fails { temporal.Error } { .. }

provide { temporal.Host, temporal.Client.Live(target: "temporal:7233", temporal_namespace: "orders"), .. } {
```

The other SDKs have a client object to pass around. Here it is a service, so
that a test can give the same code a server in its own process.

`temporal.ClientOptions.load()?` takes the options from the environment, by the
names the other SDKs and the `temporal` CLI use:

| Variable | Option | Default |
|---|---|---|
| `TEMPORAL_ADDRESS` | `target`, as `host:port` | `127.0.0.1:7233` |
| `TEMPORAL_NAMESPACE` | `temporal_namespace` | `default` |

The connection isn't encrypted, and there are no API keys yet. `load` fails if
the environment asks for either, with `TEMPORAL_TLS` or `TEMPORAL_API_KEY`, or
for the configuration file of the other SDKs, with `TEMPORAL_CONFIG_FILE` or
`TEMPORAL_PROFILE`. It names the variable, rather than ignore it and connect
somewhere else or in the clear. The file isn't read from its usual place either.

`identity` is what the server records as the sender. With `load` it is the
process's ID and the computer's name, `pid@computer`, as in the other SDKs.

One client is enough for a program, and for its worker too: calls made at once
each have a connection of their own.

A call that fails in a way that may pass is sent again, by the rules of the Rust
SDK's client: when the connection is lost, the server is away or has too much to
do, or it answers `Aborted`, `OutOfRange`, `Internal`, `Unknown` or `DataLoss`.
`retry_options` says how often:

```blood
provide { temporal.Client.Live(target: "temporal:7233", retry_options: temporal.RetryOptions { max_elapsed_time: .Some(std.time.seconds(30)), max_retries: 0 }), .. } {
```

| Option | Default | |
|---|---|---|
| `initial_interval` | 100 ms | The wait before the second attempt |
| `multiplier` | 1.7 | How much longer each wait is than the last |
| `max_interval` | 5 s | The longest wait |
| `randomization_factor` | 0.2 | Up to how much of a wait is added or taken away at random |
| `max_elapsed_time` | 10 s | No attempt begins later than this after the first. `.None` for no limit |
| `max_retries` | 10 | How many attempts there are, with the first. 0 for no limit |

- After `ResourceExhausted` the waits are longer: 1 s, 2 s and so on up to 10 s.
  The limit of time doesn't count what they add, so such a call can take longer
  than 10 s. A message that is too large isn't sent again.
- The last error is what the call fails with. So with the defaults, a call to a
  server that is away takes up to 10 s to fail.
- The server knows a request that it gets twice by its ID. A start whose answer
  was lost gives the run that it started. Two calls have no ID: a workflow that
  was already terminated, or a schedule that was already deleted, can be
  `NotFound`.
- Canceling the scope ends the wait.
- `temporal.RetryOptions.no_retries()` turns it off. A request that the server
  never took, because it was closing the connection, is still sent again.
- Connecting isn't tried again: `Client.Live` fails at once if there is no
  server.
- `result()`, updates and workers have retries of their own, which these options
  don't change. A worker keeps sending an answer for about a minute.

`Client.start_workflow` takes the workflow, its input, and an ID and task
queue, as in Rust and Python:

```blood
let h = temporal.Client.start_workflow(approval_workflow, "Ann", id: "approval-1", task_queue: "approvals")?
let g = temporal.Client.start_workflow(hello_world_workflow, "Ann", id: "hello-1", task_queue: "approvals")?
```

`Client.execute_workflow` also waits for the result, as in Python and
TypeScript:

```blood
let said = temporal.Client.execute_workflow(hello_world_workflow, "Ann", id: "hello-1", task_queue: "approvals")?
```

The other options are Rust's too:

```blood
let h = temporal.Client.start_workflow(hello_world_workflow, "Ann",
    id: "hello-1", task_queue: "approvals",
    execution_timeout: .Some(std.time.seconds(3600)), run_timeout: .Some(std.time.seconds(60)),
    retry_policy: .Some(temporal.RetryPolicy { maximum_attempts: .Some(5) }),
    id_reuse_policy: .AllowDuplicateFailedOnly, id_conflict_policy: .UseExisting)?
```

`retry_policy` is for the workflow as a whole. When it fails or a run times
out, the server starts it over in a new run with the same ID, after the
backoff. `result()` waits for the last run, and `cancel()` is for whichever
run is current. `execution_timeout` covers all the runs, `run_timeout` each
one. A workflow isn't retried unless this is set, unlike an activity.

`start_delay: .Some(std.time.seconds(60))` has the server hold the first
workflow task back for that long. The workflow is open meanwhile, so its ID is
taken. A signal waits with it, and a cancel request or
`Client.signal_with_start_workflow` ends the wait. `run_timeout` counts from the
end of the delay, `execution_timeout` from the start. Only the first run waits.
Rust's client has no such option; the name is Python's.

`cron_schedule: .Some("0 3 * * *")` runs the workflow again and again, each time
in a new run with the same ID and input. It is a cron line of five fields, a
name like `@hourly`, or `@every 90s`, in UTC unless it begins with
`CRON_TZ=Europe/London` or the like. The first run waits for its time too, and a
signal doesn't end that wait. A run that takes longer than the time between two
skips what it missed. A failed one is retried first if there is a
`retry_policy`, and then the schedule goes on. It ends when the workflow is
canceled or terminated, or its `execution_timeout` is over, and until then
`result()` doesn't return. The server refuses a line that it can't read, and a
`start_delay` besides. [Schedules](#schedules) are the newer way, and Temporal
advises to use them instead: you can change or pause them, and say what happens
if the last run still goes on. Our server only has this one.

`priority` says which tasks go first when more wait than the workers can take:

```blood
let h = temporal.Client.start_workflow(order_workflow, 7, id: "order-7", task_queue: "orders",
    priority: temporal.Priority { priority_key: .Some(1), fairness_key: .Some("tenant-3"), fairness_weight: .Some(2.0) })?
```

- `priority_key` counts from 1, which goes first, to 5. The default is 3. A task
  that is with a worker isn't interrupted, and each of a queue's partitions has an
  order of its own, so this isn't exact.
- `fairness_key` shares the workers between the tasks of one priority, by key and
  `fairness_weight`. A Temporal server only does so if `matching.enableFairness` is
  on, which by default it isn't. Ours keeps both and doesn't go by them.
- The option is in `ActivityOptions` and `ChildWorkflowOptions` too. What isn't set
  there is the workflow's own, also in a later run. `Workflow.info().priority` and
  `Activity.info().priority` tell it. An activity that comes with the answer to a
  workflow task only knows what it was given itself, as Temporal's server doesn't
  fill in the rest then.
- The server refuses a negative number and a `fairness_key` of over 64 bytes.

With `enable_eager_workflow_start: true`, a worker in the same program can get
the first workflow task with the answer to the start, which saves a poll. The
worker must use the same client, and have the workflow's task queue and a free
slot. Otherwise, or with a `start_delay` or a `cron_schedule`, it is an ordinary
start:

```blood
provide { temporal.Client.Live(temporal.ClientOptions {}) } {
    scope {
        let stop = std.tasks.scope_token()
        let worker = fork { temporal.Worker.new("approvals").register_workflow(hello_world_workflow).run_until(stop)? }
        let said = temporal.Client.execute_workflow(hello_world_workflow, "Ann", id: "hello-1", task_queue: "approvals", enable_eager_workflow_start: true)?
        ..
```

Activities do the same without being asked: a worker takes up to three of those
that a workflow task schedules along with the answer to it, if it has slots.
`max_eager_activity_reservations_per_workflow_task` changes that number, and 0
turns it off.

`id_reuse_policy` says whether to start a workflow whose ID a closed run has
had, and `id_conflict_policy` what to do if a run with the ID is open. A
start that they don't allow fails with a `temporal.Error` of kind
`AlreadyExists`, whose `already_started` has the ID of the run in the way.

`memo` gives the workflow a [memo](#memo), whose values can each be of a type
of their own. Those that are null, or an empty list, are left out:

```blood
let memo = temporal.Memo.new()
memo.insert("owner", "Ann")
memo.insert("items", 3u64)
let h = temporal.Client.start_workflow(hello_world_workflow, "Ann", id: "hello-1", task_queue: "approvals", memo: memo)?
```

`static_summary` and `static_details` say what the workflow is for, to people
who look at it in Temporal's UI: the first in one line, the second in as many
as it takes. They can't be changed later. What the workflow says of itself while
it runs are its [current details](#current-details).

The workflow is given by the name its derive writes, with handlers or without.
The other SDKs pass the class or its main function, but a Blood function can't
be passed as a value that knows its workflow.

The handle's `result()` waits for the result. `h.cancel("changed my mind")?`
asks the workflow to stop. It returns once the server has the request, without
waiting for the workflow. Only the first request counts, and one to a workflow
that has closed does nothing. If the workflow then closes as Canceled,
`result()` fails with `temporal.Canceled`. Its `details` are the workflow's, and
its `reason` is empty, since the event that closes the workflow doesn't have it.

The handle of a workflow with
handlers also has a function for each of them, as in Java: `h.approve("Bob")`
sends the signal and `h.approver()` asks the query. So a handler can't be named
`result`, `cancel` or `updates`, nor the main function `cancel`. A wrong input, or a
signal the workflow doesn't have, is a compile error. The main function's own
name, `h.run()`, does the same as `h.result()`, because a derive can't leave
one operation out.

`temporal.Client.get_workflow_handle(approval_workflow, "approval-1")`
gives the handle of a workflow that is already started. A workflow whose main
function takes nothing is started with `temporal.NoValue {}`.

`h.add("tea")` sends an update and waits for its result. It fails with
`temporal.Failure` both if the update is rejected and if its handler fails, as
Rust's client does. The handle also has a function named after each validator,
because a derive can't leave one operation out. Calling it doesn't compile.

`CartWorkflow.updates()` has a `temporal.Update` for each, for when you don't
want to wait for the result, or want to choose the ID:

```blood
let u = h.handle.start_update(CartWorkflow.updates().add, "tea", id: "order-1")?   // until it is accepted or rejected
let count = u.result()?                                                             // until it is done
let same = h.handle.get_update_handle(CartWorkflow.updates().add, "order-1")        // by ID, without asking the server
```

Within a run, an ID is one update however often it is sent. Without one you
get a new ID. A worker has to be running for any of these to return. The server
forgets an update it rejected, so only the handle that sent it knows why. A
workflow that has closed takes no new updates, but gives the results it has. If
the server restarts before a worker has accepted an update, it is lost, and
`execute_update` and `start_update` send it again with the same ID. A
test that runs its worker in the same task uses `h.handle.send_update`, then
`outcome()` once the worker has run.

The handle of a plain workflow, which is also the `handle` field of the other
kind, has `h.signal(def, value)` and
`h.query(def, args)`, for `temporal.Signal` and `temporal.Query` constants
declared under the workflow's name. A signal or query without a value uses
`temporal.NoValue`, which sends no payload.

`CartWorkflow.signals()` has a `temporal.Signal` for each signal of a workflow
with handlers. Use it to signal a workflow that may not be running yet:

```blood
let h = temporal.Client.signal_with_start_workflow(cart_workflow, temporal.NoValue {}, CartWorkflow.signals().check_out, temporal.NoValue {}, id: "cart-ann", task_queue: "carts")?
```

As in Rust, it takes the workflow and its input, the signal and its value, and
the options of a start. If the workflow is running, it gets the signal and the
input is ignored. If not, it is started, and has the signal in its first
workflow task. `id_conflict_policy` is `.UseExisting` unless you say
`.TerminateExisting`; the server refuses `.Fail`. It fails with
`InvalidArgument` if the options have `enable_eager_workflow_start`, which works
for a plain start only. A signal that another workflow declares is a compile
error.

An update can start its workflow too:

```blood
let count = temporal.Client.execute_update_with_start_workflow(cart_workflow, temporal.NoValue {}, CartWorkflow.updates().add, "tea", id: "cart-ann", task_queue: "carts", id_conflict_policy: .UseExisting)?
```

This sends the update to the workflow if it is running, and ignores the input.
If not, it starts the workflow, which has the update in its first workflow task.
Then it waits for the update's result. `start_update_with_start_workflow` waits
only until the update is accepted or rejected, and returns the same handle as
`start_update`. For the workflow itself, use `temporal.Client.get_workflow_handle`
with its ID.

- You have to give `id_conflict_policy`, as in Rust. `.UseExisting` updates the
  workflow that is running, `.Fail` fails with `AlreadyExists`, and
  `.TerminateExisting` stops it and starts a new one.
- `update_id` is the update's ID. If the last run with this workflow ID has
  completed an update with the same ID, you get that result again and nothing
  is started, even if the run has closed.
- If the server refuses the start or the update, it does neither, and the error is
  that of the one it refused. If the workflow rejects the update, the call fails
  with `temporal.Failure`, and the workflow goes on.
- It is sent again like any other update, with the same IDs. So a workflow is
  started once and updated once, even if an answer is lost.
- If the server stops between the two, the workflow can be there without the
  update. The call that is sent again then finds this workflow and updates it.
- There is no cron schedule, start delay or eager start here, because the server
  refuses them.

A test that runs its worker in the same task uses
`temporal.Client.send_update_with_start_workflow`, then `outcome()` once the
worker has run.

`h.query(.., reject: .NotOpen)` refuses to ask a workflow that has closed, and
`.NotCompletedCleanly` one that closed other than by completing. A query
fails with `temporal.QueryError` if it is rejected or fails, and
`temporal.Error` if the call does. It waits for a worker, even when the
workflow has closed. A test that runs its worker in the same task uses
`h.start_query`, then `answer()` once the worker has run.

To a client, a query behaves as in any SDK: the answer reflects every event
before it, and nothing is written to history. One case differs from a
running workflow: events that arrived just before a workflow was terminated,
and that no workflow task showed it, aren't in its answers.

### Clients without the workflow's code

A workflow can be in another program, or written in another SDK. If it has
handlers, declare its service and leave out the layer. There is then no
`approval_workflow`, and `ApprovalWorkflow.definition()` takes its place:

```blood
let h = temporal.Client.start_workflow(ApprovalWorkflow.definition(), "Ann", id: "approval-1", task_queue: "approvals")?
```

It has no code, so registering or simulating it doesn't compile. Where the code
is at hand, use `approval_workflow`.

Without a service, write the definition yourself, with a marker of your own, so
that it too has its own signals. Its type says what the workflow takes and
returns, the handle clients get, which workflow it is and who runs it:

```blood
pub struct Shipping {}
pub const ship: temporal.WorkflowDef<Order, str, temporal.WorkflowHandle<str, Shipping>, Shipping, temporal.External> =
    temporal.WorkflowDef { name: "Ship", worker: temporal.External {} }
pub const packed: temporal.Signal<Shipping, Box> = temporal.Signal { name: "packed" }
```

If it takes [several arguments](#several-arguments), its input is a tuple, and
the last type says how many they are:

```blood
pub const ship: temporal.WorkflowDef<(str, u64), str, temporal.WorkflowHandle<str, Shipping>, Shipping, temporal.External, temporal.Args2> = ..
```

`temporal.Client.start_workflow_untyped(name, payloads, id: .., task_queue: ..)`
starts a workflow by name alone, and its handle reads the result as JSON.

### Deleting a workflow

A workflow that has closed stays until it is deleted. No handle has a method for
it, as in the Rust SDK, whose client only has the request itself:

```blood
temporal.Frontend.delete_workflow_execution(temporal.api.workflowservice.v1.DeleteWorkflowExecutionRequest {
    workflow_execution: .Some(temporal.api.common.v1.WorkflowExecution { workflow_id: "approval-1" }),
})?
```

Without a `run_id` it deletes the current run. Earlier ones stay. A workflow
that is still open is terminated first. The server does this a moment after
the call returns, and a workflow that isn't there is `NotFound`.

### Finding workflows

`list_workflows` gives the workflows that a query finds, and `count_workflows`
how many there are. The query is in Temporal's
[list filter](https://docs.temporal.io/list-filter) language, and an empty one
finds all:

```blood
for w in temporal.Client.list_workflows("WorkflowType = 'order' AND ExecutionStatus = 'Running'")? {
    let owner = w.memo().get<str>("owner")?
    temporal.Client.get_workflow_handle(order_workflow, w.id()).cancel("taking too long")?
}
let latest = temporal.Client.list_workflows("WorkflowType = 'order'", limit: .Some(20))?
```

Open workflows come first, and then the last to close. If there may be very
many, `scan_workflows` gives them one by one, and holds only a page of them at a
time. It stops when the closure fails:

```blood
temporal.Client.scan_workflows("WorkflowType = 'order'") { w => archive(w)? }?
```

What it gives of each is a copy, which can be a moment old. A workflow
that was just started may not be there yet. To act on one, get its handle.
Each `WorkflowExecution` is one run, and has Rust's functions: `id()`,
`run_id()`, `workflow_type()`, `status()`, `task_queue()`, `start_time()`,
`execution_time()`, `close_time()`, `history_length()`, `memo()`,
`parent_id()`, `parent_run_id()` and `search_attributes<OrderFields>()`. `raw` is
all that the server said.

[Search attributes](#search-attributes) are read through a struct. This one is for
what [patches](#changing-a-workflow) write:

```blood
@derive(temporal.SearchAttributes)
pub struct ChangeFields { @temporal.SearchAttributes(name: "TemporalChangeVersion") changes: Option<Vec<str>> = .None }

let changes = w.search_attributes<ChangeFields>()?.changes ?? []
```

A count can be split up:

```blood
let c = temporal.Client.count_workflows("WorkflowType = 'order' GROUP BY ExecutionStatus")?
for g in c.groups { std.Log.info("${g.get<str>(0)?}: ${g.count}", []) }
```

In `temporal.testing.simulate`, a test can't list or count workflows.

### Many workflows at once

A batch operation does one thing to each workflow that a query finds, or to
those of a list: it terminates, cancels, signals, deletes or resets them, or
changes their versioning override and priority. The server does this in the
background, no more than 50 a second. The calls are in a service of their own, `temporal.BatchOperations`, which `temporal.Client.Live`
provides. As in the Rust SDK they are only the requests themselves:

```blood
fn stop_old_ones() -> str needs { temporal.BatchOperations } fails { temporal.Error } {
    temporal.BatchOperations.start_batch_operation(temporal.api.workflowservice.v1.StartBatchOperationRequest {
        job_id: "stop-old-imports", reason: "replaced", visibility_query: "WorkflowType = 'import'",
        operation: .Some(.TerminationOperation(temporal.api.batch.v1.BatchOperationTermination {})),
    })?
    let job = temporal.BatchOperations.describe_batch_operation(temporal.api.workflowservice.v1.DescribeBatchOperationRequest { job_id: "stop-old-imports" })?
    "${job.state}: ${job.complete_operation_count} of ${job.total_operation_count}"
}
```

`stop_batch_operation` ends a job, and what it has done stays.
`list_batch_operations` gives all of them. A job ID can be used once, and only
one job can be open at a time: another fails with `ResourceExhausted`.
A workflow that has closed or gone by its turn counts as done.

### Describing a workflow

`describe` asks the server about one workflow, by its handle:

```blood
let d = temporal.Client.get_workflow_handle(order_workflow, "order-1").describe()?
if d.status() == .Running { std.Log.info("${d.static_summary()? ?? d.id()}: ${d.history_length()} events", []) }
for a in d.pending_activities() {
    let why = if a.last_failure() is .Some(f) { f.message.clone() } else { "" }
    std.Log.info("waits for ${a.activity_type()}, attempt ${a.attempt()} $why", [])
}
```

A handle with a run describes that run, and one without a run the workflow's
current one. Unlike a list, the answer is never out of date.

A `WorkflowExecutionDescription` has the functions of a listed
[`WorkflowExecution`](#finding-workflows), and `static_summary()`,
`static_details()` and `pending_activities()`. As in Rust, the rest is in `raw`:
the timeouts, and the children and workflow task that are pending. A workflow with
handlers has a handle of its own, whose `handle` field has `describe`.

In `temporal.testing.simulate`, a test can't describe a workflow.

### Schedules

A schedule starts a workflow at set times. Our server keeps and runs schedules
too ([SUPPORT.md](SUPPORT.md#schedules)). The calls are in a service of
their own, `temporal.Schedules`, which `temporal.Client.Live` provides:

```blood
fn plan() needs { temporal.Client, temporal.Schedules } fails { temporal.Error } {
    let nightly = temporal.Client.create_schedule("nightly-report", temporal.CreateScheduleOptions {
        action: temporal.start_workflow_action(report_workflow, "sales", id: "report", task_queue: "reports")?,
        spec: temporal.ScheduleSpec { cron_strings: ["0 3 * * *"], timezone_name: "Europe/London" },
        overlap_policy: .BufferOne,
    })?
    nightly.trigger()?
    nightly.pause("until the database is back")?
    nightly.update { mut u => u.set_catchup_window(std.time.seconds(3600)) }?
}
```

The names are the Rust SDK's. `temporal.Client.get_schedule_handle(id)` gives the
handle of a schedule that exists, and `temporal.Client.list_schedules()?` all of them,
or those of a query. `scan_schedules` gives them one by one. The server adds the time to each
workflow's ID, as in `report-2026-01-01T03:00:00Z`. Changes reach a schedule a
moment after the call returns.

`start_workflow_action` takes the options of `start_workflow`. It fails with
`InvalidArgument` if they have a `start_delay`, a `cron_schedule`, an
`id_conflict_policy` or `enable_eager_workflow_start`, which a schedule can't
pass on. Temporal's server refuses a schedule with an `id_reuse_policy` other
than `AllowDuplicate`.

`CreateScheduleOptions` also has `catchup_window`, `pause_on_failure` and
`remaining_actions`, which the Rust SDK can only set with an update.

### Worker deployments

A worker that uses worker versioning gets tasks once somebody has made its
version the current one of its deployment, or has begun to ramp it up. Usually
that is an operator, with `temporal worker deployment set-current-version`. A
program can do it too, with Temporal's own requests, as in the Rust SDK:

```blood
let found = temporal.Frontend.describe_worker_deployment(temporal.api.workflowservice.v1.DescribeWorkerDeploymentRequest { deployment_name: "checkout" })?
let _ = temporal.Frontend.set_worker_deployment_current_version(temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionRequest {
    deployment_name: "checkout", build_id: "2024-06-01", conflict_token: found.conflict_token,
})?
```

`set_worker_deployment_ramping_version` sends a `percentage` of the workflows
to a version instead. The other calls about deployments aren't there.

A version that no longer gets new workflows is `Draining`, and `Drained` once no
open workflow is pinned to it. Stop its workers only then. `drainage_info` in
`version_summaries` says how far it is. A test can check that this happens in
time ([TESTING.md](TESTING.md#rainbow-deploys)).

### Namespaces

A client and its workers work in one namespace, `temporal_namespace`, and see
nothing of the others. A server without a namespace of that name answers
`NotFound`, "Namespace orders is not found.", and a worker stops.

`temporal.Namespaces` manages them, and `Client.Live` provides it. As in the Rust
SDK, its calls take the server's own requests:

```blood
temporal.Namespaces.register_namespace(temporal.api.workflowservice.v1.RegisterNamespaceRequest {
    r#namespace: "orders", workflow_execution_retention_period: .Some(google.protobuf.Duration { seconds: 7 * 86_400 }),
})?
```

| Call | |
|---|---|
| `register_namespace` | Makes one. It has to say how long closed workflows are kept, at least an hour |
| `list_namespaces` | A page of them |
| `update_namespace` | Changes what the request sets, such as the description or the retention |
| `delete_namespace` | Deletes one with all its workflows. The name is free at once |
| `temporal.Frontend.describe_namespace` | Describes one by its name or its ID |

On a real server a change takes some seconds to reach every call.

## Payload codecs

A payload codec changes every value that a program sends, and changes it back
when it comes in, so that the server only has what the codec made of it. It is
how values are encrypted or compressed. A codec is a layer of
`temporal.PayloadCodec`:

```blood
pub layer temporal.PayloadCodec.Encryption: temporal.PayloadCodec needs { Keys, std.sys.Random } {
    fn encode(payloads: Vec<temporal.api.common.v1.Payload>, context: temporal.SerializationContext) -> Vec<temporal.api.common.v1.Payload> fails { temporal.PayloadConversionError } { .. }
    fn decode(payloads: Vec<temporal.api.common.v1.Payload>, context: temporal.SerializationContext) -> Vec<temporal.api.common.v1.Payload> fails { temporal.PayloadConversionError } { .. }
    fn encode_common_attributes() -> bool { true }
}

pub layer Encrypted = { temporal.PayloadCodec.Encryption, temporal.Client.Encoded }
```

`temporal.Client.Encoded` is what calls the codec. **Without it the codec does
nothing, and every value goes out as it is. Nothing reports that.** So give the
two one name, as above, and write only that name in each program, after the
client:

```blood
provide { temporal.Client.Live(options), Encrypted } { .. }
```

A test on our server in its own process has no `temporal.Schedules` unless it
provides `temporal.server.Schedules.Served`. Without that it is
`temporal.Frontend.Encoded`.

[samples/encryption](../samples/encryption/) is a whole one, with AES-GCM and keys
that can change.

Workers and clients need the same codec. It never runs in workflow code, which
sees decoded values. So it may use the clock, the network and random numbers,
and a workflow replays even if it gives other bytes each time.

| | |
|---|---|
| Encoded | arguments, results, those of Nexus operations too, signals, queries, updates, memos, summaries, heartbeats, the details of failures, cancellations and terminations, and what a [local activity](#local-activities) gave |
| Headers | encoded too, as in Rust. Python and TypeScript leave them as they are unless told otherwise, so a worker of theirs needs that option to read ours |
| A failure's message and stack trace | only if `encode_common_attributes` says so. Those who can't decode them read "Encoded failure", also as the reason why a query failed |
| Never encoded | names and types, a failure's type, IDs, task queues, search attributes, a schedule's note, the reason of a termination or a cancellation, and what the SDK itself notes about a local activity: its name, its ID and when it ended |

- `decode` also gets values that were never encoded: those of runs from before
  there was a codec, and those that the server makes. It has to leave them as
  they are. Encryption can then be turned on while workflows run, once every
  worker and client can decode.
- `context` has the namespace and the workflow's ID, to choose a key by or to
  tie a value to its workflow. A child's input and result have the child's ID,
  and a signal to another workflow has that one's. The ID is empty for a
  schedule.
- For a [Nexus operation](#nexus-operations), the context has neither, as the caller
  and the handler don't know each other's. But what a workflow gives that does the
  operation was encoded for that workflow. A codec that ties values to their workflow
  can't decode it for the caller.
- `context.activity` has the ID, type and task queue of an activity, for its
  input, headers and summary, its heartbeats and how it ended, and whether it
  is a local one. As in Go, Java and Python, it is the same for the workflow and
  the worker. A program that [finishes an activity](#finishing-later) which it
  didn't run has to say whose it is: `h.with_context(context).complete("yes")?`.
  Without that, the context has only the workflow, or nothing for a task token.
- A layer that needs a `temporal.PayloadCodec` and is one makes a chain. With
  `{ Encryption, Compression, temporal.Client.Encoded }`, values are compressed
  and then encrypted, if `Compression` calls the codec under it.
- `encode_failure` and `decode_failure` can change a whole failure, with its causes:
  the first before its values are encoded, the second after they are decoded. By
  default they leave it as it is. Workflow code sees what `decode_failure` gives,
  so it has to give the same each time.
- To read a history that was fetched without the codec, or saved, use
  `temporal.decode_history`. `temporal.replay` can then run it.

When a codec fails, nothing is lost, and what failed is tried again:

| What failed | What happens |
|---|---|
| Decoding a workflow task, or encoding its answer | the task fails, and the workflow waits until a worker can do it |
| Decoding an activity task, or encoding its result | the attempt fails, and the retry policy decides |
| Decoding a Nexus task, or encoding its answer | the call fails, and the server makes it again |
| Encoding a heartbeat | it isn't sent, and the worker logs a warning, once for each attempt. With a `heartbeat_timeout` the attempt then times out |
| A client's call | it fails with `PayloadConversion` |

The message of `temporal.PayloadConversionError` becomes part of the failure, so
don't put secrets in it.

## Compared with the other SDKs

Which mistakes are caught at compile time:

| Mistake | Go | Java, .NET | TypeScript | Python | Rust | Blood |
|---|---|---|---|---|---|---|
| Wrong input to an activity or workflow | runtime | compile | compile | optional checker | compile | compile |
| Result read as the wrong type | runtime | compile | compile | optional checker | compile | compile |
| Signal sent to the wrong workflow | runtime | compile | runtime | optional checker | compile | compile |
| Validator changes the state | not caught | not caught | not caught | not caught | compile | compile |
| Activity failure read as the wrong type | runtime | runtime | runtime | runtime | runtime | compile |
| Workflow reads the clock, network or randomness | optional checker | Java: beta checker | bundle isolation | sandbox | runtime detector | compile |

In Blood, the compiler reports them like this:

```
rejected type_mismatch: expected another type, found `temporal.Signal<settle.Workflow, Payment>`
rejected type_mismatch: expected `Payment`, found `str`
rejected trait_impl: no impl of `std.Json` for `(str, u64)`
rejected unhandled_failure: `ChargeError` is not handled here
rejected service_wiring: this call needs `std.sys.Clock`, which the enclosing definition does not hold
rejected non_exhaustive_match: this `catch` does not cover every case of `temporal.Failure`
```
