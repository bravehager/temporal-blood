# The programming model

How workflows and activities are written, registered and called. This is the
one description of the model. The surveys hold the research behind it:
[definitions](survey/definitions.md), [handlers](survey/handlers.md) and
[concurrency](survey/concurrency.md).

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
| Workflows as plain functions | built, as `@derive(temporal.WorkflowDefinition)`; the model calls it `WorkflowFunction` |
| `Workflow.recv`, clients, signals and queries from a client | built |
| Workflows with handlers, `temporal.State` | prototyped |
| `temporal.Worker`, `register_workflow`, `register_activity` | prototyped; the code has `temporal.run_worker(at, workflow, queue, identity, stop)`, with one workflow |
| `temporal.all`, `temporal.both` | prototyped |
| Updates, validators, state from the input | designed only in outline |
| Cancellation, child workflows, continue-as-new, dynamic handlers | not part of the model yet |

Prototyped means that it ran in a trial version, which isn't in this
repository. Until handlers are built, a workflow answers queries with
`Workflow.answer`, which `@temporal.query` will replace
([signals_tests.blood](../tests/signals_tests.blood) and
[queries_tests.blood](../tests/queries_tests.blood) show today's code).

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
pub service Approval {
    @temporal.run    fn run(name: str) -> str fails { temporal.Suspend, temporal.Failure };
    @temporal.signal fn approve(by: str);
    @temporal.query  fn approver() -> Option<str>;
}

pub struct ApprovalState { pub approver: Option<str> = .None }

pub layer Approval.Live(state: temporal.State<ApprovalState>): Approval needs { temporal.Workflow } {
    fn run(name: str) -> str fails { temporal.Suspend, temporal.Failure } {
        state.wait_until { s => s.approver.is_some() }?
        Greetings.execute_greet(name, temporal.ActivityOptions { start_to_close_timeout: std.time.seconds(10) })?
    }
    fn approve(by: str) { state.update { mut s => s.approver = .Some(by.clone()) } }
    fn approver() -> Option<str> { state.read { s => s.approver.clone() } }
}

@derive(temporal.WorkflowWorker)
pub fn approval(state: temporal.State<ApprovalState>) -> temporal.Served<Approval.Workflow> needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure } {
    provide { Approval.Live(state) } { Approval.serve()? }
}

// Worker
provide { temporal.Worker.Live, Greetings.Live, Greetings.Worker } {
    temporal.Worker.new("approvals")
        .register_workflow(approval_workflow)
        .register_activities(Greetings.activities())
        .run(at, identity, stop)?
}

// Client
let h = Approval.start("approval-1", "approvals", "Ann")?
h.approve("Bob")?
let who = h.approver()?
let said = h.run()?      // waits for the result
```

What each derive goes on, and what it is for:

| Derive | On | Writes |
|---|---|---|
| `ActivityDefinitions` | a service | typed calls for workflows, and what a worker registers |
| `WorkflowDefinition` | a service | the typed handle for clients |
| `WorkflowWorker` | the function that picks a layer | `approval_workflow`, to register |
| `WorkflowFunction` | a workflow without handlers | `hello_world_workflow`, to start and to register |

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
  arguments, calls the operation and encodes the result.

Each parameter of an operation is one activity argument, as it is on the
wire in every SDK. That lets us declare activities written in Go or Java,
which often take several arguments.

Workflows call activities explicitly, as in Rust:

```blood
Greetings.execute_greet(input, options)
```

The call is visibly a durable step, which can wait for hours or time out.
Passing the wrong input, or reading the result as the wrong type, is a
compile error. Options (timeouts and the retry policy) go on each call, as
in Rust, Python and .NET.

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
hand each call its own. `temporal.Activity.Live` is one layer, provided
beside the activities, that keeps a slot for each task being run and finds it
by the Blood task that asks. So call it from the activity's own task: a task
the activity forks has no slot, and asking from there stops the program.

Set `heartbeat_timeout` in the activity's options to have an attempt that
goes silent retried. The worker sends the first heartbeat at once and then
the latest one every 0.8 of the timeout, as the other SDKs do. If the
attempt fails, its answer carries any details not sent yet. Cancellation
isn't built, so a heartbeat never tells an activity to stop.

## Workflows

A workflow is one main function, and optionally handlers for signals, queries
and updates that share its state.

Workflow code reaches the engine with `needs { temporal.Workflow }`, rather
than a context parameter as in Go and Rust. A helper that schedules
activities or waits on timers declares the same need, like any other Blood
dependency.

A workflow takes one input. Rust requires this, and Python and .NET
recommend it, because a struct can gain fields compatibly and positional
arguments can't. A worker can also declare its workflows' inputs as one enum
with `@derive(temporal.WorkflowInput)` ([DESIGN.md](DESIGN.md#arguments)).

### Without handlers

A function is enough, as in Go and TypeScript:

```blood
@derive(temporal.WorkflowFunction)
pub fn hello_world(name: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure } {
    Greetings.execute_greet(name, temporal.ActivityOptions { start_to_close_timeout: std.time.seconds(10) })?
}
```

The derive writes `hello_world_workflow`, a definition that clients start and
workers register. A function can't be passed as a value carrying its name,
and nothing else can share its name, so the definition has its own.

### With handlers

A service lists the main function and the handlers, each marked with what it
is. A layer implements them. Clients need only the service, so the workflow
can be in another program or written in another language.

- `@temporal.run` marks the main function. There is exactly one.
- `@temporal.signal` marks a handler that returns nothing.
- `@temporal.query` marks one that reads the state and returns an answer. It
  can't wait or fail, which the compiler checks. If it changes the state, the
  workflow task fails.
- `@temporal.update` marks one that may change the state and returns an
  answer. A validator runs first, and can reject the update before anything
  is written to history.

A handler takes at most one input, for the same reason a workflow does. One
that can wait, for an activity or a timer, lists `temporal.Suspend` in its
`fails` row. This is the difference between `def` and `async def` in Python.

When a signal arrives while the main function waits, its handler runs before
the main function goes on. Handlers run in the order their signals came. If
the main function returns while a handler is still waiting, the handler is
dropped, as in the other SDKs.

### State

Handlers and the main function share a plain struct through
`temporal.State`:

| Call | Does |
|---|---|
| `state.read { s => .. }` | gives what the closure returns |
| `state.update { mut s => .. }` | changes the state, and gives what the closure returns |
| `state.wait_until { s => .. }?` | waits until the closure is true |

The struct starts from its fields' defaults. The other SDKs can also set it
from the workflow's input (`@WorkflowInit`, `#[init]`), before any handler
runs. That form isn't settled here.

Most SDKs let a method use fields directly. Ours can't: a handler that waited
runs again from its start, so the engine has to see each access and give it
the state it saw the first time. Rust's async handlers reach state through
closures too, `ctx.state(|s| ..)`.

### The function that picks the layer

`approval` in the example has two jobs. A derive can't name a layer, so
something has to say which one runs. And its `needs` row lists only
`temporal.Workflow`, so a layer that reads the clock doesn't compile:

```
rejected service_wiring: cannot provide layer `Approval.Live` in a non-entry function without holding its service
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
`bill.paid` to a shipping workflow is a compile error.
`Workflow.recv_signal("paid")` is the untyped form, returning payloads.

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

A branch can't use the workflow's state. It takes what it needs and returns a
result. The other SDKs allow it, but our engine runs one branch far ahead of
the next, so a branch would see changes too early. The compiler can't refuse
it, so the workflow task fails with a message that says what to do.

[concurrency.md](survey/concurrency.md) explains how this works in an engine
that can't pause a function, and what it costs.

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
failure the workflow raised itself.

A declared failure is a plain value, so it can't carry that. When a workflow
ends with one, the engine takes it to be an activity's if an activity gave the
workflow an equal one. So a workflow that catches an activity's failure and
raises a new, identical one is recorded as passing it on.

Blood doesn't allow a type parameter in a `fails` row, so only the derived
per-activity functions are typed. The generic `temporal.execute_activity`,
for an `ActivityDef` written by hand, fails with `temporal.Failure`.

## Workers

A worker has a task queue and the workflows and activities registered on it,
as in every SDK:

```blood
temporal.Worker.new("approvals")
    .register_workflow(approval_workflow)
    .register_workflow(hello_world_workflow)
    .register_activity(Greetings.activity_greet())
    .run(at, identity, stop)?
```

`register_activities(Greetings.activities())` registers all of a service's.

Registering says what to serve and under what name. The activities' layers
are still provided around the worker, because they can need the network, a
database or the clock. `run` fails before it polls if a name is registered
twice, or if nothing provides a registered activity:

```
workflow hello_world is registered twice
activity greet is registered, but nothing provides Greetings.greet
```

### Names

A name on the wire defaults to the Blood name: a function's or operation's
for activities, signals, queries and plain workflows, and the service's for a
workflow with handlers. There are two ways to change it.

For a name both sides should use, put it on the operation:
`@temporal.ActivityDefinitions(name: "Greet")`. Workflows, signals, queries
and updates need the same, which isn't settled.

For one registration, use `.named`, like Go's `RegisterOptions.Name`:

```blood
.register_workflow(hello_world_workflow)
.register_workflow(hello_world_workflow.named("OldHello"))   // still serve the old name
.register_activity(Letters.activity_greet().named("letter_greet"))
```

This also separates two services that have an operation of the same name, and
two implementations of one workflow. It doesn't change what a workflow
calls.

## Clients

The derive on a workflow's service writes `Approval.start(id, queue, input)`.
It returns a handle with a function for each operation: `h.approve("Bob")`
sends the signal, `h.approver()` asks the query, and `h.run()` waits for the
result. A wrong input, or a signal the workflow doesn't have, is a compile
error.

A plain workflow is started with `temporal.start(def, id, queue, input)`. Its
handle has `h.result()`, `h.signal(def, value)` and
`h.query(def, args)`, for `temporal.Signal` and `temporal.Query` constants
declared under the workflow's name. A signal or query without a value uses
`temporal.NoValue`, which sends no payload.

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

For a workflow written in another SDK, declare its service and leave out the
layer. Or give it a definition with a marker of your own, so that it too has
its own signals:

```blood
pub struct Shipping {}
pub const ship: temporal.WorkflowDef<Order, str, temporal.External<Shipping>> =
    temporal.WorkflowDef { name: "Ship", worker: temporal.External {} }
pub const packed: temporal.Signal<temporal.External<Shipping>, Box> = temporal.Signal { name: "packed" }
```

If it takes several arguments, give the definition a tuple of 2 to 6 as its
input and start it with `temporal.start_spread(def, id, queue, (a, b))`,
which sends one payload per element. `temporal.start` refuses a tuple.
`temporal.start_untyped(name, id, queue, payloads)` starts a workflow by
name alone, and its handle reads the result as JSON.

## Compared with the other SDKs

Which mistakes are caught at compile time:

| Mistake | Go | Java, .NET | TypeScript | Python | Rust | Blood |
|---|---|---|---|---|---|---|
| Wrong input to an activity or workflow | runtime | compile | compile | optional checker | compile | compile |
| Result read as the wrong type | runtime | compile | compile | optional checker | compile | compile |
| Signal sent to the wrong workflow | runtime | compile | runtime | optional checker | compile | compile |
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
