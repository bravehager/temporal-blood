# The programming model

How workflows and activities are written, registered and called. This is the
one description of the model. The surveys hold the research behind it:
[definitions](survey/definitions.md), [handlers](survey/handlers.md),
[concurrency](survey/concurrency.md) and
[cancellation](survey/cancellation.md).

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
| Workflows as plain functions | built |
| `Workflow.recv`, clients, signals and queries from a client | built |
| Workflows with signal and query handlers, `temporal.State` | built |
| `temporal.Worker`, `register_workflow`, `register_activity` | built |
| `temporal.all`, `temporal.both` | prototyped |
| Updates, validators, state from the input | designed only in outline |
| Cancellation | designed; built in the server, not the SDK |
| Child workflows, continue-as-new, dynamic handlers | not part of the model yet |

Prototyped means that it ran in a trial version, which isn't in this
repository. [handlers_tests.blood](../tests/handlers_tests.blood) has the
example below and more workflows with handlers.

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
    @temporal.run    fn run(name: str) -> str fails { temporal.Suspend, temporal.Failure };
    @temporal.signal fn approve(by: str);
    @temporal.query  fn approver() -> Option<str>;
}

pub struct ApprovalState { pub approver: Option<str> = .None }

pub layer ApprovalWorkflow.Live(state: temporal.State<ApprovalState>): ApprovalWorkflow needs { temporal.Workflow } {
    fn run(name: str) -> str fails { temporal.Suspend, temporal.Failure } {
        state.wait_until { s => s.approver.is_some() }?
        Greetings.execute_greet(name, temporal.ActivityOptions { start_to_close_timeout: std.time.seconds(10) })?
    }
    fn approve(by: str) { state.update { mut s => s.approver = .Some(by.clone()) } }
    fn approver() -> Option<str> { state.read { s => s.approver.clone() } }
}

@derive(temporal.WorkflowWorker)
pub fn approval(state: temporal.State<ApprovalState>) -> temporal.Served<ApprovalWorkflow.Workflow> needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure } {
    provide { ApprovalWorkflow.Live(state) } { ApprovalWorkflow.serve()? }
}

// Worker
provide { temporal.Worker.Live, Greetings.Live, Greetings.Worker } {
    temporal.Worker.new("approvals")
        .register_workflow(approval_workflow)
        .register_activities(Greetings.activities())
        .run(at, identity, stop)?
}

// Client
let h = temporal.start_workflow(ApprovalWorkflow.definition(), "Ann", id: "approval-1", task_queue: "approvals")?
h.approve("Bob")?
let who = h.approver()?
let said = h.result()?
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
hand each call its own. `temporal.Activity.Live`, part of
`temporal.Worker.Live`, is one layer that keeps a slot for each task being run and finds it
by the Blood task that asks. So call it from the activity's own task: a task
the activity forks has no slot, and asking from there stops the program.

Set `heartbeat_timeout` in the activity's options to have an attempt that
goes silent retried. The worker sends the first heartbeat at once and then
the latest one every 0.8 of the timeout, as the other SDKs do. If the
attempt fails, its answer carries any details not sent yet. The SDK ignores
a reply that says the activity was canceled, since
[cancellation](#cancellation) isn't built in it yet.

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

- `@temporal.run` marks the main function. There is exactly one. It can
  return nothing, and the workflow then completes without a payload.
- `@temporal.signal` marks a handler that returns nothing and can't fail. It
  catches its activities' failures itself, as in Rust, since no one is there
  to receive them. The compiler refuses one that lists a failure other than
  `temporal.Suspend`.
- `@temporal.query` marks one that reads the state and returns an answer. It
  can't wait or fail, which the compiler checks. If it changes the state or
  starts an activity or a timer, the workflow task fails.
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

A signal whose input can't be read fails the workflow task, as in Rust: the
workflow waits for a worker that can read it. A query whose input can't be
read fails by itself. A signal without a handler is kept, and the main
function or a handler can receive it with [`recv`](#receiving-signals-in-order).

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

`wait_until` can serve as a lock between handlers: wait until nobody has it,
then take it in an `update`. Nothing else runs in between.

Don't change the state in a `defer`. It also runs each time a wait stops the
function, and the engine then fails the workflow task. Undo such a change
after the wait, and in a `catch`.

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
`Workflow.recv_signal("paid")` is the untyped form, returning payloads.

### Queries without a handler

A workflow that is a plain function answers a query with
`temporal.Workflow.answer(bill.status) { _ => .. }`, for a `temporal.Query`
constant. It calls it again when the answer changes.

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

## Cancellation

A client asks a workflow to stop with `h.cancel("changed my mind")?`. From
then on every wait in the workflow raises `temporal.Canceled`: a sleep, an
activity, a signal or a state. If the workflow lets it through, it closes as
Canceled, and the client's `h.result()` raises `temporal.Canceled` too. A workflow that waits lists it:

```blood
@derive(temporal.WorkflowFunction)
pub fn fulfill(order: str) -> str needs { temporal.Workflow } fails { ShipError, temporal.Suspend, temporal.Canceled, temporal.Failure } {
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

The other examples here leave `temporal.Canceled` out, because today's code
doesn't have it.

- It is a failure of its own. Code that handles a failed activity by catching
  `temporal.Failure` can't swallow a cancellation by accident.
- It lasts. Cleanup that waits goes in `provide { temporal.Workflow.Detached }`,
  which nothing cancels. Don't put it in a `defer`: that also runs each time
  the workflow stops to wait, and the engine then fails the workflow task.
- A workflow closes as Canceled only if a client asked. Raised without that,
  `temporal.Canceled` fails the workflow.

`cancellation` in an activity's options says what a cancel does to it:

| | Asks the activity to stop | The workflow |
|---|---|---|
| `TryCancel` (default) | yes | goes on at once |
| `WaitCompleted` | yes | waits to see how the activity ends |
| `Abandon` | no | goes on at once |

`stoppable()` in the example uses `WaitCompleted`. With the default, it could
refund an order that ships anyway. An activity finds out from its
heartbeats, so one that doesn't send any never does.

A workflow can also cancel part of its own work: one timer or activity with
`cancel` on its handle, or everything started inside
`provide { temporal.Workflow.In(scope) }` by canceling the scope. A branch of
`temporal.all` can cancel only what it started itself.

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
activity greet is registered, but nothing provided runs samples.Greetings.greet: provide its service's Worker layer
```

An `External` workflow has no code here, so registering one doesn't compile.

As in Rust and Python, a worker polls only for what is registered on it. One
with workflows alone leaves activity tasks to other workers, and one with
nothing registered doesn't start.

The layers go in any order. `temporal.Worker.Live` is there once, and each
service adds its own two:

```blood
provide { temporal.Worker.Live, Greetings.Live, Greetings.Worker, Letters.Live, Letters.Worker } {
```

Tests that run activities without a worker, such as
`temporal.testing.execute_locally`, provide the same layers and register
nothing. They fail at once if a workflow calls an activity nobody provides,
as Go's test environment does, where a worker would retry it.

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

`temporal.start_workflow` takes the workflow, its input, and an ID and task
queue, as in Rust and Python:

```blood
let h = temporal.start_workflow(ApprovalWorkflow.definition(), "Ann", id: "approval-1", task_queue: "approvals")?
let g = temporal.start_workflow(hello_world_workflow, "Ann", id: "hello-1", task_queue: "approvals")?
```

A workflow with handlers is given as `ApprovalWorkflow.definition()`, which
the derive on its service writes. The other SDKs pass the class or its main
function, but a Blood function can't be passed as a value that knows its
workflow.

The handle's `result()` waits for the result. The handle of a workflow with
handlers also has a function for each of them, as in Java: `h.approve("Bob")`
sends the signal and `h.approver()` asks the query. So a handler can't be
named `result` or `cancel`. A wrong input, or a signal the workflow doesn't
have, is a compile error. The main function's own name, `h.run()`, does the
same as `h.result()`, because a derive can't leave one operation out.

`temporal.get_workflow_handle(ApprovalWorkflow.definition(), "approval-1")`
gives the handle of a workflow that is already started. A workflow whose main
function takes nothing is started with `temporal.NoValue {}`.

The handle of a plain workflow, which is also the `handle` field of the other
kind, has `h.signal(def, value)` and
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
its own signals. The definition's type says what the workflow takes, the
handle clients get, and who runs it:

```blood
pub struct Shipping {}
pub const ship: temporal.WorkflowDef<Order, temporal.WorkflowHandle<str, temporal.External<Shipping>>, temporal.External<Shipping>> =
    temporal.WorkflowDef { name: "Ship", worker: temporal.External {} }
pub const packed: temporal.Signal<temporal.External<Shipping>, Box> = temporal.Signal { name: "packed" }
```

If it takes several arguments, give the definition a tuple of 2 to 6 as its
input and start it with
`temporal.start_workflow_spread(def, (a, b), id: .., task_queue: ..)`, which
sends one payload per element. `temporal.start_workflow` refuses a tuple.
`temporal.start_workflow_untyped(name, payloads, id: .., task_queue: ..)`
starts a workflow by name alone, and its handle reads the result as JSON.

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
