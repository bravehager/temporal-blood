# Defining workflows and activities

How workflows, activities, signals and queries are declared, and why it is
done this way. It will change as we port more of Temporal's samples.
Comparisons with other SDKs come from the [definitions survey](survey/definitions.md).

One rule governs the design. Behavior follows Temporal: what is retried,
when a failure reaches the workflow, what goes on the wire, how names
default, where options go. Blood only changes how the code is written.
Where we depart from the other SDKs, it is because our execution model
requires it, and the section says why.

## Example

The Rust SDK's
[hello world](https://github.com/temporalio/sdk-rust/tree/v1.4.0/crates/sdk/examples/hello_world),
abridged:

```rust
#[workflow]
#[derive(Default)]
pub struct HelloWorldWorkflow;

#[workflow_methods]
impl HelloWorldWorkflow {
    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>, name: String) -> WorkflowResult<String> {
        let greeting = ctx.execute_activity(
            GreetingActivities::greet, name,
            ActivityOptions::start_to_close_timeout(Duration::from_secs(10)),
        ).await?;
        Ok(greeting)
    }
}

pub struct GreetingActivities;

#[activities]
impl GreetingActivities {
    #[activity]
    pub async fn greet(_ctx: ActivityContext, name: String) -> Result<String, ActivityError> {
        Ok(format!("Hello, {}!", name))
    }
}

// worker
WorkerOptions::new("hello-world")
    .register_workflow::<HelloWorldWorkflow>()?
    .register_activities(GreetingActivities)

// client
client.start_workflow(HelloWorldWorkflow::run, "Temporal".to_string(), opts).await?
```

The same program in Blood ([samples/hello_world](../samples/hello_world/README.md)):

```blood
@derive(temporal.ActivityDefinitions)
pub service Greetings {
    fn greet(name: str) -> str;
}

pub layer Greetings.Live: Greetings {
    fn greet(name: str) -> str { "Hello $name!" }
}

@derive(temporal.WorkflowDefinition)
pub fn hello_world(name: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure } {
    Greetings.execute_greet(name, temporal.ActivityOptions { start_to_close_timeout: std.time.seconds(10) })?
}

// worker
provide { Greetings.Live, Greetings.Worker, temporal.Activity.Live } { temporal.run_worker(at, hello_world_workflow, "hello-world", identity, stop)? }

// client
temporal.start(hello_world_workflow, "hello-world-workflow-id", "hello-world", "Temporal")?.result()?
```

The names follow from two things Blood fixes. A derive names what it
writes after its target, so the workflow's definition is
`hello_world_workflow`, not `hello_world`: a function can't be passed as a
value carrying its name, and no other item can share it. And a trait can't
share a name with a service, so the derives are
`temporal.WorkflowDefinition` and `temporal.ActivityDefinitions` (Ruby's
`Workflow::Definition` and `Activity::Definition`), leaving
`temporal.Workflow` for the engine.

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
- `Greetings.Worker`, an `Activities` layer that routes an activity task
  named `greet` to `Greetings.greet`, decoding the arguments and encoding
  the result.

Each parameter of an operation is one activity argument, as it is on the
wire in every SDK. That lets us declare activities written in Go or Java,
which often take several arguments.

Workflows call activities explicitly, as in Rust:

```blood
Greetings.execute_greet(input, options)
```

The call is visibly a durable step, which can wait for hours or time out.
Passing the wrong input, or reading the result as the wrong type, is a
compile error. Options (timeouts, task queue, retry policy) go on each call,
as in Rust, Python and .NET.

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

## Workflows

`@derive(temporal.WorkflowDefinition)` on a function makes it a workflow.
Its name defaults to the function's name, as in Go and TypeScript. Blood
allows no derive attributes on a function, so the override is on the
definition, `hello_world_workflow.named("...")`, as Go's is at registration
(`RegisterOptions.Name`). A definition carries its worker's dispatch, so a
worker registers it by being handed it, and a test runs it with
`temporal.testing.execute_locally`.

A workflow takes one input. Rust requires this, and Python and .NET
recommend it, because a struct can gain fields compatibly and positional
arguments can't. A worker can also declare its workflows' inputs as one enum
with `@derive(temporal.WorkflowInput)` ([DESIGN.md](DESIGN.md#arguments)).

Workflow code reaches the engine with `needs { temporal.Workflow }`, rather
than a context parameter as in Go and Rust. A helper that schedules
activities or waits on timers declares the same need, like any other Blood
dependency.

Determinism is still checked at compile time. The worker calls workflow
code from a pure trait method that provides only the engine, so a workflow
that reads the clock doesn't compile:

```
rejected service_wiring: this call needs `std.sys.Clock`, which the enclosing definition does not hold
```

The other SDKs check determinism at runtime or with an optional checker.

## Signals

A signal is a constant under its workflow's name:

```blood
pub const bill.paid: temporal.Signal<bill.Workflow, Receipt> = temporal.Signal { name: "paid" }
```

`bill.Workflow` is the marker type `@derive(temporal.WorkflowDefinition)`
writes for `bill`. It is also the `W` of the `WorkflowHandle<O, W>` that
`temporal.start` returns, so sending `bill.paid` to a shipping workflow is a
compile error, as in Rust, and so is sending it something other than a
`Receipt`:

```blood
let h = temporal.start(bill_workflow, id, queue, invoice)?
h.signal(bill.paid, receipt)?
```

A signal without a value carries `temporal.NoValue`:
`temporal.Signal<bill.Workflow, temporal.NoValue>`, sent with
`h.signal(bill.closed, temporal.NoValue {})`. It goes out with no payload,
as in the other SDKs.

A workflow receives signals by pulling them:
`temporal.Workflow.recv(bill.paid)?` returns the next one in delivery order,
or suspends until one arrives. Go works this way. Java, TypeScript,
Python, .NET and Rust instead call a handler method when a signal arrives.
A signal whose value isn't a `Receipt` is skipped, as Go and Python do.
`Workflow.recv_signal("paid")` is the untyped form, returning payloads.

We can't use handlers because our engine re-runs the workflow function from
the start on each workflow task ([DESIGN.md](DESIGN.md#how-a-workflow-runs)). There is no long-lived
workflow object for a handler to change. Delivery order, buffering and
signal-with-start are the server's and work as usual.

## Queries

A query is a constant like a signal, with the type of its argument and of
its answer:

```blood
pub const bill.status: temporal.Query<bill.Workflow, temporal.NoValue, Status> = temporal.Query { name: "status" }
```

A workflow says how to answer it as it runs, once before it first waits and
again after each change the answer should show:

```blood
while left > 0 {
    temporal.Workflow.answer(bill.status) { _ => Status { owed: left } }
    left -= temporal.Workflow.recv(bill.paid)?.cents
}
temporal.Workflow.answer(bill.status) { _ => Status { owed: 0 } }
```

The closure takes the query's argument and can read the workflow's
variables. It runs at once, and only when the worker is answering that
query: the worker re-runs the workflow to its latest point and returns the
last answer set. Without a query to answer, the call does nothing. Go's
`SetQueryHandler` registers a function once and calls it later; Blood can't
store a closure that captures, so here the workflow sets the answer again.
The closure can't fail. An argument of the wrong type fails the query, and
so does a query the workflow never answers, with a message listing those it
does. The workflow is unaffected either way. `__stack_trace` always fails.

A client asks with

```blood
let status = h.query(bill.status, temporal.NoValue {})?
let status = h.query(bill.status, temporal.NoValue {}, reject: .NotOpen)?
```

`reject` refuses to ask a workflow that has closed (`.NotOpen`), or that
closed other than by completing (`.NotCompletedCleanly`). `query` fails with
`temporal.QueryError` if the query is rejected or fails, and `temporal.Error`
if the call does. It waits for a worker, even when the workflow has closed.
A test that runs its worker in the same task uses `h.start_query`, then
`answer()` once the worker has run.

To a client, a query behaves as in any SDK: the answer reflects every event
before it, and nothing is written to history. One case differs from a
running workflow: events that arrived just before a workflow was terminated,
and that no workflow task showed it, aren't in its answers.

## Updates

Not supported. They would be pulled like signals: the workflow receives
a request and replies once. A validator would run first and could reject the
update without writing to history, as Temporal specifies.

## Clients

`temporal.start(def, id, queue, input)` returns a handle typed by the
workflow, as in Rust. `h.signal(def, value)` and `h.result()` are checked
against it.

A workflow written in another SDK gets a definition with a marker of your
own, so that it too has its own signals:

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
