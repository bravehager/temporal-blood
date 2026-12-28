# Defining workflows and activities

This is the API for declaring workflows, activities, signals and queries:
partly built, the rest planned. "Built so far" lists which is which. It is v0: we expect to revise it as we port the official samples,
which TESTING.md (not yet written) will plan. Comparisons with other SDKs
come from the [definitions survey](survey/definitions.md).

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

The same program in Blood, as built (samples/hello_world):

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
provide { Greetings.Live, Greetings.Worker } { temporal.run_worker(at, hello_world_workflow, "hello-world", identity, stop)? }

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

- per operation, a typed call for workflows, `Greetings.execute_greet(name, options)`;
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

## Failures

Retries work as in every Temporal SDK. A failed activity is retried under
its retry policy unless the failure is non-retryable: raised with the
non-retryable flag, or with a type listed in the policy's
`non_retryable_error_types`. The workflow sees the failure when retries run
out, or immediately if it is non-retryable.

What Blood adds is a typed failure on the workflow side. An operation
declares its failures, for example
`fn charge(inv: Invoice) -> Receipt fails { ChargeError }`. On the worker, a
`ChargeError.CardDeclined { code }` is sent as an ApplicationFailure with
type `CardDeclined` and the encoded value as its details, which is what Java
and Python send for an exception. In the workflow, the handle knows the
failure type, so the value is decoded back into `ChargeError`. In other SDKs
the workflow receives a generic activity failure and compares type-name
strings.

Failures the activity didn't declare arrive as `temporal.Failure`: timeouts,
cancellation, an unknown activity type, a failure type from a worker running
different code. The compiler requires the workflow to handle them or pass
them on.

Blood doesn't allow a type parameter in a `fails` row, so a generic call
can't raise `ChargeError` directly. There are two ways to write the call:

```blood
// Generic: declared failures come back as a value.
match temporal.execute_activity(charge, inv, options)? {
    .Ok(receipt) => ...,
    .Err(.CardDeclined { code }) => ...,
    .Err(.PaymentsDown) => ...,
}

// Per activity, written by the derive: failures are caught by name.
let receipt = Billing.execute_charge(inv, options) catch {
    ChargeError.CardDeclined { code } => ...,
    _ => ?,
}
```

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
arguments can't. This replaces the enum written by
`@derive(temporal.WorkflowInput)` (DESIGN.md §4.2).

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

A workflow receives signals by pulling them:
`temporal.Workflow.recv(billing.paid)?` returns the next signal in delivery
order, or suspends until one arrives. Go works this way. Java, TypeScript,
Python, .NET and Rust instead call a handler method when a signal arrives.

We can't use handlers because our engine re-runs the workflow function from
the start on each workflow task (DESIGN.md §4). There is no long-lived
workflow object for a handler to change. Delivery order, buffering and
signal-with-start are the server's and work as usual.

A signal's definition names its workflow, so sending `billing.paid` to a
shipping workflow is a compile error, as in Rust.

## Queries

A workflow sets the current answer to a query as it runs:
`temporal.Workflow.set_query(billing.status, s)`. To answer a query, the
worker re-runs the workflow to its latest point and returns the last answer
set. This is close to Go's `SetQueryHandler`, where the workflow registers a
function over its current state. To a client, a query behaves as in any SDK:
it reads the workflow's state and writes nothing to history.

Queries aren't built yet, and our server doesn't serve `QueryWorkflow`.

## Updates

Not planned for v0. They would be pulled like signals: the workflow receives
a request and replies once. A validator would run first and could reject the
update without writing to history, as Temporal specifies.

## Clients

`temporal.start(def, id, input, options)` returns a handle typed by the
workflow, as in Rust. `h.signal(billing.paid, p)`, `h.query(billing.status)`
and `h.result()` are checked against it.

## Compared with the other SDKs

Which mistakes are caught at compile time:

| Mistake | Go | Java, .NET | TypeScript | Python | Rust | Blood |
|---|---|---|---|---|---|---|
| Wrong input to an activity or workflow | runtime | compile | compile | optional checker | compile | compile |
| Result read as the wrong type | runtime | compile | compile | optional checker | compile | compile |
| Signal sent to the wrong workflow | runtime | compile | runtime | optional checker | compile | compile |
| Activity failure read as the wrong type | runtime | runtime | runtime | runtime | runtime | compile |
| Workflow reads the clock, network or randomness | optional checker | Java: beta checker | bundle isolation | sandbox | runtime detector | compile |

## Built so far

- `needs { temporal.Workflow }`: the `Workflow` service (`core.blood`),
  provided by the `Workflow.On(engine)` layer inside `WorkflowSet.run`.
  Purity holds: a workflow that reads the clock doesn't compile.
- `@derive(temporal.WorkflowDefinition)` and
  `@derive(temporal.ActivityDefinitions)` (`derives.blood`), as described
  above, with the name overrides. An operation's declared failures (an
  enum) go out with the variant's name as the failure type, so a retry
  policy's `non_retryable_error_types` can name them.
- `temporal.WorkflowDef<I, O, W>` (`definitions.blood`), which the workflow
  derive writes and which can be written by hand with `temporal.External {}`
  for a workflow another program implements. `ActivityDef<I, O>` with
  `temporal.execute_activity` and `ActivityDef.serve`, for activities a
  service doesn't declare, and `temporal.execute_untyped_activity` for the
  string form.
- `temporal.start(def, id, queue, input)` returning a typed
  `WorkflowHandle<O>`, and `WorkflowHandle.result()`.
- `temporal.testing.execute_locally(def, input)` (`pkg/testing/local.blood`),
  which runs a workflow in process with time skipped to each timer, under
  whatever `Activities` the test provides.

The first port, Go's helloworld, uses these; see
[samples/hello_world/README.md](../samples/hello_world/README.md).
`pkg/testing/definitions_tests.blood` covers the rest: renames,
multi-argument activities, an activity type no worker serves.

Not built: typed failures on the workflow side (the workflow sees a
declared failure as `temporal.Failure` with the variant's name), activity info (the attempt number, heartbeats),
typed signals and queries, and the signal-to-workflow binding in client
handles. Two probes stand in for typed failures and signals:

- [`definitions_probe_tests.blood`](../pkg/temporal/definitions_probe_tests.blood):
  a signal definition tied to its workflow.
- [`failures_probe_tests.blood`](../pkg/temporal/failures_probe_tests.blood):
  a failure raised on the worker, sent as a type name with details, and
  caught by name in the workflow; an undeclared failure arriving untyped.

Written into code, the mistakes in the table above give:

```
rejected type_mismatch: expected `Signal<Shipping, ?0>`, found `Signal<Billing, Receipt>`
rejected type_mismatch: expected `Invoice`, found `Receipt`
rejected type_mismatch: expected `Activity<?0, Invoice>`, found `Activity<Invoice, Receipt>`
rejected service_wiring: this call needs `std.sys.Clock`, which the enclosing definition does not hold
rejected non_exhaustive_match: this `catch` does not cover every case of `temporal.Failure`
```

## Open questions

1. Which failure call is the default: the generic `Result` or the derived
   per-activity function. Also, what the failure type is for an operation
   that declares none.
2. Where signal and query definitions are declared. They could be
   operations on a service the workflow derive reads, as Java puts them on
   the workflow interface, or constants the derive ties to the workflow.
3. How to call a multi-argument workflow written in another SDK.

## What remains to change

| Now | Planned |
|---|---|
| Every activity failure is `temporal.Failure` | Declared failures are typed |
| `@derive(temporal.WorkflowInput)` enum, still used by the demo | Removed once the demo moves to `@derive(temporal.WorkflowDefinition)` |
| Activities see no attempt number or heartbeat | Activity info, as the other SDKs give it |
| `Workflow.recv_signal("add")` returns payloads | `recv(def)` returns the signal's type |
| No queries | `set_query`, answered by re-running the workflow |
