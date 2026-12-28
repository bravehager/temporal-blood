# Survey: how Temporal's SDKs define workflows, activities and messages

How each official SDK declares workflows, activities, signals, queries and
updates, and how much of the contract between client, workflow and activity
its compiler checks. Checked against source at each SDK's latest release on
2026-12-28, plus one community library built on typed effects (at the
end). It is the baseline for the choices in
[DEFINITIONS.md](../DEFINITIONS.md).

| SDK | Release | Links below are relative to |
|---|---|---|
| Go | v1.53.0 | `https://github.com/temporalio/sdk-go/blob/v1.53.0/` |
| Java | v1.42.0 | `https://github.com/temporalio/sdk-java/blob/v1.42.0/temporal-sdk/src/main/java/io/temporal/` |
| TypeScript | v1.28.0 | `https://github.com/temporalio/sdk-typescript/blob/v1.28.0/packages/` |
| Python | 1.38.0 | `https://github.com/temporalio/sdk-python/blob/1.38.0/temporalio/` |
| .NET | 1.23.0 | `https://github.com/temporalio/sdk-dotnet/blob/1.23.0/src/Temporalio/` |
| Rust | v1.4.0 | `https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/` |

## At a glance

| | Go | Java | TypeScript | Python | .NET | Rust |
|---|---|---|---|---|---|---|
| Workflow is | function, `ctx` first | interface + impl | exported async function | class, `@defn` + `@run` | class, `[Workflow]` + `[WorkflowRun]` | struct + `#[workflow_methods]` |
| Default type name | function name | interface name | export name | class name | type name, leading `I` dropped | struct name |
| Inputs | many, untyped | many, typed | many, typed | many; typed only for one | many; one recommended | exactly one |
| Workflow calls an activity by | function value or string | typed stub | typed proxy | function or string | expression lambda | generated marker |
| Activity arguments checked at compile time | no, reflection at call time | yes | yes | by an optional checker, one argument only | yes | yes |
| Activity options | on the context | per stub | per proxy | per call | per call | per call |
| Signals | named channel, pulled | handler method | `defineSignal` + `setHandler` | handler method | handler method | handler method |
| Client signals by | string | stub method | definition or string | method or string | expression lambda | marker bound to the workflow |
| Queries read-only by | runtime (blocking fails) | docs | docs | docs | not async | `&self` |
| Updates and validators | yes | yes | yes | yes | yes | yes |
| Dynamic handlers | workflows, activities | all five | all five | all five | all five | none; untyped markers |
| Compile-time contract | none | arguments, results | workflows, activities; messages not tied to a workflow | optional checker | arguments, results | all of it, messages tied to their workflow |

## Per SDK

**Go.**
- A workflow is a function whose first parameter is `workflow.Context`. Its shape is checked by reflection at registration (`internal/internal_worker.go#L1156-L1200`).
- `ExecuteActivity(ctx, fnOrName, args...)` checks argument count and types by reflection when called, and skips the check for a string name (`internal/internal_activity.go#L228-L262`). Results are read into a pointer.
- Signals are named receive channels (`workflow/workflow.go#L460`), the only SDK to pull rather than call a handler.
- Queries and updates register handlers at runtime (`workflow/workflow.go#L696`, `#L711-L763`).

**Java.**
- `@WorkflowInterface` with one `@WorkflowMethod`, plus `@SignalMethod`, `@QueryMethod`, `@UpdateMethod` and `@UpdateValidatorMethod` on the same interface (`workflow/WorkflowInterface.java#L93`).
- Activities are called through a typed stub from `Workflow.newActivityStub(Iface.class, options)` (`workflow/Workflow.java#L64-L92`).
- Arguments and results are checked by the compiler; names and the one-workflow-method rule are checked at runtime.

**TypeScript.**
- A workflow is an exported function named by its export (`workflow/src/worker-interface.ts#L86-L99`).
- `proxyActivities<typeof activities>(options)` types activity calls (`workflow/src/workflow.ts#L741`).
- Signals, queries and updates are standalone definitions, `defineSignal<Args>(name)` and the like (`workflow/src/workflow.ts#L1431-L1467`), handled with `setHandler`. They aren't tied to a workflow, so a client can send any signal to any workflow handle.

**Python.**
- A class with `@workflow.defn` and one `@workflow.run` method, whose docstring recommends a single dataclass input (`workflow/_definition.py#L57-L150`).
- `@workflow.signal`, `@workflow.query` and `@workflow.update` (with `.validator`) on methods (`workflow/_handlers.py`).
- Typing comes from overloads that a static checker reads, for zero or one argument (`workflow/_activities.py#L377-L382`).

**.NET.**
- `[Workflow]` on a class with one `[WorkflowRun]`, `[WorkflowSignal]`, `[WorkflowQuery]`, `[WorkflowUpdate]` and `[WorkflowUpdateValidator(nameof(...))]` (`Workflows/`).
- Activities and clients use expression lambdas such as `wf => wf.RunAsync(x)`, so arguments and results are checked by the compiler (`Workflows/Workflow.cs#L542-L545`, `Client/TemporalClient.Workflow.cs#L30-L33`).
- A trailing `Async` is dropped from activity and signal names.

**Rust.**
- `#[workflow]` on a struct and `#[workflow_methods]` on its impl, with exactly one `#[run]` taking exactly one input. The macro takes the first parameter after the context (`macros/src/workflow_definitions.rs#L509-L524`).
- The macros generate marker types implementing `WorkflowDefinition`, `ActivityDefinition`, `SignalDefinition`, `QueryDefinition` and `UpdateDefinition`, each carrying its input and output types (`common-wasm/src/workflow_definition.rs#L7-L77`).
- A client's `handle.signal(S, input)` requires `S: SignalDefinition<Workflow = W::Run>`, so sending a signal to the wrong workflow doesn't compile (`client/src/workflow_handle.rs#L752-L762`).
- Queries take `&self`, so they can't change workflow state.
- `#[activity_definitions]` declares activities without implementing them, and an implementation can point at a declaration that the compiler checks it matches (`macros/src/lib.rs#L56-L65`).
- There are no dynamic handlers in v1.4.0.

## Where the SDKs differ

1. **Signals: handler callbacks or channels.** Go pulls from channels; the other five call handler methods.
2. **Messages: on the workflow, or standalone.** Java, Python, .NET and Rust declare them on the workflow; TypeScript defines them on their own; Go uses strings.
3. **Typed references or strings.** Go uses strings and function values; Java and TypeScript use stubs and proxies; Python and .NET use method references; Rust uses generated markers. Every SDK keeps an untyped escape hatch.
4. **One input or many.** Rust requires one; Python and .NET recommend one; Go, Java and TypeScript take many.
5. **How much the compiler sees.** Nothing in Go; arguments and results in Java and .NET; everything but message binding in TypeScript; an optional checker in Python; all of it in Rust.
6. **Where activity options live.** On the context in Go, the stub in Java and TypeScript, each call in Python, .NET and Rust.
7. **How queries stay read-only.** By docs in Java, Python and TypeScript; at runtime in Go; by not being async in .NET; by the type system in Rust.

## effect-temporal (community, Effect for TypeScript)

[effect-temporal](https://www.effect-temporal.com/) is Springbird's Temporal
integration for [Effect](https://effect.website/), a TypeScript library that
tracks errors and dependencies in types, as Blood does with `fails` and
`needs`. It is pre-1.0, MIT, at
[TeamSpringbird/effect-temporal](https://github.com/TeamSpringbird/effect-temporal),
and built on Effect's own unstable `effect/workflow`. Read on 2026-12-28 from
its guide pages ([activities](https://www.effect-temporal.com/guide/activities),
[declaring capabilities](https://www.effect-temporal.com/guide/declaring-capabilities),
[mailboxes](https://www.effect-temporal.com/guide/mailboxes),
[testing](https://www.effect-temporal.com/guide/testing),
[how it works](https://www.effect-temporal.com/reference/how-it-works));
its updates, queries, versioning and lint pages weren't read.

- **Definitions are separate from implementations.** `defineActivity("charge", { payload, success, error, options })`
  declares an activity with schemas and no Temporal dependency, and a worker
  binds an implementation with `handle(...)`. Workflows are declared with
  `Workflow.make(name, ...)` and their body attached separately. The name
  string is the wire identity, so renaming a variable changes nothing.
- **Workflows call activities directly** (`yield* Reserve(input)`), typed in
  and out, with options from the declaration rather than the call.
- **Declared errors are typed and not retried.** An activity's error schema
  (typically a tagged struct) crosses as a non-retryable ApplicationFailure
  with the encoded value in its details, and lands in the workflow's typed
  error channel. Anything undeclared is a retryable failure, and after
  retries run out the workflow sees a defect.
- **One engine service.** Workflow code needs only `WorkflowOps`; the worker
  provides the Temporal implementation and tests provide an in-memory one
  (`makeTestWorkflowOps`).
- **Messages are pulled.** Mailboxes (`take`, `poll`) for repeated signals,
  deferreds for one-shot signals, updates the workflow `take`s and answers
  once, and state cells (`set`) that clients read as queries, even after the
  run closes.
- **Determinism is enforced at runtime:** the scheduler, clock and random
  number generator are replaced inside workflows, plus a lint rule. Nothing
  in the types stops a workflow from using a non-deterministic service.
