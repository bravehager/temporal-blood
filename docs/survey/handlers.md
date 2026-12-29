# Survey: declaring and registering workflows and activities

Why workflows with handlers are declared, and workflows and activities
registered, the way [DEFINITIONS.md](../DEFINITIONS.md) describes.
[concurrency.md](concurrency.md) covers how handlers run. All of this has run
in a prototype, except where it says otherwise.

## What the SDKs agree on

Java, Python, .NET, Ruby and Rust declare a workflow as a class or struct with
one main function and named handlers that share its state. TypeScript has the
same parts as closures over local variables. Go receives signals from
channels. In every SDK, a worker has a task queue and a list of registered
workflows and activities.

| Part | Java | Rust | Blood |
|---|---|---|---|
| Interface | `@WorkflowInterface` | the struct | a service |
| Implementation | a class | `#[workflow_methods]` | a layer |
| Main function | `@WorkflowMethod` | `#[run]` | `@temporal.run` |
| Signal | `@SignalMethod` | `#[signal]` | `@temporal.signal` |
| Query | `@QueryMethod` | `#[query]` | `@temporal.query` |
| Update | `@UpdateMethod` | `#[update]` | `@temporal.update` |
| State | fields | fields | a struct, in `temporal.State` |
| Wait for state | `Workflow.await` | `wait_condition` | `state.wait_until` |
| Register a workflow | `registerWorkflowImplementationTypes` | `register_workflow` | `register_workflow` |
| Register activities | `registerActivitiesImplementations` | `register_activities` | `register_activity`, `register_activities` |

## Registering: what was tried

| Case | How | Tried |
|---|---|---|
| Several workflows on a worker | one `register_workflow` each | yes, also on Temporal's server |
| One activity, or all of a service's | `register_activity(Greetings.activity_greet())`, `register_activities(Greetings.activities())` | yes |
| Another name on the wire | `.named("...")` on either | yes |
| One workflow under two names, as when renaming it | register it twice, once `.named` | yes |
| Two implementations of one interface | a layer and function for each | yes |
| Two services with an operation of the same name | `.named` on one | yes |
| The same name twice | `run` fails: `workflow hello is registered twice` | yes |
| An activity nothing provides | `run` fails and names the operation | yes |
| Activities with dependencies | the layer's `needs`, as today | no |
| Calling a workflow implemented elsewhere | the service alone | it compiles |
| Dynamic workflows, activities and handlers | | not designed |

Not prototyped: updates and their validators, state from the input, names for
signals and queries, continue-as-new, and child
workflows started through a service.

## Forms that don't work

- **A derive on the state struct**, as in Rust. It can't see the functions.
- **A service that names a function for each handler**,
  `@temporal.signal(by: Greeting.approve) fn approve(input: ApproveInput)`. It
  works and needs no registration function, but says everything twice on one
  line. The derive can't read the function's signature or find it by name.
- **Attaching handlers inside the workflow**, as in TypeScript and Go. Blood
  can't keep functions in state that is shared.
- **Bodies in the service.** They can't use `temporal.Workflow`.

## What was decided

1. **A service and a layer**, as for activities, with a function between the
   layer and the worker.
2. **Plain functions stay** for workflows without handlers. That leaves two
   ways to declare a workflow.
3. **`recv` stays**, since it is Go's channels. `answer` goes, in favor of
   `@temporal.query`. A small workflow then needs a service to answer one
   query.
