# hello_world

| File | What |
|---|---|
| [`hello_world.blood`](hello_world.blood) | The port: the activity, the workflow, and the worker's dispatch |
| [`worker.blood`](worker.blood), [`starter.blood`](starter.blood) | Go's `worker/main.go` and `starter/main.go`, as programs |
| [`restarting_worker.blood`](restarting_worker.blood) | The worker once more, started again when it crashes. Go's sample has none |
| [`hello_world_tests.blood`](hello_world_tests.blood) | The Go sample's tests, one for one |
| [`go/`](go/) | The original Go sample, unmodified (Apache-2.0; [`go/LICENSE`](go/LICENSE)) |

Ported from Go's
[helloworld](https://github.com/temporalio/samples-go/tree/dac9d7d5dd82683f60c2f8870d057ad25713f786/helloworld),
whose source is in [`go/`](go/), unmodified.

| | Go | Blood |
|---|---|---|
| Activity | `func Activity(ctx context.Context, name string) (string, error)` | `@derive(temporal.ActivityDefinitions) service Greetings { fn greet(name: str) -> str; }`, implemented by the `Greetings.Live` layer |
| Workflow | `func Workflow(ctx workflow.Context, name string) (string, error)` | `@derive(temporal.WorkflowFunction) fn hello_world(name: str) -> str needs { temporal.Workflow }` |
| Calling the activity | `workflow.ExecuteActivity(ctx, Activity, name).Get(ctx, &result)`, options set on `ctx` | `Greetings.execute_greet(name, options)?` |
| Argument and result types | checked by reflection when called | checked by the compiler |
| Registering | `w.RegisterWorkflow(Workflow)`, `w.RegisterActivity(Activity)` | `temporal.Worker.new(queue).register_workflow(hello_world_workflow).register_activity(Greetings.activity_greet())`, with `temporal.Host`, a client, `Greetings.Live` and `Greetings.Worker` provided |
| Names on the wire | `Workflow`, `Activity` (the function names) | `hello_world`, `greet` (the function and operation names); `.named(...)` and `@temporal.ActivityDefinitions(name: ...)` rename them |

The tests:

| Go test | What it checks | Blood test |
|---|---|---|
| `Test_Workflow` | The workflow returns the activity's result, with the activity mocked by `env.OnActivity(...).Return(...)` in the in-process test environment | "the workflow returns its activity's result": provides a fake `Greetings` layer and runs `hello_world_workflow` with `temporal.testing.execute_locally` |
| `Test_Activity` | The activity's output, in the activity test environment | "the activity greets by name": calls `Greetings.greet` under `Greetings.Live` |
| `Test_Using_DevServer` | The whole sample on a dev server the test starts | "the workflow runs on a dev server" (tagged `live`): uses a running dev server instead of starting one |
| `TestReplayWorkflowHistoryFromFile` ([replay_test.go](go/replay_test.go)) | A history recorded by the Go SDK ([helloworld.json](go/helloworld.json)) replays without nondeterminism | Not ported yet: it needs a decoder for Temporal's JSON history format |

Not shown by the tests, because it's a compile error rather than a test
failure: `hello_world` can't read the clock, the network or randomness. In
Go that is caught at runtime, or with the optional `workflowcheck` tool.
