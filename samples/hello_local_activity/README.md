# hello_local_activity

| File | What |
|---|---|
| [`hello_local_activity.blood`](hello_local_activity.blood) | The port: a workflow that calls one local activity |
| [`hello_local_activity_tests.blood`](hello_local_activity_tests.blood) | Our tests; the Python sample has none |
| [`python/`](python/) | The original Python sample, unmodified (MIT; [`python/LICENSE`](python/LICENSE)) |

Ported from Python's
[hello_local_activity](https://github.com/temporalio/samples-python/blob/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/hello/hello_local_activity.py):
the worker that runs the workflow also runs its activity, without a task from
the server.

| | Python | Blood |
|---|---|---|
| Activity | `@activity.defn def compose_greeting` | `@derive(temporal.ActivityDefinitions) service Greetings` and a layer |
| Workflow | `@workflow.defn class GreetingWorkflow` | `@derive(temporal.WorkflowFunction) fn greeting` |
| The call | `workflow.execute_local_activity(compose_greeting, ..)` | `Greetings.execute_local_compose_greeting(..)` |
| Timeout | `start_to_close_timeout=timedelta(seconds=10)` | `close_timeouts: .StartToClose(std.time.seconds(10))` |

Not ported: `main`, which connects to a server and runs the workflow once.
