# trace_id

A client's trace ID reaches every activity that its call sets off, through the
workflow and its child. Nothing in the workflow mentions it.

| File | What |
|---|---|
| [`interceptors.blood`](interceptors.blood) | The interceptors: layers around the client, workflows and activities. They fit any workflow |
| [`trace_id.blood`](trace_id.blood) | An order that starts a local activity, an activity and a child workflow, and has a signal handler that starts another |
| [`trace_id_tests.blood`](trace_id_tests.blood) | Two clients with a trace each: in any order on our own server, and on a Temporal server |

The buyer's trace reaches the activities of the order and of its child, and the
friend's reaches the one that their signal starts. A handler hands on the trace
of its own signal, as `temporal.Workflow.headers()` in it are that signal's.

Go's [ctxpropagation](https://github.com/temporalio/samples-go/tree/dac9d7d5dd82683f60c2f8870d057ad25713f786/ctxpropagation)
and Python's [context_propagation](https://github.com/temporalio/samples-python/tree/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/context_propagation)
do the same with a value of the context.
[DEFINITIONS.md](../../docs/DEFINITIONS.md#interceptors) has the rest about
interceptors.
