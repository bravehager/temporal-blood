# A worker for omes

[omes](https://github.com/temporalio/omes) is Temporal's load generator. Its scenarios start one workflow, `kitchenSink`, which does what its input tells it to. This is that workflow and its activities in Blood, so that omes can drive our SDK. It is from a trial, and covers what is simple.

omes knows a fixed list of languages, so start the worker first and then the scenario. `--run-id` names the task queue, `omes-<run-id>`:

```sh
tools/dev-server.sh &
blood build temporal.omes.worker.main -o build/omes-worker
build/omes-worker worker --task-queue omes-try1 --server-address 127.0.0.1:7233 &
omes run-scenario --run-id try1 --scenario workflow_with_single_noop_activity
```

omes itself isn't here. Build it with Go 1.26.5 or later, from the module `github.com/temporalio/omes` at `v0.0.0-20261229180052-cbcd30d322ce`. Its Go worker is two modules of their own, `workers/go` and `workers/go/harness/api`, which go in the folders of those names.

## What it skips

The SDK has no way to do these. The worker logs a warning and goes on, as omes' own workers do. Look for `skipped, as the SDK can't do it` in its log before you trust a run:

- Changing search attributes, or setting them on a child or on the next run
- An activity's priority, fairness key and task queue
- Describing a workflow, updating with a start, and waiting for one run to end
- Nexus and standalone activities, which are out of scope

Two things differ from the other workers, because a branch of `temporal.all` can't use the workflow's state and always runs to its end:

- In a concurrent set, actions that set the state go first, and those that wait for it go last, one by one.
- When one action of a concurrent set ends the workflow, the others still finish first.

## Bugs it found

With local activities turned on, the fuzzer found a workflow that can't be replayed: a local activity runs in a branch of `temporal.all` or `temporal.both` beside an ordinary activity, and an update's handler runs one of its own at the same time. Both are canceled after a timer, once they have ended. The next replay fails with `history has a result of local activity .., but the workflow code did not start it`, each time. `repro.blood` does the same without omes, and prints `failed` for as long as the bug is there:

```sh
blood run temporal.omes.repro.main 7233
```

With ten workflows at once, `throughput_stress` sometimes stops for 30 seconds. The client makes at most ten short calls at a time (`few` in `pkg/temporal/frontend_grpc.blood`). Ten activities that each wait for a query of their workflow use them all, so the worker can't send the answers. Run this a few times against our server, which is fast enough to show it. It happened in 3 of 9 runs:

```sh
omes run-scenario --run-id try1 --scenario throughput_stress --iterations 10 --max-concurrent 10 --timeout 20s \
  --option nexus-enabled=false --option sleep-time=10ms --option visibility-count-timeout=1s
```

A run that doesn't stop ends with `expected at least 140 workflows in visibility`, since the SDK can't give a child the search attribute that omes counts by.

## Files

| | |
|---|---|
| `kitchen_sink.blood` | the workflow |
| `activities.blood` | the activities, and what a client does from one |
| `wire.blood` | reads omes' messages, which come as JSON or as binary protobuf |
| `repro.blood` | the bug above, by itself |
| `gen/fields.blood` | the messages' fields, for the binary form. `gen-fields.py` says how it is made |
