# Working notes

Where the work stands on 2026-12-29, for picking it up on another machine. This file is only for this branch: main keeps no plans.

## Branches

Snapshots of unfinished work. None is reviewed, and some hold temporary test files (`zz_*`). Most start from older versions of main.

| Branch | Work |
|---|---|
| `wip/updates` | Workflow updates |
| `wip/start-options` | Reuse and conflict policies, workflow timeouts and retries, start delay |
| `wip/concurrent-worker` | Several workflow tasks at once in one worker |
| `wip/reset-and-list` | Reset, and filters for listing |
| `wip/patching` | Patching, and `each_upgrade` for tests |
| `wip/designs` | Four designs in `docs/survey`: local activities, child workflows, payload conversion, sticky execution |

## Order

1. Merge updates. Review what it persists: Temporal keeps an update that isn't accepted in memory only.
2. Remove the avoidable copies and searches on long histories.
3. Merge start options, patching, reset and the concurrent worker, one at a time, with narrow tests after each.
4. Payload codecs and a global payload converter.
5. `random`, `uuid4` and named random streams on `temporal.Workflow`, and workflow state made from the input.
6. Real namespaces in the server.
7. Split the server into packages as docs/SERVICES.md says, matching from history first. Measure the simulator's speed before and after. Sticky queues go in here.
8. The worker's history cache.
9. Child workflows and continue-as-new, local activities, search attributes and listing, then schedules in our server.
10. Performance of the SDK, the server and the tests.

## When merging the branches

- Runs have UUIDs. Use `new_id`, `load_named`, `begin_named` and `begin_chain` in `pkg/server/handlers.blood`; `resolve_run` and `Store.next_seq` are gone. Tests that run a server provide `temporal.testing.SeededRandom`.
- `first_execution_run_id` has to be compared with the first run of the chain once retries or resets make new runs.
- `Payload` has an `encoded` field for values that aren't JSON. Use `is_empty()` and `decode`, not `.json`. Handlers that return nothing send `binary/null`.
- `temporal.start_workflow_action` (schedules) takes `StartWorkflowOptions` but sends only the ID and the task queue. New start options must reach it, or be refused.
- Run `tools/count-compatibility.py` after merging docs/COMPATIBILITY.md.

## Decided

**Long histories.** `history_page` loads the whole history for each page, `visibility` in `core.blood` searches all earlier tasks for each event, and the checks and the worker copy whole events. A prototype took 1,000 timer rounds from about 5.2 s to 2 s.

**Sticky cache.** Sticky queues in the server as in Temporal. The worker keeps each run's history and still reruns the code from its start. `max_cached_workflows` limits it, and 0 turns it off.

- Use kept history only if it ends at `previous_started_event_id` and the new events follow it. Otherwise fetch everything.
- Drop it after an error, a rejection or a timeout. Key it by run ID.
- Obey `reset_history_event_id`: the event IDs of discarded workflow tasks are used again.
- Tests run each task from kept and from fetched history and compare the commands. The simulator drops caches, loses replies and times out sticky queues. A planted bug skips the check.
- The aim is 1,000 timer rounds in under 0.4 s.

**Codecs and converter.** As in Rust, except where the design says otherwise and these notes don't:

- A `PayloadCodec` service, applied by a layer around `Frontend`. One codec, not a list. Headers are encoded, search attributes aren't. `encode_common_attributes` is off by default.
- The serialization context is passed, but empty, until Rust's has fields.
- The global converter is a service that gets each value's JSON. Wrapper types such as `temporal.Protobuf<M>` go first. No `temporal.Converted<T, C>`.
- A failed conversion of an activity's input reaches the workflow as an error.

**Namespaces.** A run is found by namespace, workflow ID and run ID. Task queues are separate per namespace. `default` is made at startup, and unknown names are refused.

**Child workflows.** The design stands, with these changes: a child's ID is optional and comes from the workflow's `uuid4`; all four cancellation types; run IDs are UUIDs.

**Local activities.** Build them after the concurrent worker and the sticky cache.

**Workflow randomness.** One stream for each branch and handler, or a rerun gives different values. It can't be a layer of `std.sys.Random`, whose service is shareable while the engine isn't, so it goes on `temporal.Workflow` as in Rust. This was tried in branches, not in signal handlers.

**Schedules.** Our server will run them in a workflow, as Temporal 1.33.0 does by default. Fold `temporal.Schedules` into `Frontend` then.

**TLS.** Skipped.

## Known gaps

- A `TimerFired` for an unknown timer is ignored.
- A history cut right after a completed task is reported as nondeterminism.
- Buffered events carry the wrong write time.
- History page tokens aren't checked against the run ID.
- The request ID for starting a task isn't new for each try (docs/SERVICES.md).

## How we work

- Temporal's semantics, always. Blood changes how things are written, not what they do. Follow the Rust SDK where SDKs differ. No differences for convenience, small ones included.
- docs/SERVICES.md and docs/DEFINITIONS.md are settled. What is persisted, `Store`, matching and which service owns what aren't for subagents to change.
- Code, comments and docs say what is, not the plan behind it. Surveys hold research and reasons only. No emojis. American spelling.
- Before a push: `blood check`, `blood lint` and the tests that cover the change. CI runs the rest; read its result.
- A test that waits on the real clock is tagged `live` or `slow`. Tests don't start a `blood` process.
- The repository has to work from a clean clone: no local paths or tools.
- Commit and push only when asked.
