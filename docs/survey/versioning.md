# Survey: patching and worker versioning

How workflow code can change while old runs are still open. A run is rebuilt
by running its code against its history, so code that has changed can disagree
with a history that hasn't. Temporal has two answers. **Patching** keeps both
versions of the code in one worker and lets each run remember which it uses.
**Worker versioning** keeps both versions of the worker running and lets the
server send each run to the right one.

Patching is built here ([DEFINITIONS.md](../DEFINITIONS.md#changing-a-workflow)),
and so is a way to test a change ([TESTING.md](../TESTING.md#change-the-code-of-open-runs)).
Worker versioning isn't.

Checked against source at the releases below on 2026-12-29. "Seen" marks what
was also tried on a real 1.33.0 server.

| Source | Release | Links below are relative to |
|---|---|---|
| Rust SDK | v1.4.0 | `https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/` |
| Go SDK | v1.53.0 | `https://github.com/temporalio/sdk-go/blob/v1.53.0/` |
| Java SDK | v1.42.0 | `https://github.com/temporalio/sdk-java/blob/v1.42.0/temporal-sdk/src/main/java/io/temporal/` |
| TypeScript SDK | v1.28.0 | `https://github.com/temporalio/sdk-typescript/blob/v1.28.0/packages/` |
| Python SDK | 1.38.0 | `https://github.com/temporalio/sdk-python/blob/1.38.0/temporalio/` |
| .NET SDK | 1.23.0 | `https://github.com/temporalio/sdk-dotnet/blob/1.23.0/src/Temporalio/` |
| Ruby SDK | v1.9.0 | `https://github.com/temporalio/sdk-ruby/blob/v1.9.0/temporalio/lib/temporalio/` |
| Temporal server | v1.33.0 | `https://github.com/temporalio/temporal/blob/v1.33.0/` |
| API | v1.64.3 | `https://github.com/temporalio/api/blob/v1.64.3/temporal/api/` |
| Documentation | c620183 | `https://github.com/temporalio/documentation/blob/c620183f3354f93e0d6d8746b61fcd0cdbf69a94/docs/` |

## Patching

### The protocol

A patch is a name for one change. The first live call to `patched("check")`
sends two commands, and the server turns each into an event (seen):

| Command | Event | Contents, in Rust |
|---|---|---|
| `RecordMarker` | `MarkerRecorded` | `marker_name` is `core_patch`. `details` has one key, `patch-data`, with one `json/plain` payload: `{"id":"check","deprecated":false}` (`protos/src/protos/mod.rs#L16`, `#L940-L970`) |
| `UpsertWorkflowSearchAttributes` | the same name | `TemporalChangeVersion`, a `KeywordList`: every patch ID recorded in the run so far, sorted (`sdk-core/src/worker/workflow/machines/patch_state_machine.rs#L119-L163`) |

The marker decides what the code does. The search attribute is for people, who
use it to find runs. The two follow each other in history.

The server doesn't interpret either. It refuses a marker without a name, or
with a name longer than an ID may be
(`service/history/api/command_attr_validator.go#L199-L218`), which fails the
workflow task (seen). `TemporalChangeVersion` exists in every namespace
(`common/searchattribute/sadefs/constants.go#L155`).

**The list of patches has a size limit, and passing it is fatal.** A search
attribute may take 2048 bytes (`common/dynamicconfig/constants.go#L988-L992`).
A longer one doesn't fail the task: the server terminates the workflow (seen).
Rust therefore leaves out the upsert, with a warning, once the list reaches
2048 bytes. The marker is still written, so only the search goes stale.

### What `patched` returns

| When it is called | Returns | Sends |
|---|---|---|
| Live, first call for this ID | true | the marker and the upsert |
| Replaying, the marker is in history by this task | true | the same marker, to match history |
| Replaying, no marker | false | nothing |
| Again, in the same run | what it returned before | nothing |

Both answers are kept for the rest of the run. So a run that passed the call
before the change was deployed stays on the old code, **even when it reaches
the same call again live**, in a loop or in a later handler
(`workflow/src/workflow_context.rs#L2196-L2243`). The documentation says so
too (`encyclopedia/workflow/patching.mdx#L53`).

Each ID has one marker in a run, whatever number of places ask for it. A patch
in a loop is one decision for all iterations. To decide for each, the ID has to
differ, such as `"check-$i"`. In a branch or a signal handler nothing changes:
it is the same run and the same table of answers.

The opposite case surprises people more. A run that hasn't reached the call
yet gets **true**, however long ago it started. The code has to be right for
runs that did the first half the old way.

### Removing a patch

| History has | Code has no call | Code has `patched` | Code has `deprecate_patch` |
|---|---|---|---|
| no marker, replaying | fine | false | fine |
| a marker | **fails the task** | true | fine |
| a deprecated marker | ignored, with its upsert | true | fine |
| nothing yet, live | fine | true, marker written | marker written, as deprecated |

(`patch_state_machine.rs#L5-L22`.) That gives three steps, each its own
deployment:

1. `if patched("check") { new } else { old }`.
2. When no run needs the old code: `deprecate_patch("check"); new`. New runs
   get a marker that code without the call can skip.
3. When no run has an ordinary marker: `new`.

Going straight from 1 to 3 breaks every run with an ordinary marker. Going to 2
without 1 breaks every run that did it the old way.

### When code and history disagree

In Rust, commands are compared with history in order, by kind and a few key
fields. A marker is one of them, so moving a `patched` call past another command
of the same task is itself a change. Messages
(`sdk-core/src/worker/workflow/machines/workflow_machines.rs#L1988-L2045`):

- `Non-deprecated patch marker encountered for change check, but there is no corresponding change command!`
- `Change id a does not match expected id b`

The workflow task fails with cause `NonDeterministicError` and is retried until
someone deploys code that agrees. The run stays open, and nothing is lost but
time. An activity's input and a timer's length aren't compared
(`develop/go/workflows/versioning.mdx#L265`), so a change to those passes
silently.

### At a glance

| | Rust | Python, .NET, Ruby | TypeScript | Go | Java |
|---|---|---|---|---|---|
| Call | `patched(id) -> bool` | same | same | `GetVersion(id, min, max) -> int` | `getVersion(id, min, max)` |
| Marker | `core_patch` | same | same | `Version` | `Version` |
| A false answer on replay | kept | kept | **not kept** | kept | kept |
| Phasing out | `deprecate_patch` | same | `deprecatePatch` | raise `min` | raise `min` |
| Call removed, marker left | fails the task | same | same | **not noticed** | **not noticed** |
| Search attribute | written | written | written | written, as `id-version` | off unless turned on |
| Can hold back activation | experimental callback | same | same | experimental version provider | `preferredVersionProvider` |

**Go** (`internal/internal_event_handlers.go#L976-L1062`,
`internal/workflow.go#L2540-L2634`). A change has numbered versions instead of
a yes or no. `GetVersion` gives the highest one live, and the recorded one in
replay. Without a marker it gives `DefaultVersion`, which is -1. A recorded
version outside `min` and `max` panics with `[TMPRL1100] Workflow code is too
old to support version`. So one ID covers several changes, one after another,
where a patch needs a new ID each time. Markers aren't compared with the code
(`internal/internal_task_handlers.go#L1604-L1655`): deleting a call goes
unnoticed until something else differs. There is no deprecated marker; the
documentation says to keep the call.

**Java** (`internal/statemachines/VersionStateMachine.java`,
`internal/history/VersionMarkerUtils.java#L21-L36`). As Go, with other keys in
the marker, and it also skips the marker of a deleted call
(`internal/statemachines/WorkflowStateMachines.java#L571-L615`). It names one mistake outright: reusing an ID for an earlier point in
the code fails with "The most probable cause is retroactive addition of a
getVersion call with an existing 'changeId'".

**TypeScript** (`workflow/src/internals.ts#L1311-L1345`). A false answer isn't
kept, "because this cached Workflow may subsequently reach live execution". A
loop can move to the new code halfway, where Rust stays on the old.

**The callback** (`sdk/src/lib.rs#L340-L354` in Rust) is asked at the first live
call. If it says no, no marker is written and the run keeps the old code. It is
for rolling deployments: while old and new workers run side by side, a marker
written by a new one makes an old one fail the next task.

**Rust also reads the marker's flag.** It only expects the upsert in replay if
the history says the worker used it: flag 2 in the completed task's
`sdk_metadata.core_used_flags` (`sdk-core/src/internal_flags.rs#L38`, `#L118`).
A history with the upsert and without the flag doesn't replay in Rust (seen).

## Worker versioning

### Which one

There have been three designs. The API marks the first two for removal:

| Design | What users set | In v1.33.0 |
|---|---|---|
| Version sets, `UpdateWorkerBuildIdCompatibility` | Which build IDs of a queue are compatible | Deprecated and off (`frontend.workerVersioningDataAPIs`) |
| Rules, `UpdateWorkerVersioningRules` | Rules that assign and redirect build IDs, per queue | Deprecated and off (`frontend.workerVersioningRuleAPIs`) |
| **Worker deployments** | One current version for a named deployment, across its queues | On (`system.enableDeploymentVersions`) |

(`common/dynamicconfig/constants.go#L1090-L1103`, `#L1257-L1271`;
`workflowservice/v1/service.proto#L880-L936`.) The rest is about the third.

### The parts

- A **deployment** is a named set of workers, such as `checkout`. A **version**
  of it is the name and a build ID.
- A worker says its version on every poll and completed task, with whether it
  wants versioned routing (`WorkerDeploymentOptions`,
  `deployment/v1/message.proto#L21`). The first poll registers the version and
  the queue with it (`service/matching/physical_task_queue_manager.go#L730`).
- An operator sets the **current** version, and perhaps a **ramping** one with
  a percentage. Until then no work goes to versioned workers.
- Each completed workflow task says how the workflow wants to be treated from
  then on (`workflowservice/v1/request_response.proto#L453-L455`):

| Behavior | The run | Needs patches |
|---|---|---|
| Pinned | Stays on its version until it ends | no |
| Auto-upgrade | Moves to the current version at its next workflow task | **yes** |
| None | The worker isn't versioned | yes |

An operator can override the behavior of one run at its start, or later with
`UpdateWorkflowExecutionOptions`, which history records.

### How the server routes

| Task | Goes to | Source |
|---|---|---|
| The first of a new run | The current version, or the ramping one if the workflow ID falls under the percentage. The ID is hashed, so the same one always gives the same answer | `common/worker_versioning/worker_versioning.go#L865-L898`, `#L972-L980` |
| A workflow task, pinned | The run's version, however old. It waits if that has no workers | `service/matching/task_queue_partition_manager.go#L2190-L2290` |
| A workflow task, auto-upgrade | As for a new run | same |
| An activity, pinned run | The run's version, if that version polls the activity's queue. If not, that queue's current version | same |
| An activity, auto-upgrade run | As for a new run, on its own queue. If the workflow would move there too, the workflow moves first | `service/history/api/recordactivitytaskstarted/api.go#L203-L250` |

A move is a **transition**. It starts when a worker of the new version takes a
workflow task. No activity attempt starts until that task completes, and then
waiting activities are scheduled again. If the task fails, the run hasn't moved
(`service/history/workflow/mutable_state_impl.go#L10126-L10177`,
`service/history/workflow/workflow_task_state_machine.go#L1327-L1410`).

What follows a run inherits this:

| New run | Gets | Source |
|---|---|---|
| Child of a pinned run | The parent's version, if that version polls the child's queue | `service/history/transfer_queue_active_task_executor.go#L980-L1060` |
| Continue-as-new of a pinned run | The same version, unless the command asks to upgrade (experimental) | `service/history/workflow/mutable_state_impl.go#L2826-L2843` |
| Child or continue-as-new of an auto-upgrade run | The current version, and never one older than the run it came from | same |
| Retry of a pinned run | The version, only if the failed run had inherited it itself | `service/history/workflow/retry.go#L205-L245` |
| Cron | Nothing | same |

### What the server stores

- **Per run**: behavior, version, override, transition and a revision number.
- **Per queue**: the current and ramping versions, copied to every partition.
  Copies arrive at different times. The revision number stops a run from moving
  backwards.
- **Per deployment and per version**: a system workflow each, which take
  updates and are described by queries (`service/worker/workerdeployment/`).
- **Drainage**: every three minutes, a version that is no longer current asks
  visibility for open pinned runs. When there are none it is drained, and its
  workers can be shut down (`service/worker/workerdeployment/client.go#L1857-L1886`).

### The SDK's side

It is small: the two options on polls and completed tasks, a behavior, and
`current_deployment_version()` for workflow code. In Rust the settings are
`WorkerOptions.deployment_options`, with a name, a build ID,
`use_worker_versioning` and `default_versioning_behavior`. A default behavior
without versioning is an error (`sdk-core/src/worker/mod.rs#L395-L420`).

**Rust has no behavior per workflow type**, only the worker's default: it always
sends "unspecified" for the workflow itself (`sdk/src/workflow_future.rs#L236`).
Every other SDK has one, as a registration option, annotation, attribute or
decorator.

## How people work with it

A safe change with patches:

1. Change the code behind `patched`, and keep the old branch.
2. Replay recorded histories with the new code, on a laptop and in CI. Every SDK
   has a replayer. Temporal suggests a last check in the pipeline that downloads
   recent histories of open and closed runs and replays those
   (`develop/safe-deployments.mdx`).
3. Deploy.
4. Look for runs that need the old code. When there are none, deprecate, wait
   again, and remove.

Step 4 is a search (`develop/go/workflows/versioning.mdx`):

```
WorkflowType = "checkout" AND ExecutionStatus = "Running" AND TemporalChangeVersion IS NULL
```

Without `ExecutionStatus` it also finds closed runs. Those matter if anyone
queries them, since a query replays. The Python guide says to wait until they
have left retention (`develop/python/workflows/versioning.mdx#L145`, `#L179`).

The alternative is a new workflow type, `checkout_v2`, for new runs. It needs no
patches. Every caller has to change, and runs that never end never move.

With worker versioning, the new version runs beside the old one. An operator
ramps it, makes it current, and shuts the old one down once it is drained. This
needs a platform that can run two versions at once. Temporal recommends it as
the default in production, and patches where only rolling deployments are
possible (`production-deployment/worker-deployments/worker-versioning/index.mdx`).
Short workflows should be pinned. Long ones should auto-upgrade, **with
patches**, or be pinned and upgrade when they continue as new.

Common mistakes:

| Mistake | What happens |
|---|---|
| Changing code without a patch | Open runs past that point stop, and retry |
| Removing the call without deprecating it | Runs with the marker stop |
| Asking for the older patch first: `if patched("v2") {..} else if patched("v3") {..}` | New runs take v2, since both are true |
| Using an ID twice for different changes | A run that has the first gets both |
| Using two IDs for one change | An open run can get half of it |
| A patch late in the code that assumes the early part ran the new way | Nothing stops. The run does the wrong thing |
| Changing an activity's input, or what a result means | Nothing stops |
| Only replaying histories of closed runs | Misses the states that open runs are in |

## Which to have here

**Patching came first, and worker versioning can wait.**

- Patching works with any server and any way of deploying. It is needed even
  with worker versioning, for each workflow that auto-upgrades.
- It needs two commands from the server, and neither has behavior of its own.
- It is what the engine and the simulator can check. Worker versioning mostly
  keeps the question from coming up.
- Worker versioning is a feature of several services: matching, history,
  visibility and the internal worker. Half of its rules are about children
  and continue-as-new, which have to exist first.

The SDK's half of worker versioning is worth having earlier than the server's.
It is a few fields, and lets a Blood worker take part in a versioned deployment
on a real server.

## Patching here

### The rule

Let `k` be the workflow task the code is in, and `m` the one whose commands
include the marker.

| | `patched` gives |
|---|---|
| `m` is before `k` | true |
| `m` is `k` | true, and the first call there issues the marker |
| no marker, `k` has completed | false |
| no marker, `k` is in flight | true, and issues the marker |
| called before with this ID | the same as before |

The engine starts again for every task, so the answers are found again each time
and nothing has to be stored.

**Branches need care.** `temporal.all` and `temporal.both` run one branch as far
as it goes, then the next from where the group began
([DESIGN.md](../DESIGN.md#branches)). Suppose both ask for the same patch, in a
run that started before the change:

1. The first branch waits longer, and calls `patched` in the task in flight. It
   gets true.
2. The second called it in an earlier task. By the rule it should get false, and
   so should the first, since that call came earlier in time.

In other SDKs branches take turns, so the calls come in time order and both get
false. Ours starts the pass again with the answer fixed at false. No command has
been sent, so nothing has to be undone, and each restart settles one more ID.
In a prototype without that, 11 of 16 upgrades of such a workflow failed.

### Rust's histories and ours

Names, keys and order are Rust's, flag 2 included, so each side replays the
other's histories. Both directions are tested ([TESTING.md](../TESTING.md#the-rust-sdk)).
Go and Java write `Version` markers instead, which our SDK doesn't read.

Two things are left out. Rust's activation callback is experimental. And
nothing can search for the attribute on our server, which has no visibility. On a
real server the search works.

### Blood

`patched` and `deprecate_patch` are operations of `temporal.Workflow`, like
`sleep`. They have no `?`, since they neither wait nor fail. Both return a `bool`,
as in Rust.

The compiler can't refuse them in a query handler, because the handlers' layer
holds `temporal.Workflow` for all its operations. The engine fails the query
instead, as Python and .NET do. They also refuse it in update validators
([updates.md](updates.md)).

## Worker versioning here

What each service would need. [Temporal's division](https://github.com/temporalio/temporal/tree/v1.33.0/service)
matters here, because its hard parts come from services that hear of a change at
different times.

| Part | Owner | In Temporal |
|---|---|---|
| Behavior, version, override, transition and revision number of a run | history | `WorkflowExecutionInfo.versioning_info`, stored with the run and recorded in its events |
| No activity attempts during a transition | history | It refuses to record the start (`service/history/api/recordactivitytaskstarted/api.go#L203-L250`) |
| Current and ramping version of each queue, and routing by them | matching | The queue's user data (`common/persistence/data_interfaces.go#L550-L570`), which each partition has a copy of |
| Deployments and versions, and changing them | worker | A system workflow for each, whose activities tell matching (`service/worker/workerdeployment/activities.go#L82-L88`) |
| Drainage | worker, from visibility | A count of open pinned runs, which can be behind (`service/worker/workerdeployment/client.go#L1857-L1900`) |

So none of these is a shortcut worth taking:

- **A deployment as a plain record in the store.** It is a workflow, with
  updates, queries and a history that people can see.
- **Changing the version and routing by it in one step.** Partitions hear of a
  change one by one. The revision number exists because of that, and so does a
  run that goes to the old version just after the change.
- **Counting open runs in history's state for drainage.** Only visibility can
  answer that across runs.

That puts it after updates, visibility, child workflows and continue-as-new. One
thing is wrong today: a worker that asks for versioned routing is given any task.
A real server gives it none until its version is current or ramping.

The SDK's side in Blood, with Rust's names, compiles with Blood 0.0.26:

```blood
temporal.Worker.new("checkout")
    .register_workflow(checkout_workflow.versioned(.Pinned))
    .run(at, identity, stop, deployment_options: .Some(temporal.WorkerDeploymentOptions {
        version: temporal.WorkerDeploymentVersion { deployment_name: "checkout", build_id: "2026-12-29.1" },
        use_worker_versioning: true,
        default_versioning_behavior: .Some(.AutoUpgrade),
    }))?
```

`versioned` follows `named`, which also returns a changed definition. It isn't
in Rust. Rust's default build ID, a checksum of the program, has no equivalent
here, so the ID is required.

**Sticky execution** touches both features. A transition clears the sticky
queue. An engine that kept a run in memory between tasks would have to keep the
answers to `patched` with it, including the false ones, or it would answer as
TypeScript does.

## Testing a change before it is deployed

Replaying recorded histories is the check every SDK offers. It leaves two gaps:

- **It only knows the histories you have.** Rare states, such as a signal during
  the second retry, are the ones most likely to be missing.
- **It stops where the history stops.** What the new code does next, on top of
  what the old code did, is never run.

`temporal.testing.each_upgrade` fills them. It runs the old code once, then once
for each moment at which the new code could take over, and always to the end.

What it finds, from [upgrades_tests.blood](../../pkg/testing/upgrades_tests.blood).
In all but the last rows, the old workflow charges, sleeps for a minute and ships:

| Change | Runs | Stopped | Replay of the old run |
|---|---|---|---|
| A new activity before shipping, no patch | 14 | 5 | finds it |
| The same, behind `patched` | 14 | 0 | passes |
| `deprecate_patch` without `patched` first | 14 | 5 | finds it |
| From `patched` to `deprecate_patch` | 18 | 0 | passes |
| From `patched` to no call | 18 | 9 | finds it |
| From `deprecate_patch` to no call | 18 | 0 | passes |
| Charging moved to the end, the whole body behind one `patched` | 14 | 0 | passes |
| **Charging moved to the end, with one patch for each half** | 14 | 0, but **11 charged twice** | **passes** |
| Charging moved to the end, one patch for both halves | 14 | 0 | passes |
| A patch in a loop, or one for each round | 24 | 0 | passes |
| A patch in the branches of `both` or `all`, or in a signal handler | | 0 | passes |

The row in bold is the reason for the tool. No history disagrees with the code.
Only running on shows the second charge, and only the test's own `assert` can say
that it is wrong. [TESTING.md](../TESTING.md#change-the-code-of-open-runs)
shows the code.

| | Recorded histories | Every moment |
|---|---|---|
| Commands that no longer match | in the histories you have | at every point of the runs you write |
| What happens after the switch | no | yes |
| A wrong result, or something done twice | no | yes, with an `assert` |
| A run that never finishes on the new code | no | yes |
| A changed activity input or result | no | yes, if it matters to an `assert` |
| Inputs and orders nobody thought of | **yes** | no |
| Runs from versions that are no longer in the repository | **yes** | no |

So both are needed. For real histories, the missing piece is reading the JSON that
the `temporal` tool exports. The fixtures here are read from protobuf.

Its limits:

- **The old code has to be there**, under another name in Blood. It can go when
  the old branch does.
- **The two versions share the activities.** A worker that no longer has an
  activity the old code scheduled isn't covered.
- **One switch in each run, for all workers.** In a rolling deployment tasks go
  back and forth, and an old worker that meets a new marker fails its task.
  Temporal expects that and retries. `temporal.testing.simulate` has rolling
  deployments, and several one after another
  ([TESTING.md](../TESTING.md#how-it-is-deployed)).
- **Nothing else goes wrong**, as in `each_termination`.
