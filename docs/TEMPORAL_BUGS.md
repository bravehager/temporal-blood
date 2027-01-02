# Bugs found in Temporal

Bugs in Temporal's own server that we found while building ours, each confirmed on a real server. Our server copies them, because it does what Temporal does, unless noted. The last two are in the Rust SDK.

We looked for each in Temporal's issues and pull requests on 2026-12-30, and for the three about changing the options of a workflow and the three about activities without a workflow on 2026-12-31. For the one about a deployment's change and the two about Nexus we looked on 2027-01-01, for the one about small pages and the two about task queues on 2027-01-02, and for the last two in those of the Rust SDK.

| Bug | Known to Temporal |
|---|---|
| [An update that a reset carried over never ends](#an-update-that-a-reset-carried-over-never-ends) | none found |
| [A retry of a cron run forgets the last result](#a-retry-of-a-cron-run-forgets-the-last-result) | none found |
| [A request to cancel breaks a schedule](#a-request-to-cancel-breaks-a-schedule) | none found |
| [A schedule loses one of two changes that come together](#a-schedule-loses-one-of-two-changes-that-come-together) | [#13538](https://github.com/temporalio/temporal/issues/13538), open; fix in [#13543](https://github.com/temporalio/temporal/pull/13543), open |
| [A deployment that was terminated isn't heard at first](#a-deployment-that-was-terminated-isnt-heard-at-first) | none found |
| [A workflow that moves cuts its activities' backoff short](#a-workflow-that-moves-cuts-its-activities-backoff-short) | fix in [#14126](https://github.com/temporalio/temporal/pull/14126), open |
| [An override that comes during a move has to wait](#an-override-that-comes-during-a-move-has-to-wait) | fix in [#14130](https://github.com/temporalio/temporal/pull/14130), open |
| [The priority of an open workflow can't be taken away](#the-priority-of-an-open-workflow-cant-be-taken-away) | none found |
| [A reset without an update mask crashes](#a-reset-without-an-update-mask-crashes) | none found |
| [A time isn't equal to itself in a query](#a-time-isnt-equal-to-itself-in-a-query) | none found |
| [A schedule can't be described once a search attribute is gone](#a-schedule-cant-be-described-once-a-search-attribute-is-gone) | none found |
| [A client may not hear how a deleted activity ended](#a-client-may-not-hear-how-a-deleted-activity-ended) | none found |
| [A deployment's change may name the wrong version as the one before](#a-deployments-change-may-name-the-wrong-version-as-the-one-before) | none found |
| [A list of workers hides a mistake in its query](#a-list-of-workers-hides-a-mistake-in-its-query) | not looked for |
| [A change to an endpoint loses what it should keep](#a-change-to-an-endpoint-loses-what-it-should-keep) | the first three in [#13584](https://github.com/temporalio/temporal/issues/13584), open; fix in [#13585](https://github.com/temporalio/temporal/pull/13585), open. The fourth: none found |
| [A reset loses the links of a Nexus operation](#a-reset-loses-the-links-of-a-nexus-operation) | none found |
| [A client that reads small pages may miss events](#a-client-that-reads-small-pages-may-miss-events) | none found |
| [Asking for all active versions of a task queue gives none](#asking-for-all-active-versions-of-a-task-queue-gives-none) | none found |
| [A task queue's numbers are sometimes doubled](#a-task-queues-numbers-are-sometimes-doubled) | fix in [#12621](https://github.com/temporalio/temporal/pull/12621), closed on 2026-10-19 without being merged |
| [The Rust SDK hides the last worker of an activity](#the-rust-sdk-hides-the-last-worker-of-an-activity) | none found |
| [The Rust SDK gives an activity an empty workflow](#the-rust-sdk-gives-an-activity-an-empty-workflow) | none found |

## An update that a reset carried over never ends

Seen on v1.33.0. On 2026-12-29, Temporal's main branch had the same code. We found no report of it. [#6614](https://github.com/temporalio/temporal/issues/6614), closed, was about updates that a worker had accepted when their workflow timed out.

If a run closes before a worker takes such an update, and the server then restarts, a client that asks for the update waits 20 seconds and is told `Admitted`, with no outcome, every time. A client that waits for the result keeps asking until its own timeout, if it has one. Before the restart the answer was right: `NotFound`, "workflow update was aborted by closing workflow".

To see it, with `temporal server start-dev --db-filename temporal.db`:

1. Run a workflow, complete update `u1` in it, and stop the worker.
2. Reset the workflow to its first workflow task. The new run's history gets `WorkflowExecutionUpdateAdmitted` for `u1`.
3. Terminate the new run. Asking for `u1` fails with `NotFound`.
4. Restart the server and ask for `u1` again.

```
before the restart: workflow update was aborted by closing workflow, after 0.0 s
after the restart:  Admitted, no outcome, after 20.0 s
again:              Admitted, no outcome, after 20.0 s
```

**Cause.** When Temporal loads a run, `NewRegistry` (`service/history/workflow/update/registry.go`) rebuilds its updates from the stored state. If the run has closed, it aborts those that were accepted, but not those that were only admitted. Such an update then waits for a workflow task that never comes. Aborting it too, with `AbortReasonWorkflowCompleted`, should fix it. We haven't tried that.

**How we found it.** In the simulation of our server, a client was still asking after 20,000 steps. Now the simulated client gives up in this case (`Sim.change_went` in `tests/sim.blood`).

## A retry of a cron run forgets the last result

Seen on v1.33.0. We found no report of it.

A run with a cron schedule is told the result of the last run that completed (`last_completion_result`). If a run fails and its retry policy gives it another attempt, that attempt isn't told, and neither are the runs after it, until one completes again. If a run times out and is retried, or fails without a retry, the result is kept.

To see it, start a workflow with the cron schedule `@every 2s` and a retry policy of two attempts. Complete the first run with `1`, and fail the next two:

```
run  initiator     last result  ends
1    CronSchedule  none         completes with 1
2    CronSchedule  1            fails
3    Retry         none         fails
4    CronSchedule  none
```

**Cause.** `handleRetry` (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go`) gives the new run no last result, and `handleCron` later copies that from the run's start event. The same step for a run that timed out, in `timer_queue_active_task_executor.go`, passes the result on.

**How we found it.** The test "a cron schedule's runs are what they should be on a real server" (`tests/cron_tests.blood`) shows both.

## A request to cancel breaks a schedule

Seen on v1.33.0. We found no report of it.

A schedule is a workflow, `temporal-sys-scheduler:` and the schedule's ID, in the client's own namespace. If a client asks to cancel that workflow, its next workflow task fails, and so does each attempt after it. The schedule starts nothing more, and describing it waits until the client's deadline.

To see it, create schedule `s`, call `RequestCancelWorkflowExecution` for the workflow `temporal-sys-scheduler:s`, and describe `s`.

A client can also start an ordinary workflow with such an ID while there is no schedule by that name. Describing the schedule then waits in the same way, as no worker answers.

**What ours does.** This is an exception: it refuses the request, and a start with such an ID. A client can only terminate the workflow.

## A schedule loses one of two changes that come together

Seen on v1.33.0. v1.34.0-170.0 has the same code. Reported in [#13538](https://github.com/temporalio/temporal/issues/13538), which also shows an update and a patch that are applied in the wrong order. [#13543](https://github.com/temporalio/temporal/pull/13543) would fix both, behind a new version of the scheduler's workflow that is off by default. Our server keeps both changes.

If a client patches a schedule twice, and the second patch comes before the schedule has taken in the first, the first never happens. Both calls succeed. A patch is what triggers, backfills, pauses and resumes a schedule, so a trigger or a backfill can be lost.

To see it, trigger a schedule twice in a row with the overlap policy `AllowAll`, wait, and look at how many workflows it has started. We did so with 100 schedules on each server:

```
             both started  only the second
Temporal     17            83
our server   100           0
```

**Cause.** A schedule is a workflow, and a patch is a signal to it. `sleep` (`service/worker/scheduler/workflow.go`) receives all signals that have come, and puts each patch in the one field `pendingPatch`. Only after that does `processSignals` look at the field, which has the last patch by then. `pendingUpdate` works the same way, so an update can be lost too. We haven't tried that. A list of patches should fix it.

**How we found it.** A test that triggers a schedule twice (`tests/schedule_server_tests.blood`) failed once in a while on the real server. It waits in between now.

## A deployment that was terminated isn't heard at first

Seen on v1.33.0. We found no report of it.

A worker deployment is a workflow too, `temporal-sys-worker-deployment:` and the deployment's name, and a client can terminate it. When a worker polls again, or a client chooses a version, there is a new deployment, whose routing starts again at revision 0. The task queues still have the old routing with its revision, and take only what is newer. So they ignore the new deployment's choices until it has made more of them than the old one had, while describing it says that they count.

To see it, make version 1 current and then version 2, terminate the workflow, and choose again:

```
choice                  revision  new workflows go to
2 current, before       2         2
1 current               1         2
2 current               2         2
1 current               3         1
```

**How we found it.** The story `terminated` in `tests/version_routing_tests.blood` shows it.

## A workflow that moves cuts its activities' backoff short

Seen on v1.33.0. [#14126](https://github.com/temporalio/temporal/pull/14126) describes it and would fix it.

If an activity waits to be tried again and its workflow moves to another version, the activity is tried at once, whatever its retry policy or the failure's own delay says.

To see it, have a workflow that upgrades on version 1 start an activity, and fail that with a `next_retry_delay` of a minute. Make version 2 current, signal the workflow, and complete its workflow task on version 2. A poll for activities then gets attempt 2, seconds after the first failed.

**Cause.** When a move ends, `reschedulePendingActivities` (`service/history/workflow/mutable_state_impl.go`) gives matching every activity that hasn't started. A comment there says that those in backoff should be left out.

**How we found it.** By reading that comment. The story `backoff` in the same file shows it.

The same happens when a client changes the versioning override or the priority of a workflow. The story `tried again` in `tests/workflow_options_tests.blood` shows that.

## An override that comes during a move has to wait

Seen on v1.33.0. [#14130](https://github.com/temporalio/temporal/pull/14130), "Apply pinned overrides set during a version transition", is about it by its title.

A workflow that upgrades is in transition from the moment a worker of the new version gets its workflow task until one completes such a task. If somebody pins it to the old version meanwhile, the tasks go on to the new one until that has completed one. A version that fails every task keeps the workflow for good, though a client has pinned it elsewhere, which is what the override is for.

To see it, have a workflow that upgrades on version 1. Make version 2 current, signal the workflow, and take its workflow task on version 2. Pin it to version 1 with `temporal workflow update-options`, and fail the task. The next one goes to version 2 again.

**Cause.** `updateVersioningOverride` (`service/history/workflow/mutable_state_impl.go`) ends the transition if the workflow's effective version has changed. But a transition decides the effective version, so with one that never differs before and after. A comment there says that this case is what the code is for.

**How we found it.** By reading that comment. The story `moving` in `tests/workflow_options_tests.blood` shows it.

## The priority of an open workflow can't be taken away

Seen on v1.33.0. We found no report of it.

`UpdateWorkflowExecutionOptions` with `priority` in its mask and no priority answers that the workflow has none. The workflow keeps the one that it had, as `describe` shows. Each such call writes another event to its history.

To see it, start a workflow with `--priority-key 5`, and send it the RPC with `priority` as the `update_mask` and empty options.

**Cause.** `ApplyWorkflowExecutionOptionsUpdatedEvent` (`service/history/workflow/mutable_state_impl.go`) takes an event without a priority for one that doesn't change it. For the versioning override the event has `unset_versioning_override`, and there is no such field for the priority.

**How we found it.** By reading the code. The story `urgent` in `tests/workflow_options_tests.blood` shows it.

## A reset without an update mask crashes

Seen on v1.33.0. We found no report of it. Our server refuses the request with `InvalidArgument`, "UpdateMask is required", as both do for `UpdateWorkflowExecutionOptions`.

`ResetWorkflowExecution` with an `update_workflow_options` operation that has no `update_mask` fails with `Internal`, "something went wrong, please retry". Trying again doesn't help. The workflow stays as it was.

**Cause.** The reset hands the mask to `MergeAndApply` (`service/history/api/updateworkflowoptions/api.go`) without a check. Reading a mask that isn't there is a nil pointer, which the server catches.

**How we found it.** By reading the code. The story `careless` in `tests/workflow_options_tests.blood` shows it.

## A time isn't equal to itself in a query

Seen on v1.33.0 with SQLite, as in the development server.

A list doesn't find a workflow by a `Datetime` search attribute whose value has no fraction of a second, or one that ends with 0. `PlacedAt` is an attribute of type `Datetime` here, and a workflow was started with `2026-01-01T00:00:00Z`:

```
PlacedAt = '2026-01-01T00:00:00Z'   finds nothing
PlacedAt <= '2026-01-01T00:00:00Z'  finds nothing
PlacedAt >= '2026-01-01T00:00:00Z'  finds it
```

With `2026-01-01T00:00:00.123Z`, all three find it. The times of the run itself, such as `StartTime`, are stored in another way.

**Cause.** SQLite compares both as text. The column is made with `STRFTIME('%Y-%m-%d %H:%M:%f+00:00', ..)` (`schema/sqlite/v3/visibility/schema.sql`), which writes three digits after the point: `00:00:00.000+00:00`. The value in the query has the format `15:04:05.999999-07:00` (`GetDatetimeFormat` in `common/persistence/sql/sqlplugin/sqlite/query_converter.go`), which leaves out zeros at the end: `00:00:00+00:00`. Writing three digits there too should fix it. We haven't tried that.

**How we found it.** By asking a real server the same queries as ours. To find such a time, give a range: `PlacedAt >= '2026-01-01T00:00:00Z' AND PlacedAt < '2026-01-01T00:00:00.001Z'`.

## A schedule can't be described once a search attribute is gone

Seen on v1.33.0.

A schedule starts workflows with a search attribute that the namespace defines. Once that attribute is removed, describing the schedule fails with `Internal`, "something went wrong, please retry", every time, until the attribute is defined again.

**Cause.** `DescribeSchedule` looks up the columns of the attributes that the schedule's workflows start with, and fails if one has none (`annotateSearchAttributes` in `service/frontend/workflow_handler.go`). Elsewhere, such an attribute is left out.

**How we found it.** By comparing our server with a real one after an attribute was removed (`tests/custom_attributes_tests.blood`).

## A client may not hear how a deleted activity ended

Seen on v1.33.0, with activities that a client starts without a workflow. Ours doesn't copy it.

Deleting an open activity terminates it first. A client that waits for its outcome should then get that, as one that waits for a workflow does. Often it is told `NotFound` instead, and so is one that waits for the next change with `DescribeActivityExecution`. Of 40 clients that waited while their activity was deleted, 14 got the outcome:

```
Delete activity execution:            14
activity not found for ID: w-..:      26
```

We counted with `temporal server start-dev`, with server and client on one machine of four cores, by doing this 40 times, one after the other:

1. Call `StartActivityExecution` with a new activity ID, on a queue without a worker, with a start-to-close timeout of 5 seconds.
2. On the same connection, call `PollActivityExecution` with that ID and no run ID, and leave it waiting.
3. After 200 ms, call `DeleteActivityExecution` with that ID and no run ID.
4. Note the answer to the second call: the message of the outcome's failure, or the error.

How often each comes up is a matter of timing, and differs from one machine to the next.

**Cause.** The write that terminates the activity also adds the task that deletes it. It wakes whoever waits, and `pollComponent` (`service/history/chasm_engine.go`) then loads the activity again to see how it ended. If the task was faster, the activity is gone.

## A deployment's change may name the wrong version as the one before

Seen on v1.33.0. Ours doesn't do this.

`SetWorkerDeploymentRampingVersion` answers with the version that was ramping before. Now and then it names the new one, as if nothing had changed, though the change was made by this very call. `SetWorkerDeploymentCurrentVersion` takes the same path. The deployment is right afterwards, and a client that tells people what it replaced isn't.

It is rare: it came up once in some 1,200 changes, and once in our CI. It can be brought about:

1. Poll as versions 1 and 2 of a new deployment, and make version 1 current.
2. From now on, call `RespondActivityTaskCompletedById` every 4 ms for the workflow `temporal-sys-worker-deployment:NAME` and an activity that isn't there. Each call fails.
3. Ramp version 2 to 25%, with a client that sends each request once.

55 of 57 answers then named version 2 as the one before, and 4 more calls failed with `ResourceExhausted`.

**Cause.** The change is an update of the deployment's workflow. A call that fails while it has the workflow clears what history has of it in memory, also the updates that somebody waits for (`makeReleaseFunc` in `service/history/workflow/cache/cache.go`). An update that was accepted is then answered as accepted, without an outcome (`WaitLifecycleStage` in `service/history/workflow/update/update.go`), and `updateWorkflow` (`service/worker/workerdeployment/util.go`) sends it again after about 100 ms. By then the workflow has made the change and continued as new. The new run doesn't know the update's ID, and finds that the version is ramping already. `SetRampingVersion` in `client.go` makes the new version the previous one in that case.

**How we found it.** A test on a real server in `tests/worker_deployment_tests.blood` failed once.

## A list of workers hides a mistake in its query

Seen on v1.33.0.

`temporal worker list` finds nothing, and says nothing, if its query asks for a name that isn't there or compares in a way that isn't supported. A list of workflows is refused then. Two workers `a` and `b` are connected here:

```
Nope = 'x'                              finds nothing
WorkerInstanceKey IN ('a', 'b')         finds nothing
WorkerInstanceKey = 'a' OR Nope = 'x'   finds a
Nope = 'x' OR WorkerInstanceKey = 'a'   finds nothing
```

Nor does a query find a text with a quote or a backslash in it. For a worker on the task queue `it's`, both `TaskQueue = 'it''s'` and `TaskQueue = 'it\'s'` find nothing.

**Cause.** A query is only parsed before the workers are looked at. The rest is checked for each worker, and `buildQueryPredicate` (`service/matching/workers/registry_impl.go`) takes an error there for a no. The comment above `newWorkerQueryEngine` says that a query that isn't supported is an error. A text is compared as the parser writes it, which is with its escapes (`ExtractStringValue` in `common/sqlquery`).

**How we found it.** By asking a real server the same queries as ours (`tests/workers_tests.blood`).

## A change to an endpoint loses what it should keep

Seen on v1.33.0. These are four mistakes in the calls that manage Nexus endpoints:

1. An update takes away the time at which the endpoint was made. From then on, `created_time` is unset.
2. An update can give an endpoint the name of another. Both then have it, though a name is meant to be unique. Making a second one with that name is refused.
3. After an endpoint got another name, nobody can make one with the name that it had. `CreateNexusEndpoint` fails with `AlreadyExists`, although no list has it.
4. `DeleteNexusEndpoint` needs a version above 0, but deletes the endpoint whatever version it has.

`temporal operator nexus endpoint update` shows the first. It can't change a name, so the second and the third need a request of one's own.

**Cause.** `UpdateNexusEndpoint` (`service/matching/nexus_endpoint_client.go`) makes a new record without `CreatedTime`. It doesn't look for the new name in `endpointsByName`, and doesn't take the old one out. `Delete` (`service/frontend/nexus_endpoint_client.go`) doesn't pass the version on.

Our server copies all but the third.

**How we found it.** By asking a real server the same as ours (`tests/endpoint_tests.blood`).

## A reset loses the links of a Nexus operation

Seen on v1.33.0.

A workflow calls a Nexus operation that another workflow does. Its `NexusOperationStarted` event has a link to that workflow. If the caller is then reset to a point before that event, the new run gets the event again, without the link. So from the new run's history nobody can find the workflow that did the work.

**Cause.** The event is added to the new run with its type and its attributes, and nothing else (`reapplyEvents` in `service/history/ndc/workflow_resetter.go`). For a signal and a changed option the links are passed on. By the same lines, the event that a handler has heard of a cancellation loses `worker_may_ignore`, which tells older SDKs to skip it. We haven't seen that one.

To see it, play `reset_after_end` of `tests/nexus_async_scenarios.blood`. Ours leaves the links out too, so that both histories are the same.

**How we found it.** Our first version kept the links, and its history differed from the recorded one.

## A client that reads small pages may miss events

Seen on v1.33.0. On 2027-01-02, Temporal's main branch had the same code. Ours doesn't copy it.

If a run gets new events while a client reads its history page by page, the last page has them too. It has no more of them than `maximum_page_size` batches, and the next token is for what comes after all of them. So the client never sees the rest, and isn't told. That matters most to one that follows an open run (`wait_new_event`), but a client that doesn't wait misses them too. With the default page size it takes more than 256 writes between two pages.

To see it, start a workflow without a worker, then:

1. Call `GetWorkflowExecutionHistory` with `maximum_page_size: 1` and `wait_new_event`.
2. Send three signals, one after the other. Each is a write of its own.
3. Call it again with the token, then send a fourth signal and go on with each new token.

```
the first page:  1 Started, 2 TaskScheduled
the next:        3 Signaled
and then:        6 Signaled
```

**Cause.** `fetchGapEvents` (`service/history/api/getworkflowexecutionhistory/api.go`) reads the events that came meanwhile with the client's page size, and drops the token for the rest. The caller then sets `NextEventId` to the end of the history. Reading on until there is no such token should fix it. We haven't tried that.

**How we found it.** By reading the code to follow histories in the same way.

## Asking for all active versions of a task queue gives none

Seen on v1.33.0. On 2027-01-02, Temporal's main branch had the same code.

`temporal task-queue describe --select-all-active` is meant to show each version that had tasks or polls lately. It shows two empty tables, for any queue. So does `DescribeTaskQueue` in its enhanced form with `versions.all_active`, unless a build ID is asked for too.

To see it, run a worker on the queue `q`, then:

```
$ temporal task-queue describe -t q --select-all-active
Task Queue Statistics:
  BuildID  TaskQueueType  ApproximateBacklogCount  ApproximateBacklogAge  BacklogIncreaseRate  TasksAddRate  TasksDispatchRate
Pollers:
  BuildID  TaskQueueType  Identity  LastAccessTime  RatePerSecond
```

**Cause.** `DescribeTaskQueue` (`service/matching/matching_engine.go`) asks the partitions only if a build ID that was asked for isn't in its cache. `getBuildIds` makes that list from the named build IDs and `unversioned`, and leaves `all_active` out. With an empty list nothing is missing, so no partition is asked. The partitions themselves would know (`includeAllActive`). Asking them whenever `all_active` is set should fix it. We haven't tried that.

**How we found it.** By recording the command's answers to build our own.

## A task queue's numbers are sometimes doubled

Seen on v1.33.0. On 2027-01-02, Temporal's main branch had the same code. Ours doesn't copy it.

The enhanced form of `DescribeTaskQueue`, which `temporal task-queue describe` uses, can count every waiting task twice, and the rates too. That happens when somebody asks for several build IDs, and some of them have been asked for in the last five seconds and others haven't.

To see it, start three workflows on the queue `q` without a worker, then:

```
$ temporal task-queue describe -t q --select-unversioned
  UNVERSIONED  workflow  3 ...
$ temporal task-queue describe -t q --select-unversioned --select-build-id other
  UNVERSIONED  workflow  6 ...
```

The second command has to follow within five seconds. It was wrong in 2 of 9 tries, each with a new build ID.

**Cause.** `DescribeTaskQueue` (`service/matching/matching_engine.go`) first takes what it has in its cache for each build ID. If one is missing it asks all partitions about all of them, and adds the answers to what the cache gave. Whether that had been taken yet depends on the order of a Go map. The doubled numbers then go into the cache. Forgetting what the cache gave before asking should fix it, which is part of what [#12621](https://github.com/temporalio/temporal/pull/12621) did.

**How we found it.** A recorded answer said that two tasks wait, and the next time the server said four.

## The Rust SDK hides the last worker of an activity

Seen with temporalio-client 1.4.0, on v1.33.0 and on our server.

`ActivityExecutionDescription::last_worker_identity` returns `None` if the server names a worker, and `Some("")` if it doesn't.

**Cause.** The condition is the wrong way around (`src/activity/activity_execution_info.rs`):

```rust
self.raw_info.last_worker_identity.is_empty().then_some(self.raw_info.last_worker_identity.as_str())
```

`canceled_reason`, further down in the same file, has it right: `(!reason.is_empty()).then_some(reason)`. To see it, start an activity without a workflow, let a worker fail it once, and describe it. Until it is fixed, `raw_info().last_worker_identity` has the name. Ours returns the name.

**How we found it.** By reading the file for the names of our own functions.

## The Rust SDK gives an activity an empty workflow

Seen with temporalio-sdk 1.4.0, on v1.33.0 and on our server.

In an activity that a client started without a workflow, `ctx.info()` has `workflow_id: Some("")`, `workflow_run_id: Some("")` and `activity_run_id: None`. Its documentation says that the first two are `None` then, and that the last is set. So an activity can't tell that it has no workflow, or which run it is, and an idempotency key made of the workflow's ID is the same for all of them.

**Cause.** The server sends such a task with a `workflow_execution` that is there and empty. The SDK asks only whether it is there (`src/activities.rs`):

```rust
let activity_run_id = (workflow_id.is_none() && !run_id.is_empty()).then_some(run_id);
```

To see it, print `ctx.info()` in such an activity. Our SDK takes an empty ID for none.

**How we found it.** By running the Rust SDK's client and worker against our server and Temporal's.
