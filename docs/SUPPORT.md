# What we support

What our server models of a Temporal run, feature by feature. Update it in the change that adds or removes one.

- **yes**: modeled, and covered by the simulation or a test.
- **partial**: modeled, within the limits noted.
- **server only**: our server does it, tested against a real one, but the SDK has no way to use it.
- **SDK only**: the SDK does it, tested against a real server, but our server doesn't.
- **not used yet**: written and tested, but no part of our server calls it.
- **no**: not modeled. A command that needs it is refused with `InvalidArgument`.

A start option that asks for something not modeled is refused the same way (`unsupported_start_option` in `pkg/temporal/server/handlers.blood`). Unset, empty and default values are accepted.

"Ours" names the field in `MutableState` (`pkg/temporal/server/persistence/executions`) or the function that does it. "Temporal" names where Temporal v1.33.0 keeps the same state, in `temporal/server/api/persistence/v1` unless noted.

## Run lifecycle

| Feature | Status | Ours | Temporal |
|---|---|---|---|
| Start, with `request_id` dedupe | yes | `start_request_id` | `WorkflowExecutionState.create_request_id` |
| Run status | yes | `status: RunStatus` | `WorkflowExecutionState.status` |
| Complete, fail | yes | close events | close events and `WorkflowExecutionState` |
| Terminate | yes | `terminate_workflow_execution` | same |
| Delete | yes | `delete_workflow_execution` (`pkg/temporal/server/deletion.blood`), and `temporal.Frontend.delete_workflow_execution` in the SDK, which like the Rust SDK's client has no method on a handle. An open run is terminated first, and its parent, children and waiting clients hear of that. A closed one goes at once. Temporal's stays up to half a minute if it has only just closed. A schedule can be deleted this way too. An answer that names a run that isn't there has other words ([DESIGN.md](DESIGN.md#the-server)) | `DeleteExecutionTask`, `CloseExecutionTask.delete_after_close` |
| Cancel requests | yes | `request_cancel_workflow_execution`, `cancel_requested`; the first request is kept. Clients ask with `WorkflowHandle.cancel`, waits in the workflow raise `temporal.Canceled`, and `result` says if the workflow closed as Canceled | `WorkflowExecutionInfo.cancel_requested` |
| Continue-as-new | yes | `pkg/temporal/server/continue_as_new.blood`; both runs are written together, and the next one starts at least a second after this one did ([DEFINITIONS.md](DEFINITIONS.md#continuing-as-new)). The next run has the cron schedule that the command sets, or none | `new_execution_run_id`, `WorkflowExecutionState.first_execution_run_id` |
| Workflow retry policy | yes | `retry_policy`, `attempt`, `first_execution_run_id`; the run that failed or timed out and the next one are written together, and the next one's first workflow task waits for the backoff (`backing_off`) | `WorkflowExecutionInfo.retry_*`, `attempt`, `execution_time`; `WorkflowExecutionState.first_execution_run_id` |
| Execution and run timeouts | yes | `workflow_execution_expiration_time`, for all runs of a workflow together, and `workflow_run_expiration_time` | same names in `WorkflowExecutionInfo` |
| Cron | yes | `cron_schedule`, `cron_backoff`: after a run completes, times out or fails without a retry left, the next one waits for the next time of the schedule. Nothing follows one that was canceled or terminated. `Cron` (`pkg/temporal/server/scheduler/cron.blood`) finds the same times as Temporal, also when clocks change. The SDK's `cron_schedule` sets it for a start, a signal with start or a child, and `Workflow.info()` tells it. A workflow can't read the last run's result or failure | `WorkflowExecutionInfo.cron_schedule`, `common/backoff/cron.go` |
| Reset | partial | `reset_workflow_execution` (`pkg/temporal/server/reset.blood`), `reset_run_id`. The new run has the old one's events up to the point, and signals and updates that came later are sent again unless excluded, also those of runs that this one continued as. So are later changes of the workflow's options, and `post_reset_operations` can change those once more. A reset without an update mask there, on which Temporal's server [crashes](TEMPORAL_BUGS.md#a-reset-without-an-update-mask-crashes), is refused. A reset sent twice with one request ID makes one run. A run can also be reset if the current one was deleted. Resetting to a build ID isn't supported. The timeouts start again. `auto_reset_points` are kept too, for the started event of the run that follows | `WorkflowExecutionInfo.reset_run_id`, `auto_reset_points` |
| Memo | yes | set by the start or the workflow, within Temporal's size limits. Lists and `describe` show it | `WorkflowExecutionInfo.memo` |
| Search attributes at start | yes | those that every namespace has and those that this one defines, with the same checks as when a workflow upserts them | `WorkflowExecutionInfo.search_attributes` |
| Search attributes that the namespace defines | yes | `pkg/temporal/server/custom_attributes.blood`: added, listed and removed as on Temporal's SQL stores, where each is a name for one of a fixed number of columns: 10 for `Keyword` and 3 for each other type. A new one gets the first free column, where Temporal takes any. A new definition counts at once, also on Temporal's development server; a larger one can take some seconds. In a test, `temporal.server.Operator.Served` answers for the server in the same process | `NamespaceConfig.custom_search_attribute_aliases`, `service/frontend/operator_handler.go` |
| Start delay | yes | the first workflow task waits as for a retry's backoff (`backing_off`): a signal waits too, and a cancel request or signal-with-start ends it | `first_workflow_task_backoff`, `WorkflowExecutionInfo.execution_time` |
| Completion callbacks | server only | `pkg/temporal/server/callbacks.blood`. To `temporal://system` only, which leads to a Nexus operation of this server, as by default in Temporal. Those of updates and activities are refused, as there | `completion_callbacks` |
| Time skipping, carried-over failure and result | no | a start that sets one is refused | `StartWorkflowExecutionRequest` fields |
| Summary and details of a start (user metadata) | yes | in the started event, as sent | `HistoryEvent.user_metadata` |
| Eager start of a workflow and its activities | yes | the start's answer has the first workflow task, unless that is delayed, and the answer to a workflow task has the activities it asks for (`pkg/temporal/server/eager.blood`). A start sent again gets the task again until it is answered. A signal-with-start, an update-with-start and a child don't start eagerly, as with Temporal | `eager_workflow_task`, `RespondWorkflowTaskCompletedResponse.activity_tasks` |
| Links | no | accepted and ignored, but for those that a start attaches to the open run | same request |
| Priority | partial | `pkg/temporal/server/priorities.blood`: tasks with a lower `priority_key` go first, for workflows, children and activities. `UpdateWorkflowExecutionOptions` changes that of an open workflow, and the tasks that wait go by the new one. Temporal orders queries by it too, and ours answers them first. The fairness key and weight are checked, kept and passed on, and nothing goes by them. Temporal only does with `matching.enableFairness`, off by default. The limit of 5 levels, `matching.priorityLevels`, can't be changed | `Priority`, `WorkflowExecutionInfo.priority`, `ActivityInfo.priority` |
| Child workflows | partial | `pkg/temporal/server/children.blood`, `children`, `parent`, which also names the root. A child reports how its last run ended, also after it was retried, continued as new or reset, and also to a run that a reset made of its parent. A run may wait for 2000 at once. When a run closes, also to continue as new or be retried, its open children are terminated, asked to cancel or left alone, by their parent close policy, whichever run they are in by then. From 10 children on, Temporal has a workflow of its own do that a little later. We do it at once and copy the name it leaves in the history, `temporal-sys-parent-close-policy-workflow`, but there is no such workflow to see. After a reset, a child that the new run took over isn't stopped when that closes: as on Temporal's server, it is still the child of the old run | `ChildExecutionInfo`, `WorkflowExecutionInfo.parent_*`, `root_*` |
| Signals and requests to cancel from a workflow | yes | `pkg/temporal/server/external.blood`, `requests`. A run may wait for the answers to 2000 of each. A run that a reset makes passes on again what was answered after the reset point, as Temporal's does. The request ID of such a signal is made from the run and the event, not a UUID, and the workflow that got it keeps the ID, which Temporal removes later | `RequestCancelInfo`, `SignalInfo` |
| One current run per workflow ID | yes | `Executions.current_run` | `current_executions` table |
| Run IDs | yes | UUIDs. A request that names a run has to give its workflow ID too, and a run ID that isn't a UUID is refused; the frontend's `validateExecution` says the same | `WorkflowExecutionState.run_id` |
| Request IDs | yes | a start or signal repeated with the same one is done once; a start without one gets a UUID | `WorkflowExecutionState.create_request_id`, `SignalRequestedIDs` |
| ID reuse and conflict policies | yes | `IdPolicies` in `pkg/temporal/server/start_options.blood` and `pkg/temporal/server/runs.blood`. A start that uses the open run attaches its request ID and links to it if `on_conflict_options` says so, and is known by that ID from then on. Without completion callbacks, which are refused, the SDK has no use for that, as in the Rust SDK | `WorkflowIdReusePolicy`, `WorkflowIdConflictPolicy`, `WorkflowExecutionState.request_ids` |

## Workflow tasks

| Feature | Status | Ours | Temporal |
|---|---|---|---|
| Schedule, start, complete | yes | `workflow_task: WorkflowTask` | `WorkflowExecutionInfo.workflow_task_*` |
| Fail, with cause | yes | `respond_workflow_task_failed`; terminating a run fails the task a worker holds, with cause `ForceCloseCommand` | same |
| Invalid commands fail the task | yes | the cause and message Temporal gives, then `InvalidArgument`; a retry is left to time out | same |
| Start-to-close timeout | yes | `workflow_task_timeout`, longer from the fourth attempt on (without Temporal's jitter) | `WorkflowExecutionInfo.default_workflow_task_timeout` |
| Schedule-to-start timeout (sticky queues) | yes | `sticky_timeout`; the next task is a first attempt on the normal queue | `WorkflowExecutionInfo.sticky_schedule_to_start_timeout` |
| Sticky task queues | yes | `sticky_task_queue`, with `ResetStickyTaskQueue` ([DESIGN.md](DESIGN.md#matching)). Our worker asks for one unless `WorkerOptions.max_cached_workflows` is 0, and keeps the history but not the code ([DESIGN.md](DESIGN.md#kept-histories)) | `WorkflowExecutionInfo.sticky_task_queue` |
| Transient tasks: retries write no events until one completes | yes | `WorkflowTask`, `attempt` above 1 | `WorkflowExecutionInfo.workflow_task_attempt` |
| Speculative tasks | yes | `RunMemory.speculative`, for updates; in memory, and lost in a restart | in memory |
| Buffered events while a task is in flight | yes | `buffered: Vec<Buffered>` | `buffered_events` table |
| A new task at once, in the reply to a completed one | yes | `force_create_new_workflow_task`, `return_new_workflow_task`, for local activities that take longer than a task. Once such answers without commands have followed each other for 30 minutes, Temporal times the task out, and we don't | `WorkflowExecutionInfo.workflow_task_original_scheduled_time` |
| Counts of local activity retries (`metering_metadata`) | no | the SDK doesn't send them, and the server ignores them | `RespondWorkflowTaskCompletedRequest.metering_metadata` |
| `UnhandledCommand` when buffered events would be skipped | yes | `unseen`; the worker is told, and carries on | same |
| Patches: `patched`, `deprecate_patch` | yes | as in the Rust SDK, whose histories replay here and ours there; no activation callback. Go and Java write other markers, which aren't read | in the SDKs |
| Random numbers, UUIDs and workflow info in workflow code | yes | `pkg/temporal/workflow_random.blood`, `pkg/temporal/workflow_info.blood` ([DEFINITIONS.md](DEFINITIONS.md#random-numbers-and-ids)). | in the SDKs |
| Unknown workflow type fails the task, not the run | yes | cause `WorkflowWorkerUnhandledFailure` | same cause; SDKs fall back to a dynamic workflow first |
| Dynamic workflows (one function for any type) | yes | `Worker.register_dynamic_workflow` ([DEFINITIONS.md](DEFINITIONS.md#for-any-type)) | Python, .NET, TypeScript and Go have them, Rust doesn't. Ours have no signal, query or update handlers, only `recv` and `answer` |

## Workers

| Feature | Status | Ours | Temporal |
|---|---|---|---|
| Worker build ID, SDK name and flags in history | yes | copied from polls and completed tasks. Our SDK sends the Rust SDK's flag 2 with a run's first patch | same |
| Worker versioning by deployments | yes | tasks go to the version that the deployment says, and workflows are pinned or move ([DESIGN.md](DESIGN.md#matching)). An override can say which version a workflow gets, and the children and later runs of a pinned one stay with it (`pkg/temporal/server/overrides.blood`). `UpdateWorkflowExecutionOptions` changes the override of an open one, and so can a reset (`pkg/temporal/server/workflow_options.blood`); its time skipping options are refused. A query for a workflow pinned to a drained version without workers fails at once. A pinned workflow doesn't hear that it could move to another version (`target_worker_deployment_version_changed`) | `WorkflowExecutionInfo.versioning_info` |
| Worker versioning by build ID alone | no | Temporal's older form. A worker that asks for it is refused. One that only names its version gets any task that is for no version | `WorkflowExecutionInfo.assigned_build_id` |
| A worker's version and versioning behavior | yes | `WorkerOptions.deployment_options`, with one behavior for all of a worker's workflows, `versioning_override` for one workflow, `initial_versioning_behavior` for the run after a continue-as-new, and `Workflow.current_deployment_version()` ([DEFINITIONS.md](DEFINITIONS.md#versions)). From a worker that names a version without asking for versioning, our server writes the deployment name and the build ID to history, as Temporal's does | `WorkflowTaskCompletedEventAttributes.deployment_version` |
| Commands to workers | partial | `pkg/temporal/server/worker_commands.blood`: cancels an activity whose worker runs it, also without heartbeats. That is the only command there is. Off by default, as in Temporal v1.33.0. `--worker-commands` turns it on here, and `frontend.WorkerCommandsEnabled` with `system.enableCancelActivityWorkerCommand` there. A worker asks the namespace, and does nothing more if it has none ([DEFINITIONS.md](DEFINITIONS.md#without-heartbeats)). Ours are only in memory, so a restart loses those on their way. `PollNexusTaskQueue` and `RespondNexusTaskCompleted` are there for this alone. Our worker takes commands without sending heartbeats of its own too, which Rust's doesn't | `WorkerCommandsTask` in the outbound queue, `ActivityInfo.worker_control_task_queue` |
| Worker heartbeats (`RecordWorkerHeartbeat`), listing workers | yes | `temporal worker list`, `count` and `describe` work with our server, and show our workers on both ([DEFINITIONS.md](DEFINITIONS.md#seeing-the-workers), [DESIGN.md](DESIGN.md#worker-heartbeats)). On by default, as in Temporal v1.33.0 and the Rust SDK. `FetchWorkerConfig` and `UpdateWorkerConfig` answer `Unimplemented`, as there. The list has none of Temporal's own system workers, as our server runs none. How busy the computer is and how much memory it uses is read on Linux only. The SDK says nothing of Nexus tasks, as it takes none | `service/matching/workers` |
| Describing a worker deployment, setting its current and ramping version | yes | `temporal.Frontend.describe_worker_deployment` and the two beside it ([DEFINITIONS.md](DEFINITIONS.md#worker-deployments)). A version that gets no new workflows is draining until a count, every three minutes, finds no open one that is pinned to it. The times between counts can't be changed. There is no limit on how many versions or task queues a deployment has. `ListWorkerDeployments` and `temporal worker deployment list` work, over gRPC only. The requests that create or delete deployments and versions, describe one version, or change its metadata or manager aren't there | `service/worker/workerdeployment` |
| Describing a task queue (`DescribeTaskQueue`) | server only | `temporal task-queue describe` with its options, and the plain form that the web UI uses (`pkg/temporal/server/task_queues.blood`): who polled in the last five minutes, how much waits and since when, also by priority, how fast tasks come and go, the current and ramping version, and whether a build ID can still get tasks. Four things differ. No limit on the rate of tasks is named, as there is none, and no configuration, as a queue can't have one. The numbers are always new, where Temporal's may be 5 seconds old. And every partition but the first says that nobody polls it | `service/matching` |
| Several workflows and activities on one worker | yes | `temporal.Worker` ([DEFINITIONS.md](DEFINITIONS.md#workers)); it polls only for the kinds registered | same |
| Activities run at once | yes | `WorkerOptions.max_concurrent_activities`, and `max_outstanding_local_activities` for local ones, both 100 by default ([DESIGN.md](DESIGN.md#the-worker)) | in the SDKs |
| Workflow tasks run at once | yes | `WorkerOptions.max_outstanding_workflow_tasks`, 100 by default, and `workflow_task_poller_behavior`, 5 polls | in the SDKs |
| Slots by how busy the machine is | yes | `WorkerOptions.tuner` ([DEFINITIONS.md](DEFINITIONS.md#how-many-tasks-at-once)): memory, processors and also threads. On Linux, with `temporal.Host`. There are no slot suppliers of one's own, no controller that several workers share, and no options for the controllers | in the SDKs |
| Poller autoscaling | yes | `.Autoscaling` for `WorkerOptions.workflow_task_poller_behavior` and `activity_task_poller_behavior` ([DEFINITIONS.md](DEFINITIONS.md#how-many-polls)). Our server gives the advice that Temporal's does with its default settings, over gRPC (`pkg/temporal/server/poller_scaling.blood`). In a test's process polls don't wait there, so it never says that there are too many. No worker is enrolled by its namespace (`poller_autoscaling_auto_enroll`), and there are no metrics of the server's decisions | `MakePollerScalingDecision` in matching |
| Tasks without a poll | yes | `StartWorkflowOptions.enable_eager_workflow_start` for a workflow's first task, and up to `WorkerOptions.max_eager_activity_reservations_per_workflow_task` activities, 3 by default, with the answer to a workflow task ([DESIGN.md](DESIGN.md#tasks-without-a-poll)) | in the SDKs |
| Graceful shutdown | yes | `Worker.run` stops at Ctrl-C and SIGTERM: it waits for running tasks and sends their answers, and tells activities, local ones too, to stop after `graceful_shutdown_period` ([DEFINITIONS.md](DEFINITIONS.md#stopping-a-worker)) | in the SDKs |
| Workflow code that traps or never ends | yes | with `temporal.runners.Forked`, off by default: only that workflow task fails, an update is rejected if its validator traps, and a query fails ([DEFINITIONS.md](DEFINITIONS.md#when-a-worker-crashes)). Not tested on macOS | in the SDKs, which catch a panic. The Rust SDK doesn't end a workflow that never ends |
| Surviving a crash of the worker | yes | `temporal.with_restarts` starts it again in a process of its own, fails the tasks it had, and sets a workflow aside that was in progress in two crashes ([DEFINITIONS.md](DEFINITIONS.md#when-a-worker-crashes)). Not tested on macOS | in the SDKs, which catch a panic |
| Logs from workflows, activities and the worker | yes | `std.Log`, silent on replay ([DEFINITIONS.md](DEFINITIONS.md#logs)) | in the SDKs |
| Metrics | yes | `temporal.Metrics`, with Prometheus text ([DEFINITIONS.md](DEFINITIONS.md#metrics)): of the worker, activities and the calls to the server, and a workflow's own, silent on replay | in the SDKs |
| `ShutdownWorker` | partial | the worker's polls come back empty for 30 seconds, and later tasks for its sticky queue go to the normal one. The list of workers gets its last heartbeat. Over gRPC only | `CancelOutstandingWorkerPolls` in matching |

## Commands

| Command | Status | Notes |
|---|---|---|
| `ScheduleActivityTask` | yes | see Activities |
| `StartTimer` | yes | |
| Summary and details of any command | yes | copied to its event. The SDK sets the summary of timers and activities |
| Event groups of any command | server only | copied to its event. The SDK sets none |
| `CompleteWorkflowExecution`, `FailWorkflowExecution` | yes | must be the last command |
| `CancelTimer`, `RequestCancelActivityTask`, `CancelWorkflowExecution` | yes | [DEFINITIONS.md](DEFINITIONS.md#cancellation) says when the SDK sends them |
| `StartChildWorkflowExecution` | yes | our server refuses one for [another namespace](#namespaces) |
| `RequestCancelExternalWorkflowExecution` | yes | our server refuses one for [another namespace](#namespaces). The SDK sends it for children and for any other workflow ([DEFINITIONS.md](DEFINITIONS.md#other-workflows)) |
| `SignalExternalWorkflowExecution` | yes | the same. The SDK can't name another namespace |
| `ContinueAsNewWorkflowExecution` | yes | must be the last command. The next run gets the search attributes that this one ends with, unless the command has some |
| `RecordMarker` | yes | the SDK sends it for patches and local activities |
| `UpsertWorkflowSearchAttributes` | yes | kept with the run, as `search_attributes`, within Temporal's size limits. The SDK sends it for `Workflow.upsert_search_attributes` and for patches |
| `ModifyWorkflowProperties` | yes | changes the memo, the only property it has. The SDK sends it for `Workflow.upsert_memo` |
| `ProtocolMessage` (updates) | yes | names a message that accepts or completes an update |

## Activities

| Feature | Status | Ours | Temporal |
|---|---|---|---|
| Schedule, start, complete, fail | yes | `PendingActivity` | `ActivityInfo` |
| Retry with backoff | yes | `RetryPolicy`: initial and maximum interval, backoff, maximum attempts, non-retryable error types (matched against an application failure's type) | `ActivityInfo` retry fields |
| Start-to-close timeout | yes | `start_to_close` | `ActivityInfo.start_to_close_timeout` |
| Schedule-to-start timeout | yes | `schedule_to_start`, counted again for each attempt; never retried | `ActivityInfo.schedule_to_start_timeout` |
| Schedule-to-close timeout | yes | `schedule_to_close`, for all attempts together; no retry starts after it | `ActivityInfo.schedule_to_close_timeout`, `retry_expiration_time` |
| Timeouts left unset, too long or invalid | yes | `activity_timeouts`: filled in, cut or refused as Temporal does | `chasm/lib/activity/validator.go` |
| Timeouts in the retry policy's non-retryable types | yes | `TemporalTimeout:StartToClose` and `TemporalTimeout:Heartbeat`, for activities and workflows. The other two timeouts are never retried | `retrypolicy.IsRetryableFailure` |
| Task queue and ID of an activity | yes | `ActivityOptions.task_queue` and `activity_id` ([DEFINITIONS.md](DEFINITIONS.md#activities)). A second open activity with the same ID fails the workflow task | `ActivityInfo.task_queue`, `activity_id` |
| Why retries stopped (`retry_state`) | yes | `RetryStop`, or cancellation was requested | `RetryState` |
| Heartbeats and heartbeat timeout | yes | `record_activity_task_heartbeat`, `heartbeat_timeout`, `last_heartbeat_at`, `heartbeat_details`; the reply says if cancellation was requested | `ActivityInfo.heartbeat_timeout`, `last_heartbeat_*` |
| Cancellation | yes | `cancel_requested_id`, `respond_activity_task_canceled`. A running activity asks `Activity.is_canceled` and stops with `temporal.Canceled` ([DEFINITIONS.md](DEFINITIONS.md#stopping-when-asked)). It hears of it with a heartbeat, or by a command to its worker if the server has them on | `ActivityInfo.cancel_requested` |
| Finishing an activity later | yes | `temporal.WillCompleteAsync` and `Client.get_async_activity_handle` ([DEFINITIONS.md](DEFINITIONS.md#finishing-later)). By ID, a client can also complete an activity that no worker has, as on Temporal | `RespondActivityTaskCompletedById` and the like |
| Last failure on retries | yes | `last_failure`, in the started event and as the cause of a timeout | `ActivityInfo.retry_last_failure` |
| Stale-attempt rejection | yes | attempt checked against the task token | same |
| Local activities | yes | in the SDK ([DEFINITIONS.md](DEFINITIONS.md#local-activities)), with the Rust SDK's markers and rules. The schedule-to-close timeout ends one when it falls due; Rust's core can run past it while one waits for a slot or a retry. Go and Java write other markers, which aren't read | markers (`RecordMarker`) |

## Activities without a workflow

A client starts these by themselves ([DEFINITIONS.md](DEFINITIONS.md#without-a-workflow)). Attempts, timeouts, heartbeats and tokens are those above. `tests/fixtures/standalone_activities` has a real server's answers to eight scenarios, field by field, and ours gives the same.

| Feature | Status | Ours | Temporal |
|---|---|---|---|
| Start, with `request_id` dedupe | yes | `start_activity_execution`, `Client.start_activity` | `StartActivityExecution` (`chasm/lib/activity`) |
| ID reuse and conflict policies | yes | `id_reuse_policy`, `id_conflict_policy`; the links of a start that finds one open are kept | same |
| Start delay | yes | `start_delay`. The timeouts count from its end | same, `activity.startDelayEnabled`, on by default |
| Eager start | server only | the first attempt comes with the answer. The Rust SDK's client doesn't ask for it either | `activity.enableEagerStart`, on by default |
| Waiting for the outcome | yes | `ActivityExecutionHandle.result`; the server holds the call for up to a minute | `PollActivityExecution` |
| Describing, and waiting for the next change | yes | `ActivityExecutionHandle.describe`. The wait, by `long_poll_token`, is on the server only | `DescribeActivityExecution` |
| Cancel, terminate | yes | `ActivityExecutionHandle.cancel` and `terminate`. Terminating sends no command to the worker, as on Temporal | same |
| Finishing it later, by token and by ID | yes | `ActivityIdentifier.ByIdStandalone` | same |
| Lists, counts and search attributes | yes | `Client.list_activities`, `scan_activities`, `count_activities`. Queries know `ActivityId`, `ActivityType` and `ExecutionStatus` | `ListActivityExecutions`, `CountActivityExecutions` |
| Priority, headers, summary | yes | `ActivityStartOptions` | same |
| Deleting one | yes | `delete_activity_execution` (`pkg/temporal/server/deletion.blood`), and `temporal.Frontend.delete_activity_execution` in the SDK, as the Rust SDK has no method for it. An open one is terminated first. Who waits for it hears of that, on ours always ([more](TEMPORAL_BUGS.md#a-client-may-not-hear-how-a-deleted-activity-ended)) | `DeleteActivityExecution` |
| Pause, unpause, reset, new options | no | refused with Temporal's own error, and `DescribeNamespace` says so | off by default (`history.enableStandaloneActivityOperatorCommands`), but on in `temporal server start-dev` |
| Terminating, deleting or canceling many | no | `StartBatchOperation` refuses these with Temporal's own error | off by default (`frontend.enableBatchOperationsForStandaloneActivities`), but on in `temporal server start-dev` |
| Completion callbacks | no | refused with Temporal's own error | off by default (`activity.enableCallbacks`) |
| Worker versions | partial | A task goes to the version that new workflows go to. It can't be pinned to one, as Temporal's code has that still to do | same |

These differ:

- `DescribeActivityExecution` gives no name and version of the worker's SDK, and no principals.
- If a workflow's call names the run of such an activity, both answer `NotFound`. Temporal's message then names its internal archetypes.
- Temporal shortens a failure of more than 4 KB when it tries an activity again, also a workflow's. We keep all of it.

## Timers and signals

| Feature | Status | Ours | Temporal |
|---|---|---|---|
| Start and fire timers | yes | `PendingTimer` | `TimerInfo` |
| Cancel timers | yes | `take_timer` | `TimerInfo` and `TimerCanceled` |
| Signals, buffered during a task | yes | `Buffered.Signal` | `buffered_events` |
| Signal `request_id` dedupe | yes | `signal_request_ids` | `signal_requested_ids` set |
| Signal-with-start | yes | `pkg/temporal/server/signal_with_start.blood`. The start options it refuses are those that a start refuses | one write, with the signal before the first workflow task |
| Update-with-start | yes | `ExecuteMultiOperation` (`pkg/temporal/server/update_with_start.blood`), with one start and one update of the same workflow. It refuses a start with a cron schedule, a delay or an eager start, as Temporal does. A failure says how each of the two went | the start is one write; the update is in memory until a worker accepts it, as any other is |
| Queries | yes | `Queries` (`pkg/temporal/server/queries.blood`), in memory: sent directly, or with the next workflow task while one is pending. One buffered query per run, as Temporal's default is. A query fails a second before its client gives up if no worker that could answer has polled for 20 seconds. The failure behind a failed query keeps only its message | not persisted |
| Updates | yes | `UpdateInfo` once accepted, `RunMemory.updates` before (`pkg/temporal/server/updates.blood`, `run_memory.blood`): stages, IDs, messages, speculative tasks, and the limits of 10 in flight, 20 MB in flight and 2000 in a run. No completion callbacks. One that a reset carried over may never end, [as on Temporal](TEMPORAL_BUGS.md#an-update-that-a-reset-carried-over-never-ends) | `UpdateInfo`; those not accepted yet are only in memory |

## Schedules

Our server keeps schedules, runs them and answers for them. In a test, `temporal.server.Schedules.Served` answers for the server in the same process.

A schedule is a workflow of the server's own, called `temporal-sys-scheduler:` and its ID. On ours a client can only terminate or delete it. On Temporal's, a signal, a query, a reset or a request to cancel also reaches the server's code for schedules, which isn't made for that ([more](TEMPORAL_BUGS.md#a-request-to-cancel-breaks-a-schedule)). Ours also refuses to start a workflow whose ID begins with `temporal-sys-`.

| Feature | Status | Ours | Temporal |
|---|---|---|---|
| Creating, describing, updating, deleting, triggering, backfilling and pausing | yes | `temporal.Client.create_schedule` ([DEFINITIONS.md](DEFINITIONS.md#schedules)), `pkg/temporal/server/schedule_requests.blood` | a workflow in the worker service, `service/worker/scheduler` |
| Specs: intervals, calendars, cron strings, exclusions, start and end times, jitter | yes | `compile_spec`: the same times, jitter and error messages as a real server | `spec.go`, `calendar.go` |
| Time zones | yes | `TimeZones.System` reads the system's time zone database, in the directories Go looks in. Without one only UTC works, as Blood has no copy to fall back on | Go's `time/tzdata`, and the system's |
| Overlap policies, catchup window, pausing on failure, limited actions, backfills, conflict tokens | yes | `Scheduler`, which decides, and `pkg/temporal/server/schedules.blood`, which has history do it (`MutableState.machine`, `owner`) | `workflow.go`, `buffer.go` |
| Memo, headers, summary and details for the workflows it starts | yes | `StartWorkflowOptions`, in the action | `NewWorkflowExecutionInfo.memo`, `header`, `user_metadata` |
| Listing schedules | yes | `temporal.Client.list_schedules`. As on Temporal's server, a query can only ask for `ScheduleId` and `TemporalSchedulePaused`. `ScheduleNextActionTime` and the three others of Temporal's newer kind of schedule can be named, and have no value | visibility, `prepareSchedulerQuery` |
| Counting schedules, `CountSchedules` | server only | `count_schedules`. The client doesn't ask | `CountSchedules` |
| The times to come, `ListScheduleMatchingTimes` | server only | `list_schedule_matching_times`. The client doesn't ask | a query to the schedule's workflow |
| The schedule's own memo and search attributes | server only | in its run. The client doesn't set them. An update that has search attributes takes away those that the namespace defines and that it leaves out |
| Keeping a workflow's ID | no | v1.33.0 ignores it too | `SchedulePolicies.keep_original_workflow_id` |
| Time skipping | no | Temporal refuses it as well, unless it is configured to allow it | `SchedulePatch.time_skipping_config` |

## Arguments and payloads

| Feature | Status | Notes |
|---|---|---|
| One payload per argument | yes | workflow, activity and signal inputs are argument lists |
| `json/plain` | yes | the default for everything we write |
| `binary/null` | yes | JSON `null`, and the result of a function that returns nothing. No payload at all also reads as nothing |
| `binary/plain` | yes | `Vec<u8>` and `Option<Vec<u8>>`. They also read from a JSON array of numbers |
| `binary/protobuf`, `json/protobuf` | yes | for a message in `temporal.Protobuf` or `temporal.ProtobufJson`. The message's JSON form is written by hand (`temporal.ProtoJson`). We name the message in `messageType`, which Rust leaves out, because Python and TypeScript need it to read one |
| Other encodings | partly | with a payload converter. Reading one without is a `PayloadDecode` failure that names it. Code that only passes the payload on keeps it as it is |
| Custom payload converters | yes | for a type, in `temporal.Converted` ([DEFINITIONS.md](DEFINITIONS.md#activities)), as Rust's `TemporalSerializable`. One that fails also fails what would send the value. None that replaces the converter of all values |
| Payload codecs (encryption, compression) | yes | a layer around the client ([DEFINITIONS.md](DEFINITIONS.md#payload-codecs)). They encode headers too, as in Rust, and are told whose workflow and activity a value is of. No storing of large payloads elsewhere, which is experimental in the other SDKs |
| Encoded failure attributes | yes | if the codec asks for them. Those of other SDKs are read with or without a codec |
| Serialization context | partly | the namespace and the workflow's ID. Nothing about the activity |
| Headers | yes | on every call, from the start to the next run ([DEFINITIONS.md](DEFINITIONS.md#headers)). Those of a local activity aren't in its marker, as in Rust |
| Interceptors | yes | layers around `temporal.Frontend`, `temporal.Workflow` and `temporal.Activities` ([DEFINITIONS.md](DEFINITIONS.md#interceptors)). A workflow names its own; a worker has no list of them |
| Workflow type names | yes | the name as written; no case changes |
| None to six arguments for workflows, signals, queries, updates and validators | yes | A tuple in generic calls, one by one in the functions the derives write ([DEFINITIONS.md](DEFINITIONS.md#several-arguments)). As in Rust, several are read only if the number is exact |
| Names on the wire for workflows, signals, queries, updates and activities | yes | the name in Blood, unless given another ([DEFINITIONS.md](DEFINITIONS.md#names)). |
| Typed activity calls | yes | `@derive(temporal.ActivityDefinitions)`; declared failures are typed ([DEFINITIONS.md](DEFINITIONS.md)) |
| Typed signals | yes | `temporal.Signal`, `Workflow.recv`, `WorkflowHandle.signal` ([DEFINITIONS.md](DEFINITIONS.md)) |
| Signal and query handlers with shared state | yes | `@derive(temporal.WorkflowDefinition)`, `temporal.State` ([DEFINITIONS.md](DEFINITIONS.md#with-handlers)) |
| Several sequences of steps at once | yes | `temporal.all`, `temporal.both`. They share the workflow's state and signals, and take turns in the Rust SDK's order. A branch can't continue the workflow as new ([DEFINITIONS.md](DEFINITIONS.md#several-things-at-once)) |
| Waiting for the state with a time limit | yes | `State.wait_until_within` |
| Waiting for all handlers, and a warning when a workflow ends before them | yes | `Workflow.all_handlers_finished`, `unfinished_policy` ([DEFINITIONS.md](DEFINITIONS.md#waiting-for-handlers)) |
| Update handlers and validators | yes | `@temporal.update`, `@temporal.validator` ([DEFINITIONS.md](DEFINITIONS.md#updates)) |
| Typed updates from a client | yes | `WorkflowHandle.execute_update`, `start_update`, `get_update_handle` ([DEFINITIONS.md](DEFINITIONS.md#clients)); sent again if the server lost it, with Rust's retry times but without its jitter |
| Typed updates that start their workflow | yes | `Client.execute_update_with_start_workflow`, `start_update_with_start_workflow` ([DEFINITIONS.md](DEFINITIONS.md#clients)), with the names and rules of the Rust SDK |
| Retries of client calls | yes | `ClientOptions.retry_options`, with Rust's rules and defaults ([DEFINITIONS.md](DEFINITIONS.md#clients)). A worker's calls, `result()` and updates have their own instead, which these options don't change. Retries aren't logged |
| Typed queries | yes | `temporal.Query`, `Workflow.answer`, `WorkflowHandle.query` ([DEFINITIONS.md](DEFINITIONS.md)) |
| `temporal workflow metadata` | partial | A workflow's current details, and not which handlers it has, as in the Rust SDK ([DEFINITIONS.md](DEFINITIONS.md#current-details)) |
| `temporal workflow stack` | yes | Says what each part of the workflow waits for, without lines of code ([DEFINITIONS.md](DEFINITIONS.md#what-a-workflow-waits-for)) |
| Workflows of other SDKs with several arguments | yes | `temporal.Args2` to `Args6` in the definition, or `temporal.Client.start_workflow_untyped` |
| Activity info and heartbeats | yes | `temporal.Activity` ([DEFINITIONS.md](DEFINITIONS.md)) |
| Failure details | yes | `Failure.details`, one payload each, `cause` and `next_retry_delay` ([DEFINITIONS.md](DEFINITIONS.md#failures)). A stack trace of another SDK is kept and can be read, and ours have none, as Blood can't tell where a failure is raised. An application failure's category isn't read, but is passed on |
| Failure converters | yes | `PayloadCodec.encode_failure` and `decode_failure` for all failures, and `temporal.FailureType` for one type ([DEFINITIONS.md](DEFINITIONS.md#payload-codecs)) |

## Visibility

| Feature | Status | Notes |
|---|---|---|
| Describing a workflow | partial | `WorkflowHandle.describe` ([DEFINITIONS.md](DEFINITIONS.md#describing-a-workflow)), `pkg/temporal/server/describe.blood`, and `temporal workflow describe` works. Four things differ. Temporal still lists the activities that a run had when it closed, and we don't keep them. The time a workflow task was first scheduled is that of the last one if a worker asked for more time. State transitions are counted by writes. A run that isn't there is named by its run ID only. A pause is never there, as nothing makes one |
| Listing workflows | yes | `temporal.Client.list_workflows` ([DEFINITIONS.md](DEFINITIONS.md#finding-workflows)), and `temporal workflow list` works |
| Counting workflows | yes | `temporal.Client.count_workflows`, with `GROUP BY ExecutionStatus` or `TemporalNamespaceDivision` |
| The query language | yes | as on Temporal's SQLite: no `ORDER BY`, and `GROUP BY` only for `ExecutionStatus`. In a `Text` attribute, accents are ignored on Latin letters up to U+017F, where SQLite knows more |
| Speed with many runs | differs | The server reads the records one after another, and Temporal's database has an index for each attribute. A list stops when its page is full, and a count reads them all |
| `ScanWorkflowExecutions`, `ListOpenWorkflowExecutions`, `ListClosedWorkflowExecutions` | no | Older calls. Temporal answers them with the same lists |
| Batch operations | yes | terminating, canceling, signaling, deleting and resetting the workflows of a query or a list, and changing their options (`pkg/temporal/server/batches.blood`, `batch_requests.blood`), with `temporal.BatchOperations` in the SDK. A job is a state machine, so its history has only a start and an end, and `DescribeWorkflowExecution` shows no activity of it ([DESIGN.md](DESIGN.md#the-server)). A client can only stop, terminate or delete it. It can't do anything to activities. The event that starts it has no input. A job ID can't begin with `temporal-sys-` | a workflow of the server's own worker (`service/worker/batcher`) |

## Namespaces

Every call is for one namespace, and sees nothing of the others.

| Feature | Status | Notes |
|---|---|---|
| Registering, describing by name or ID, listing, updating, deprecating | yes | `pkg/temporal/server/namespaces.blood`, and `temporal.Namespaces` in the SDK ([DEFINITIONS.md](DEFINITIONS.md#namespaces)), where deprecating is an update of the state. The checks, defaults and errors are those that a real server gave (`tests/fixtures/namespaces`) |
| Deleting | yes | as on Temporal's server: the name is free at once, and what was in it goes within seconds. `default` can be deleted too, and `temporal-system` can't |
| A name that nobody has | yes | `NamespaceNotFound` with its details, for every call |
| Retention | yes | **The server program deletes closed runs**, with their histories, once they are as old as their namespace says: a day for `default` and for those of `--namespace`, as in `temporal server start-dev`, and at least an hour. To keep them longer, update the namespace: `temporal operator namespace update --namespace default --retention 720h`. It counts for runs that close from then on. A test's own server keeps everything. Temporal adds up to half an hour to each |
| At the start | yes | `--namespace NAME` or `-n NAME` makes one beside `default`, as often as wanted, like `temporal server start-dev`'s |
| Children, signals and cancels in another namespace | no | refused with Temporal's own error. There it is off by default (`system.enableCrossNamespaceCommands`) |
| Bad binaries | partial | stored and listed. Neither server looks at them any more |
| Global namespaces, clusters, archival | no | refused as by a Temporal server with one cluster. `DescribeNamespace` says that there is no archival |
| `SoftDeleteNamespace`, `RestoreNamespace` | no | v1.33.0 answers `Unimplemented` too |

## Nexus

| Feature | Status | Notes |
|---|---|---|
| Endpoints: creating, updating, deleting, getting, listing | server only | `pkg/temporal/server/endpoints.blood`. `temporal operator nexus endpoint` works. The checks, defaults and errors are those that a real server gave (`tests/fixtures/endpoints`). A namespace that an endpoint leads to can't be deleted, as on Temporal's server |
| Endpoints that lead to a URL | partial | stored and listed. Nothing is sent there, and an operation waits until its timeout. Temporal's server does the same unless it is set up for callbacks |
| Operations of workflows: calls, results, failures, retries, timeouts | yes | `@derive(temporal.NexusService)`, see [DEFINITIONS.md](DEFINITIONS.md#nexus-operations). It replays the Rust SDK's histories (`tests/fixtures/rust_nexus`). In the server: `pkg/temporal/server/operations.blood`, `pkg/temporal/server/nexus_tasks.blood`, also between two namespaces. `tests/fixtures/nexus` has what a real server told both workers, and the histories. Defaults are Temporal's: 10 seconds for an answer, retries after 1 second and up to an hour, 30 operations at once, and a minute's rest for an endpoint after six failures in a row. Retries have no jitter |
| Workers that do operations | yes | `Worker.register_nexus_service`, with the handlers as a layer. Rust's failures, links and tokens. Answers are in the format that servers understand since they have `temporal_failure_responses` |
| Operations that a workflow does | yes | `temporal.Nexus.start_workflow`. In the server: `pkg/temporal/server/callbacks.blood`. A handler starts a workflow with the callback that it was sent, or attaches the callback to an open one. However its last run ends, the operation ends the same way, also if that is faster than the handler's own answer. `tests/fixtures/nexus_async` has what a real server did |
| Operations that a client starts without a workflow | yes | `Client.start_nexus_operation`, with result, token, cancel, terminate, describe, list and count. In the server: `pkg/temporal/server/standalone_operations.blood`, also deleting them. On by default, as in Temporal. `tests/fixtures/standalone_operations` has what a real server answered. `temporal nexus operation` works. Completion callbacks are refused, as by default in Temporal. Not checked: how many links a start has, and how large they are |
| Operations in tests without a server | yes | `execute_locally`, `simulate`, `each_fault` and the rest of `temporal.testing` run them and break them, see [TESTING.md](TESTING.md#with-nexus-operations) |
| Canceling an operation | yes | all four cancellation types. Its handler is asked as soon as the operation has started, and again if it can't answer. The workflow hears whether that went well |
| Resetting a workflow with operations | server only | the new run calls those again that hadn't started, hears of the others what the old one did, and gets the results that come later. `reset_reapply_exclude_types` leaves that out |
| Failures in the format that SDKs used before Temporal's own | partial | without their details |
| Workers with versions | SDK only | the worker says its version. On our server, any worker of the queue gets a Nexus task |

## Temporal's own programs

| Feature | Status | Notes |
|---|---|---|
| The `temporal` CLI | partial | its commands work where the request is there, as the other tables say |
| The web UI | partial | Every page opens with v2.61.0 and looks as it does with Temporal's server, and its buttons work ([README.md](../README.md#run-the-server)). It hides three things, as the namespace doesn't have them: the workflows whose tasks keep failing ("Failures"), batches of activities, and pausing, resetting and changing an activity |
| What the server is (`GetClusterInfo`) | differs | The version is `1.33.0+temporal-blood`: the version of Temporal whose API we answer, and our name. The web UI compares the number with the one that a feature came with. The store is `memory` or `sqlite`. There is no cluster ID, and no list of supported clients, as none is turned away |
| What the server can do (`GetSystemInfo`, `DescribeNamespace`) | differs | Both name what we have and nothing else. Against Temporal v1.33.0, `GetSystemInfo` lacks `internal_error_differentiation` and `server_scaled_deployments`, and a namespace lacks `reported_problems_search_attribute`, `standalone_activity_batch_operations` and `standalone_activity_operator_commands` |

## Persistence layout

| Feature | Status | Notes |
|---|---|---|
| A run's state in Temporal's records and tables | yes | The records are Temporal's own definitions, unchanged. We don't set the fields of features we don't have, and store IDs as text |
| History in batches, on branches | yes | `history_node` and `history_tree`. A reset's new run shares the events before that point. Temporal numbers writes with the shard's task IDs, ours count along a branch |
| Paged history reads | yes | 256 events a page; Temporal's limit is 256 batches |
| Following a history (`wait_new_event`, `temporal workflow show --follow`) | yes | An answer about an open run has a token. A call with it waits up to 20 seconds for new events, or until a second before the client gives up. A wait for the close event lasts as long. Who follows an open run that is deleted gets `NotFound` and not the termination. On Temporal's server either can happen, mostly `NotFound`. A wait for the close event gets the termination on both. Ours [leaves out no events](TEMPORAL_BUGS.md#a-client-that-reads-small-pages-may-miss-events) between small pages |
| A history from its end (`GetWorkflowExecutionHistoryReverse`, as Temporal's web UI reads it) | server only | As it was at the first page: what comes later isn't in the next ones, nor are the events of a workflow task that aren't in history yet |
| Per-item tables | yes | activities, timers, signal request IDs and buffered events |
| Matching's tasks | yes | `tasks`, one queue for each partition. The database numbers them. How far a partition has been read isn't stored in `task_queues`: finished tasks are deleted, and a restart begins with the first one left |
| An activity's attempt in its tasks | differs | A task for an earlier attempt never starts a later one. In Temporal it can, before the retry is due, unless `system.enableActivityRetryStampIncrement` is on, which it isn't by default. We put the attempt in the `stamp` field, as if it were, and add how often the activity was given to matching again because its workflow moved. The next change of a run's options numbers the tasks in the same way |
| CHASM nodes | partial | Schedules and activities without a workflow are in `chasm_node_maps`, and which run of such an activity is current is in `current_chasm_executions`, as in Temporal. Temporal also stores an empty root node (`chasm_nodes`) with each new run of a workflow. We leave it out, as nothing we have uses it |
| An activity without a workflow | differs | Its nodes have the API's messages: the start, the request to cancel, the outcome, and an `ActivityExecutionInfo` for the rest. Temporal has records of its own there (`chasm/lib/activity/proto`). Neither server can read the other's |
| A poll when matching can't reach history | differs | It fails with `Unavailable`, and the worker polls again. In Temporal the poll goes on waiting. Either way the task stays in matching |
| Timer, transfer and visibility queues | yes | `timer_tasks`, `transfer_tasks` and `visibility_tasks`. Each shard has its own of each. How far they are is stored with the shard |
| Visibility's records | yes | `executions_visibility`, without the columns that Temporal's database makes from the search attributes |
| Nexus endpoints | yes | `nexus_endpoints`, with Temporal's `NexusEndpoint` in the row. The table's version is in `nexus_endpoints_partition_status`, as there |
| Namespaces | differs | `namespaces` has the API's `DescribeNamespaceResponse` in the row, where Temporal has its own `NamespaceDetail`, and a column for when a deleted one goes |
| Shards, range IDs | differs | `shards`. Each namespace has its own, so six tables have a `namespace_id` that Temporal's don't ([DESIGN.md](DESIGN.md#storage)). A workflow's hash is Temporal's. There is one shard for each namespace unless a program that embeds the server asks for more |
| Shards that move between hosts | in tests | a server is one process with one history host. In simulations it can have more, with Temporal's rules for who may write and where a request goes next |
| Number of shards | yes | in `cluster_metadata_info`, decided when the database is new |
| Crash consistency | yes | `tests/crash_tests.blood`, on `std.sim`'s simulated disk |
