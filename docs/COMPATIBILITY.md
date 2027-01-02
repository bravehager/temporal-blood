# Compatibility

Which programs from Temporal's own test suites and samples can be written and run with this SDK and server. The rows come from Temporal's sources, not from our tests, so they also show what is missing. [SUPPORT.md](SUPPORT.md) lists what the server models, feature by feature.

"Works" means that we can write the same behavior. It doesn't mean that our code passes Temporal's own test harness, whose workers are written in other languages.

## Sources

- **Features:** [temporalio/features](https://github.com/temporalio/features/tree/57e79c636e13a487ffec8adf9207e4e51f5594b0/features), the suite Temporal runs against every SDK. One row per folder with a feature in it. Those marked "specification only" describe a feature that no SDK implements there.
- **Python hello samples:** [temporalio/samples-python](https://github.com/temporalio/samples-python/tree/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/hello). One row per sample.
- **Rust SDK workflow tests:** the [workflow tests of release 1.4.0](https://github.com/temporalio/sdk-rust/tree/v1.4.0/crates/sdk-core/tests/integ_tests/workflow_tests), and [workflow_tests.rs](https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/sdk-core/tests/integ_tests/workflow_tests.rs) beside them. One row per behavior, naming the tests it stands for.

## Statuses

- **works**: a test or sample of ours shows it. Names in quotes are tests in `tests/`, `samples/` or `pkg/`. A demo is a scenario in `tests/demo.blood`. Programs ported for this list are in `tests/compatibility_tests.blood` and `tests/update_compat_tests.blood`.
- **untested**: nothing seems to be missing, but no test shows it. The row says what to test. "Tried" means it ran once, in a test that wasn't kept.
- **blocked**: something is missing, and the row names all of it. A program that works only when restructured around what we lack counts as blocked.
- **not planned**: outside what this server and SDK are for.

When something is built, go through the rows that name it, then run `tools/count-compatibility.py` to update the two tables below. When moving to newer sources, add a row for each new feature, sample or test.

## Totals

| Source | Entries | works | untested | blocked | not planned |
|---|---|---|---|---|---|
| Features | 141 | 126 | 0 | 7 | 8 |
| Python hello samples | 22 | 20 | 0 | 1 | 1 |
| Rust tests, in groups | 129 | 109 | 1 | 16 | 3 |
| Rust tests, one by one | 285 | 253 | 1 | 28 | 3 |

## Blockers

What is missing, by how many features and samples need it. "Only" counts those that need nothing else. The Rust columns count tests, not rows.

| Blocker | Missing from | What is missing | Features and samples: blocks | only | Rust tests: blocks | only |
|---|---|---|---|---|---|---|
| worker versioning | both | Routing tasks by a build ID alone, and telling a pinned workflow that it could move to another version, which is experimental in Temporal's API and in the Rust SDK | 6 | 6 | 1 | 1 |
| Nexus | both | The system's own operation, which signals a workflow and starts it | 1 | 1 | 0 | 0 |
| TLS | both | Both ends speak cleartext only | 1 | 1 | 0 | 0 |
| event group markers | SDK | Groups that a workflow puts its commands in, and the one of each signal or update handler. The server copies them to the events. Experimental in the Rust SDK | 0 | 0 | 19 | 19 |
| worker execution and options | SDK | Catching an activity's panic without losing the worker, and a hook for when a worker stops | 0 | 0 | 5 | 5 |
| patch activation | SDK | A callback on the worker that says whether a new patch may be written yet. Experimental in the Rust SDK | 0 | 0 | 3 | 3 |

## Features

| Feature | Status | Evidence or blockers |
|---|---|---|
| activity/basic_no_workflow_timeout | works | `samples/hello_world`, "the workflow returns its activity's result" |
| activity/cancel_abandon (specification only) | works | "how an activity is canceled is an option of it" |
| activity/cancel_try_cancel | works | "how an activity is canceled is an option of it" |
| activity/cancel_wait_cancel (specification only) | works | "how an activity is canceled is an option of it" |
| activity/heartbeating (specification only) | works | "heartbeats are throttled, and the last one reaches the retry" |
| activity/retry_on_error | works | demo `exhausted`: retries run out and the workflow sees the failure |
| activity/running_concurrently (specification only) | works | demo `parallel` |
| activity/shutdown | works | "activities have the grace period to finish, and are then told to stop"; "activities are told to stop on a real server" |
| activity/standalone | works | "a client starts activities without a workflow on a real server"; "our server runs activities without a workflow as the recorded real one did" |
| bugs/go/activity_start_race | not planned | Reproduces a Go SDK replay bug |
| bugs/go/child_workflow_cancel_panic | not planned | Reproduces a Go SDK panic |
| build_id_versioning/activity_and_child_on_correct_version | blocked | worker versioning |
| build_id_versioning/continues_as_new_on_correct_version | blocked | worker versioning |
| build_id_versioning/only_appropriate_worker_gets_task | blocked | worker versioning |
| build_id_versioning/unversioned_worker_gets_unversioned_task | blocked | worker versioning |
| build_id_versioning/unversioned_worker_no_task | blocked | worker versioning |
| build_id_versioning/versions_added_while_worker_polling | blocked | worker versioning |
| child_workflow/cancel_abandon | works | "children start, end and are canceled on our server" |
| child_workflow/cancel_try_cancel (specification only) | works | "children start, end and are canceled on our server" |
| child_workflow/cancel_wait_completed (specification only) | works | "children start, end and are canceled on our server" |
| child_workflow/cancel_wait_requested (specification only) | works | "children start, end and are canceled on our server" |
| child_workflow/handle (specification only) | works | "a parent waits for its child to start and then for its result" |
| child_workflow/result | works | "children start, end and are canceled on our server" |
| child_workflow/retry (specification only) | works | "children start, end and are canceled on our server" |
| child_workflow/signal | works | "children start, end and are canceled on our server" |
| child_workflow/start (specification only) | works | "a parent waits for its child to start and then for its result" |
| child_workflow/throws_on_execute | works | "children start, end and are canceled on our server" |
| child_workflow/throws_on_start (specification only) | works | "a child that doesn't start says why" |
| child_workflow/throws_on_termination (specification only) | works | "children start, end and are canceled on our server" |
| child_workflow/throws_on_timeout (specification only) | works | "children start, end and are canceled on our server" |
| client/http_proxy | not planned | HTTP proxy support in the client's transport |
| client/http_proxy_auth | not planned | HTTP proxy support in the client's transport |
| client/http_proxy_nativeconn | not planned | HTTP proxy support in the client's transport (only the TypeScript SDK implements it) |
| client/http_proxy_nativeconn_auth | not planned | HTTP proxy support in the client's transport (only the TypeScript SDK implements it) |
| continue_as_new/continue_as_same | works | "what a new run gets from the one before it" |
| continue_as_new/signals_block_continue_as_new (specification only) | works | "signals_block_continue_as_new: a signal in time is handled before the run ends" |
| continue_as_new/updates_do_not_block_continue_as_new | works | "an update sent while the workflow continues as new is handled in the next run" |
| data_converter/binary | works | "binary: bytes are the same binary/plain payload in the argument and the result" |
| data_converter/binary_protobuf | works | "binary_protobuf: a message is the same binary/protobuf payload in the argument and the result" |
| data_converter/codec | works | "with a codec nothing can be read on our server, and everything arrives" |
| data_converter/empty | works | "empty: an activity's null argument is a binary/null payload" |
| data_converter/failure | works | "failures have causes and retry delays, and a codec changes them, on our server"; "failures have causes and retry delays, and a codec changes them, on a real server". The stack traces are empty, as Blood can't tell where a failure is raised |
| data_converter/json | works | "json: the argument and result are the same json/plain payload in history" |
| data_converter/json_protobuf | works | "json_protobuf: a message is the same json/protobuf payload in the argument and the result" |
| data_converter/transfer_types | works | "a type of one's own goes out as its converter says, everywhere"; "a client reads a type of one's own in the failure and the heartbeat of an activity"; "a client's call fails if what it sends can't be converted". Standalone activities and Nexus have rows of their own |
| deployment_versioning/aa_clean_old_deployments | not planned | Test-suite housekeeping that deletes old deployments |
| deployment_versioning/routing_auto_upgrade | works | "workflows stay with their version or move on our server too"; "a workflow that upgrades moves to the current version on a real server" |
| deployment_versioning/routing_pinned | works | "workflows stay with their version or move on our server too"; "a pinned workflow stays with its version on a real server" |
| deployment_versioning/routing_with_override | works | "an override says which version gets a workflow on our server"; "an override says which version gets a workflow on a real server" |
| deployment_versioning/routing_with_ramp | works | "tasks go to the versions that a real server sends them to"; "a real server sends tasks to versions in the same way" |
| eager_activity/non_remote_activities_worker | works | "a worker gets tasks without a poll on our server"; "a worker gets tasks without a poll on a real server" |
| eager_workflow/successful_start | works | "a worker gets tasks without a poll on our server"; "a worker gets tasks without a poll on a real server" |
| external_storage (specification only) | not planned | Storing large payloads elsewhere is experimental in every SDK that has it |
| local_activity/backoff_with_persistent_timer (specification only) | works | "a failed attempt is tried again by the worker, or after a timer if the wait is long" |
| local_activity/cancel_abandon (specification only) | works | "canceling a local activity" |
| local_activity/cancel_failing (specification only) | works | "canceling a local activity", "canceling a local activity that the worker waits to try again" |
| local_activity/cancel_try_cancel (specification only) | works | "canceling a local activity", "a canceled local activity is told to stop" |
| local_activity/cancel_wait_completed (specification only) | works | "canceling a local activity" |
| local_activity/complete_after_shutdown (specification only) | works | "a worker that is told to stop finishes its local activities" |
| local_activity/complete_eventually (specification only) | works | "a local activity longer than a workflow task is run once" |
| local_activity/complete_immediately (specification only) | works | `samples/hello_local_activity` |
| local_activity/concurrent (specification only) | works | "local activities, timers and activities at once" |
| local_activity/non_retryable_error_from_activity (specification only) | works | "a failure that says so isn't tried again" |
| local_activity/non_retryable_error_in_options (specification only) | works | "a failure of a type that the options name isn't tried again" |
| local_activity/one_success_one_fail (specification only) | works | "a failure that will be tried again leaves no marker" |
| local_activity/retry_on_error (specification only) | works | "a failed attempt is tried again by the worker, or after a timer if the wait is long" |
| local_activity/serial (specification only) | works | "local activities one after another share a workflow task, and workflow time goes on in it" |
| local_activity/shutdown_sends_cancellation (specification only) | works | "local activities have the grace period to finish, and are then told to stop and start over on the next worker"; "a local activity is told to stop, and starts over on the next worker, on a real server". They are told once the grace period is over, like other activities, also with `Abandon` |
| nexus/async_cancellation | works | "our workers do and call Nexus operations on a real server", `cancel_completed` |
| nexus/async_cancellation_abandon | works | "our workers do and call Nexus operations on a real server", `cancel_abandon` |
| nexus/async_cancellation_try_cancel | works | "our workers do and call Nexus operations on a real server", `cancel_try` |
| nexus/async_cancellation_wait_requested | works | "our workers do and call Nexus operations on a real server", `cancel_requested` |
| nexus/async_operation_error | works | "our workers do and call Nexus operations on a real server", `async_fails` |
| nexus/async_schedule_to_close_timeout | works | "our workers do and call Nexus operations on a real server", `times_out` |
| nexus/async_start_to_close_timeout | works | "an operation that isn't started or done in time fails" |
| nexus/async_success | works | "our workers do and call Nexus operations on a real server", `async` |
| nexus/operation_not_found | works | "a service or an operation that the worker doesn't have isn't found" |
| nexus/parallel_sync_operations | works | "our workers do and call Nexus operations on a real server", `two_at_once` |
| nexus/schedule_to_close_timeout | works | "a workflow hears how an operation failed"; server: `tests/fixtures/nexus`, `close_timeout` |
| nexus/schedule_to_start_timeout | works | "an operation that isn't started or done in time fails" |
| nexus/service_not_found | works | "a service or an operation that the worker doesn't have isn't found" |
| nexus/standalone/async_failure | works | "a client starts operations on a real server"; "our server runs Nexus operations without a workflow as the recorded real one did" |
| nexus/standalone/async_success | works | "a client starts operations on a real server"; "our server runs Nexus operations without a workflow as the recorded real one did" |
| nexus/standalone/sync_failure | works | "a client starts operations on a real server"; "our server runs Nexus operations without a workflow as the recorded real one did" |
| nexus/standalone/sync_handler_error_non_retryable | works | "a client starts operations on a real server"; "our server runs Nexus operations without a workflow as the recorded real one did" |
| nexus/standalone/sync_success | works | "a client starts operations on a real server"; "our server runs Nexus operations without a workflow as the recorded real one did" |
| nexus/sync_handler_error_non_retryable | works | "operations come out as their handlers say" |
| nexus/sync_operation_canceled | works | "operations come out as their handlers say" |
| nexus/sync_operation_error | works | "our workers do and call Nexus operations on a real server", `sync_fails` |
| nexus/sync_operation_error_codec | works | "what an operation takes and gives is encoded, and a call that fails is made again" |
| nexus/sync_success | works | "our workers do and call Nexus operations on a real server", `sync` |
| nexus/sync_success_codec | works | "what an operation takes and gives is encoded, and a call that fails is made again" |
| nexus/sync_success_codec_retry | works | "what an operation takes and gives is encoded, and a call that fails is made again" |
| nexus/sync_unexpected_handler_error | works | "what an operation takes and gives is encoded, and a call that fails is made again" |
| query/successful_query | works | "successful_query: a query between signals sees each count" |
| query/timeout_due_to_no_active_workers | works | "timeout_due_to_no_active_workers: a query ends at the caller's deadline" (the deadline is `with_timeout` around the query) |
| query/unexpected_arguments | works | "unexpected_arguments: a wrong or missing argument fails the query, and an extra one is dropped" (Go instead gives a missing argument its default) |
| query/unexpected_query_type_name | works | "a query that can't be answered says why, and leaves the workflow alone" |
| query/unexpected_return_type | works | "unexpected_return_type: a text answer read as a number fails the query" |
| reset/reset_and_delete | works | "reset_and_delete: the run that a reset made is deleted, and the first one stays" |
| schedule/backfill | works | "the requests about schedules are the same on our server" |
| schedule/basic | works | "a schedule's whole life on our server" |
| schedule/cron | works | "the requests about schedules are the same on our server" |
| schedule/duplicate_error | works | "a schedule's whole life on our server" |
| schedule/pause | works | "a schedule's whole life on our server" |
| schedule/trigger | works | "a schedule's whole life on our server" |
| search_attributes/set (specification only) | works | "a client sets them at each kind of start, and reads them". An `Int` with two values can't be sent, as in the Rust SDK |
| search_attributes/upsert (specification only) | works | "a workflow reads and changes them, and sends only what differs" |
| serialization_context/activity_payloads | works | "a codec knows whose activity each value is of on our server"; "a codec knows whose activity each value is of on a real server" |
| serialization_context/async_activity_completion | works | "a codec knows whose activity each value is of on our server"; "a codec knows whose activity each value is of on a real server" |
| serialization_context/child_workflow_payloads | works | "with a codec nothing can be read on our server, and everything arrives" |
| serialization_context/child_workflow_payloads_default_id | works | "with a codec nothing can be read on our server, and everything arrives" |
| serialization_context/continue_as_new | works | "with a codec nothing can be read on our server, and everything arrives" |
| serialization_context/external_signal | works | "keys change and codecs fail on our server" |
| serialization_context/failure | works | "a codec knows whose activity each value is of on our server"; "a codec knows whose activity each value is of on a real server" |
| serialization_context/local_activity_payloads | works | "a codec knows whose activity each value is of on our server"; "a codec knows whose activity each value is of on a real server" |
| serialization_context/workflow_payloads | works | "with a codec nothing can be read on our server, and everything arrives" |
| signal/activities | works | "signal_activities: a signal handler runs five activities at once" |
| signal/basic | works | demo `signals`; "a workflow receives typed signals in order, and skips what it can't read" |
| signal/child_workflow | works | "children start, end and are canceled on our server" |
| signal/external | works | demo `signals`; "signals are buffered and delivered in order" |
| signal/prevent_close | works | "seeded runs under faults keep every invariant" covers a signal arriving during the completing task (`UnhandledCommand`) |
| signal/signal_with_start | works | "sends_signal_with_create_wf: a signal starts a workflow, or reaches the one that runs" |
| signal/workflow_to_workflow (specification only) | works | "children start, end and are canceled on our server" |
| system_nexus/signal_with_start | blocked | Nexus |
| telemetry/metrics | works | "a workflow's metrics are counted once, whatever runs again"; "a client counts and measures its calls to the server" |
| timer (specification only) | works | demo `timer`; "canceling a scope stops what is in it, and what is in scopes inside it" |
| tracing/encoded_headers | works | "with a codec nothing can be read on our server, and everything arrives". Its interceptors carry the trace, as those of `samples/trace_id` do |
| update/activities | works | "update_activities: an update handler runs five activities at once" |
| update/async_accepted | works | "async_accepted, deduplication: a slow update is accepted first, and asked for by ID"; "updates reach our server over gRPC" returns once it is accepted |
| update/basic | works | "hello_update: an update ends the workflow's wait" |
| update/basic_async | works | "updates reach our server over gRPC": one is rejected and one runs, each asked for after `start_update` |
| update/client_interceptor | works | "layers around a client change what a query and an update are given" |
| update/deduplication | works | "async_accepted, deduplication: a slow update is accepted first, and asked for by ID"; "one ID is one update" |
| update/non_durable_reject | works | "non_durable_reject, validation_replay: only what was accepted is in history, and a replay doesn't validate" |
| update/self | works | "update/self: an activity updates the workflow that runs it", with a client of its own |
| update/task_failure | works | `tools/check-runners.sh`, with `temporal.runners.Forked`: a validator that traps rejects the update, and a handler that does fails the workflow task. The workflow goes on, and takes that update, once its code is put right |
| update/validation_replay | works | "non_durable_reject, validation_replay: only what was accepted is in history, and a replay doesn't validate" |
| update/worker_restart | works | "update/worker_restart: another worker finishes the update" |
| worker_shutdown/poll_complete_on_shutdown | works | "activities are told to stop on a real server" |
| workflow_cancellation/reason | works | "a canceled workflow cleans up, wherever the cancel comes" |

## Python hello samples

| Sample | Status | Evidence or blockers |
|---|---|---|
| hello_activity | works | `samples/hello_world` |
| hello_activity_async | works | `samples/hello_world`; activities are ordinary functions |
| hello_activity_choice | works | "hello_activity_choice: the workflow picks an activity for each item" |
| hello_activity_heartbeat | works | demo `heartbeat`; "a worker's heartbeats reach our server over gRPC" |
| hello_activity_method | works | "an order is charged once": the activities' layer `needs` a ledger service |
| hello_activity_multiprocess | works | Its workflow is the heartbeat sample: demo `heartbeat`. The process pool is particular to Python |
| hello_activity_retry | works | `samples/hello_activity_retry`, "the activity succeeds on its fourth attempt" |
| hello_async_activity_completion | works | "an activity is finished from outside on our server" |
| hello_cancellation | works | "workflow code cancels, is canceled and cleans up, on a real server" |
| hello_change_log_level | not planned | Configures Python's logging of workflow task failures |
| hello_child_workflow | works | "children start, end and are canceled on our server" |
| hello_continue_as_new | works | `samples/hello_continue_as_new` |
| hello_cron | works | "a workflow, a child and a signal can start on a cron schedule on our server" |
| hello_exception | works | "a failure a workflow lets through says which activity it was" |
| hello_local_activity | works | `samples/hello_local_activity` |
| hello_mtls | blocked | TLS |
| hello_parallel_activity | works | demo `parallel` |
| hello_patch | works | "deprecating a patch", "removing a deprecated patch" and "a new step behind a patch" in `pkg/temporal/testing/upgrades_tests.blood` |
| hello_query | works | "a signal handler lets the main function go on" asks before the signal and after the workflow has closed |
| hello_search_attributes | works | "search attributes on a real server, from their definition to a list" |
| hello_signal | works | "hello_signal: a workflow waits for either of two signals" |
| hello_update | works | "hello_update: an update ends the workflow's wait" |

## Rust SDK workflow tests

| File and behavior | Status | Evidence or blockers | Tests |
|---|---|---|---|
| workflow_tests.rs: Several runs on one task queue | works | "parallel_workflows_same_queue: one worker serves 25 runs at once", "slow_completes_with_small_cache: 20 runs finish though completions are slow" | `parallel_workflows_same_queue`, `slow_completes_with_small_cache` |
| workflow_tests.rs: Shutdown ends a blocked poll | works | "a worker that shuts down gets no more tasks" | `shutdown_aborts_actively_blocked_poll` |
| workflow_tests.rs: A failed workflow task is retried | works | demo `task_failure`; "an unknown workflow type fails the workflow task and leaves the run open" | `fail_wf_task` |
| workflow_tests.rs: A workflow that fails | works | demo `uncaught_failure` | `fail_workflow_execution` |
| workflow_tests.rs: Signals, including one that arrives as the workflow completes | works | "signals are buffered and delivered in order"; "seeded runs under faults keep every invariant" | `signal_workflow`, `signal_workflow_signal_not_handled_on_workflow_completion` |
| workflow_tests.rs: A task timeout with signals arriving | works | "wft_timeout_doesnt_create_unsolvable_autocomplete: signals survive a workflow task that times out" | `wft_timeout_doesnt_create_unsolvable_autocomplete` |
| workflow_tests.rs: Deployment version in workflow info | works | "a workflow knows which version of its worker began it on our server"; "a workflow knows which version of its worker began it on a real server" | `deployment_version_correct_in_wf_info` |
| workflow_tests.rs: Fail the workflow on nondeterminism, as configured | works | "code that doesn't fit its history fails the workflow if the worker is told so, and otherwise the task" | `nondeterminism_errors_fail_workflow_when_configured_to` |
| workflow_tests.rs: Out-of-order history after a restart | blocked | worker execution and options | `history_out_of_order_on_restart` |
| workflow_tests.rs: Timer summary | works | "a summary goes out with the command" | `pass_timer_summary_to_metadata` |
| activities.rs: Run activities, with several arguments or untyped | works | demo `hello`; "a workflow and an activity take two arguments each" | `multi_arg_activity`, `one_activity_only`, `untyped_activity_only`, `activity_workflow` |
| activities.rs: Retries and non-retryable failures | works | demo `retry`, `declined`; "a failure type the retry policy lists isn't retried" | `activity_non_retryable_failure`, `activity_non_retryable_failure_with_error`, `workflow_observes_non_retryable_activity`, `activity_retry` |
| activities.rs: A panicking activity fails the attempt and is retried | works | `tools/check-restarts.sh`: with `with_restarts`, in a new worker process. The other activities of the worker lose an attempt too | `activity_panics_are_retryable` |
| activities.rs: An activity type the worker does not serve | works | "a worker runs only the activities registered on it" | `unregistered_activity_type_fails_activity_task_not_worker` |
| activities.rs: An argument that fails to serialize | works | "a workflow task fails if the workflow sends what can't be converted"; "a workflow can go on after a value that can't be converted" | `propagated_activity_input_conversion_failure_fails_workflow_task`, `activity_input_conversion_failure_can_be_caught` |
| activities.rs: Start-to-close timeout reaches the workflow | works | "a timeout keeps saying which timeout it was" | `started_activity_timeout` |
| activities.rs: A long activity past its timeout | works | "long_activity_timeout_repro: a running worker outlasts start-to-close and carries on" | `long_activity_timeout_repro` |
| activities.rs: A retry sees the latest heartbeat details | works | "heartbeats are throttled, and the last one reaches the retry" | `activity_failure_includes_latest_heartbeat_on_retry` |
| activities.rs: Activity cancellation: every cancellation type, late completions, a cancel before the start is sent | works | "how an activity is canceled is an option of it", "what is canceled in the workflow task that started it is never sent", "canceling what has ended does nothing" | `activity_cancellation_try_cancel`, `activity_cancellation_plus_complete_doesnt_double_resolve`, `activity_cancellation_wait_cancellation_completed`, `activity_cancellation_abandon`, `one_activity_abandon_cancelled_before_started`, `one_activity_abandon_cancelled_after_complete`, `abandoned_activities_ignore_start_and_complete`, `immediate_activity_cancelation` |
| activities.rs: An abandoned activity fails later | works | "one_activity_abandon_cancelled_then_fails: an abandoned activity's failure doesn't matter" | `one_activity_abandon_cancelled_then_fails` |
| activities.rs: An activity that missed a heartbeat is told to stop | works | "an activity whose heartbeat comes too late is told to stop" | `activity_cancelled_after_heartbeat_times_out` |
| activities.rs: The worker itself tells an activity that its time is up | works | "an activity that sends no heartbeats still hears that its time is up, and its answer is dropped" | `activity_can_be_cancelled_by_local_timeout` |
| activities.rs: Cancellation delivered without a heartbeat | works | "activity_cancel_delivered_without_heartbeat: an activity that sends no heartbeats and isn't eager is canceled", and the same with one that is eager; "an activity that sends no heartbeats is canceled on a real server that has commands". Off by default on both servers ([how to turn it on](DEFINITIONS.md#without-heartbeats)) | `activity_cancel_delivered_without_heartbeat` |
| activities.rs: Graceful shutdown cancels running activities | works | "activities have the grace period to finish, and are then told to stop"; "activities are told to stop on a real server" | `graceful_shutdown` |
| activities.rs: Activity interceptors | works | "layers around activities change their input and result, and see how they end" | `activity_interceptor_wraps_activity_execution`, `activity_inbound_interceptor_can_mutate_activity_input`, `activity_interceptor_observes_activity_error` |
| activities.rs: Activity interceptors around local activities | works | "layers around activities change their input and result, and see how they end" | `activity_interceptor_wraps_local_activity_execution` |
| activities.rs: Activity interceptors around panics | blocked | worker execution and options | `activity_interceptor_observes_activity_panic` |
| activities.rs: Completing an activity later | works | "an activity is finished from outside on our server" | `async_activity_completion_workflow` |
| activities.rs: Activity summary | works | "a summary goes out with the command" | `pass_activity_summary_to_metadata` |
| cancel_external.rs: Cancel another workflow from a workflow | works | "children start, end and are canceled on our server", "a workflow signals its child and another workflow, and cancels both", "a signal or a cancel that can't be passed on fails" | `sends_cancel_to_other_wf`, `cancel_missing_external_wf_returns_not_found`, `sends_cancel_canned` |
| cancel_wf.rs: Cancel propagates to timers, activities, local activities and children | works | "canceling a workflow reaches a timer, an activity, a local activity and a child at once, on our server"; "canceling a workflow reaches a timer, an activity, a local activity and a child at once, on a real server" | `workflow_cancellation_propagates_to_operations` |
| cancel_wf.rs: Workflow cancellation: details, shielded cleanup, how the run closes | works | "a canceled workflow cleans up, wherever the cancel comes", "a cancel lasts, so the next wait raises it too", "workflow code cancels, is canceled and cleans up, on a real server" | `workflow_cancellation_records_details`, `cancel_during_timer`, `detached_token_shields_work_after_workflow_cancellation`, `workflow_failed_cancellation_propagates_details`, `wf_completing_with_cancelled` |
| child_workflows.rs: Start a child and get its result | works | "children start, end and are canceled on our server" | `child_workflow_happy_path`, `untyped_child_workflow_happy_path`, `single_child_workflow_until_completion`, `child_workflow_unit_result_none_payload` |
| child_workflows.rs: A child that fails to start | works | "a child that doesn't start says why" | `single_child_workflow_start_fail` |
| child_workflows.rs: Child arguments or signals that fail to serialize | works | "a workflow can go on after a value that can't be converted" | `child_workflow_start_serialization_failure_returns_error`, `child_workflow_signal_serialization_failure_returns_error` |
| child_workflows.rs: Signal a child | works | "a workflow signals its child and another workflow, and cancels both" | `signal_child_workflow` |
| child_workflows.rs: Cancel after continue-as-new | works | "children start, end and are canceled on our server" | `cancel_child_workflow_after_continue_as_new` |
| child_workflows.rs: Cancel a child after canceling an external workflow | works | "a workflow signals its child and another workflow, and cancels both" | `cancel_child_after_cancel_external_uses_correct_seq` |
| child_workflows.rs: Child summary | works | "a child's summary and details are in its first event" | `pass_child_workflow_summary_to_metadata` |
| child_workflows.rs: Child cancellation, abandonment and reasons | works | "children start, end and are canceled on our server", "a child canceled in the task that starts it never starts" | `abandoned_child_bug_repro`, `abandoned_child_resolves_post_cancel`, `cancelled_child_gets_reason`, `cancel_child_workflow`, `cancel_child_workflow_runtime_shape`, `child_workflow_cancellation_propigates`, `cancel_child_workflow_lang_thinks_not_started_but_is`, `cancel_already_complete_child_ignored`, `single_child_workflow_cancel_before_sent`, `cancel_child_before_started_event`, `cancel_child_before_started_event_exposes_cancelled_error`, `cancel_child_wf_before_started_event_real_server`, `cancel_child_result_future_does_not_fail_wft` |
| chunking.rs: Task chunking with local activity heartbeats | works | "a history with two tasks that had no commands before a marker replays" | `workflow_task_chunking_replays_compatible_histories` |
| client_interactions.rs: Typed signals and queries, and a query that fails | works | "a workflow receives typed signals in order, and skips what it can't read"; "a query that can't be answered says why, and leaves the workflow alone" | `test_typed_signal`, `test_typed_query`, `test_fallible_query` |
| client_interactions.rs: Typed and untyped updates and validators | works | "updates are validated, run and answered", "test_untyped_update: an update by name takes and gives plain JSON" | `test_typed_update`, `test_typed_signal_query_update`, `test_untyped_signal_query_update`, `test_update_validation` |
| client_interactions.rs: A signal handler that waits on workflow state | works | "test_async_signal: a signal handler waits on the workflow's state" | `test_async_signal` |
| client_interactions.rs: Static summary and details | works | "our server describes a workflow the same way", "a client describes a workflow by its handle" | `static_summary_and_details_visible_after_start` |
| client_interactions.rs: Client interceptors | works | "layers around a client run in order, the last one first" | `client_interceptors_respect_registration_order` |
| continue_as_new.rs: Random streams after continue-as-new | works | "a workflow draws the same numbers when it runs again, in branches and handlers too" | `continue_as_new_reseeds_named_random_streams` |
| continue_as_new.rs: The continue-as-new hint | blocked | worker versioning. The hint itself works: "a workflow learns that the server suggests to continue as new" | `continue_as_new_suggested_flag_exposed` |
| continue_as_new.rs: Clearing search attributes | works | "the next run gets them all, unless the workflow says which" | `clear_search_attributes_on_continue_as_new` |
| continue_as_new.rs: Continue as new and close | works | "continue_as_new: twenty workflows of five runs each on one worker" | `continue_as_new_happy_path`, `continue_as_new_multiple_concurrent`, `wf_completing_with_continue_as_new` |
| determinism.rs: Changed code fails the task, and recovers when fixed | works | "replaying with changed code reports nondeterminism"; "every kind of code change is caught on replay" | `test_determinism_error_then_recovers`, `test_wf_task_rejected_properly_due_to_nondeterminism` |
| determinism.rs: Changed code around a patch marker | works | "a patch whose call is gone is named" | `repro_channel_missing_because_nondeterminism` |
| determinism.rs: Fail the workflow, not the task, on nondeterminism | works | "code that doesn't fit its history fails the workflow if the worker is told so, and otherwise the task" | `changed_code_before_a_replayed_timer_fails_the_workflow_with_langs_error`, `changed_code_that_core_finds_fails_the_workflow_with_cores_error` |
| determinism.rs: The same, at a local activity | untested | Change the code at the result of a local activity in a history, on a worker with `workflow_failure_errors` | `changed_code_at_a_replayed_local_activity_result_starts_no_second_timer` |
| determinism.rs: A changed activity ID or type | works | "a changed activity ID isn't deterministic"; "every kind of code change is caught on replay"; "code that no longer matches its history is told" | `activity_id_or_type_change_is_nondeterministic` |
| determinism.rs: A changed child ID or type | works | "code that starts another child than history has isn't deterministic" | `child_wf_id_or_type_change_is_nondeterministic` |
| determinism.rs: Deterministic random in workflows | works | "a workflow draws the same numbers when it runs again, in branches and handlers too"; "a workflow draws the same numbers on a real server" | `random_workflow_replays` |
| determinism.rs: A panicking workflow fails the task | works | `tools/check-runners.sh`: with `temporal.runners.Forked`, and the worker goes on. `tools/check-restarts.sh`: with `with_restarts`, in a new worker process | `test_panic_wf_task_rejected_properly` |
| determinism.rs: The replaying flag after a panic | blocked | worker execution and options | `task_fail_causes_replay_unset_too_soon` |
| determinism.rs: A nondeterministic future in a workflow | works | The compiler refuses a workflow that reads the real clock or draws real random numbers: `tools/check-refusals.sh` | `nondeterministic_future_detection_fails_wft` |
| eager.rs: Eager workflow start | works | "a worker gets tasks without a poll on our server"; "a worker gets tasks without a poll on a real server" | `eager_wf_start`, `eager_wf_start_different_clients` |
| event_groups.rs: Event group markers on child workflow commands | blocked | event group markers | `pass_event_group_markers_on_start_child_workflow`, `event_groups_child_workflow_cancel`, `event_groups_child_workflow_signal`, `event_groups_child_workflow_cancel_handle` |
| event_groups.rs: Event group markers on local activities | blocked | event group markers | `event_group_markers_persist_to_history_events`, `pass_event_group_markers_on_schedule_local_activity`, `event_groups_local_activity_cancel_and_backoff` |
| event_groups.rs: Event group markers across activities, timers, local activities and children | blocked | event group markers | `event_groups_attach_to_timer_activity_la_and_child` |
| event_groups.rs: Event group markers from signal and update handlers | blocked | event group markers | `event_groups_implicit_signal_and_update_handlers` |
| event_groups.rs: Event group markers on external, search attribute and patch commands | blocked | event group markers | `event_groups_cancel_external_upsert_and_patch_commands` |
| event_groups.rs: Event group markers on Nexus cancellation | blocked | event group markers | `event_groups_nexus_operation_cancel` |
| event_groups.rs: Event group markers across continue-as-new | blocked | event group markers | `event_groups_continue_as_new` |
| event_groups.rs: Event group labels through a converter or a codec | blocked | event group markers | `event_groups_label_payload_uses_default_converter`, `event_groups_label_payload_is_codec_encoded_but_ids_are_not` |
| event_groups.rs: Event group markers on activities and timers | blocked | event group markers | `pass_event_group_markers_on_schedule_activity`, `pass_event_group_markers_on_start_timer`, `event_groups_labels_scopes_and_aggregation`, `event_groups_aggregation`, `event_groups_timer_commands` |
| interceptors.rs: Interceptors that go on after a signal or update handler | works | "a workflow waits for its handlers in every order"; "a handler that changes nothing as it ends still lets the workflow go on, also with a layer's work after it". What such a layer waits for is always the workflow's, as the compiler refuses the rest | `all_handlers_finished_waits_for_handler_chain`, `all_handlers_finished_tracks_nondeterministic_futures`, `rejected_update_does_not_leave_a_handler_in_progress` |
| interceptors.rs: Interceptors of a branch or a handler | works | "a layer in a branch is around that branch alone"; "layers around a workflow with handlers are around each of its calls" | `workflow_context_is_branch_and_handler_local_during_replay` |
| interceptors.rs: Interceptors that aren't deterministic | works | The compiler refuses an interceptor that reads the real clock: `tools/check-refusals.sh` | `nondeterministic_future_detection_is_respected_for_interceptors`, `nondeterministic_future_detection_is_respected_for_async_signal_interceptors`, `nondeterministic_future_detection_is_respected_for_async_update_interceptors` |
| interceptors.rs: Interceptors around child workflows | works | "layers around a workflow change what it sends and what it gets, each in its turn" | `workflow_outbound_interceptors_wrap_child_start_and_completion` |
| interceptors.rs: Workflow interceptors | works | "layers around a workflow with handlers are around each of its calls"; "layers around a workflow change what it sends and what it gets, each in its turn" | `workflow_interceptors_mutate_inputs_and_replace_outputs`, `workflow_interceptors_wrap_execute_in_order`, `workflow_initialize_interceptor_mutates_init_input`, `sdk_future_before_next_produces_an_activation`, `inbound_interceptor_context_operations_use_the_outbound_chain_around_next`, `workflow_outbound_interceptors_mutate_activity_calls_and_results` |
| interceptors.rs: An interceptor for each run | works | "what a layer keeps is of one run, and the same when that runs again" | `workflow_interceptor_constructors_create_unified_per_instance_interceptors` |
| interceptors.rs: How often an interceptor's future is polled | not planned | About Rust's futures. Blood has none | `workflow_interceptors_are_polled_once_during_construction` |
| local_activities.rs: Local activities during updates | works | "histories with updates that came while a local activity ran replay", "a signal, a query and an update that come while a local activity runs" | `long_local_activity_with_update` |
| local_activities.rs: Local activity summary | works | "a marker has the summary, and the arguments if asked for" | `local_activity_with_summary` |
| local_activities.rs: Local activity cancellation | works | "canceling a local activity", "a canceled local activity is told to stop", "a canceled local activity that fails isn't tried again", "what is canceled when a local activity starts ends before it" | `cancel_immediate`, `ordinary_failure_after_local_activity_cancel_does_not_retry`, `cancel_after_act_starts`, `la_resolve_same_time_as_other_cancel`, `immediate_cancel`, `cancel_after_act_starts_canned` |
| local_activities.rs: Queries while local activities run | works | "a signal, a query and an update that come while a local activity runs" | `query_during_wft_heartbeat_doesnt_accidentally_fail_to_continue_heartbeat`, `queries_can_be_received_while_heartbeating` |
| local_activities.rs: Queries at odd moments while local activities run | works | "a query is answered at any moment, and a short local activity runs once", and the same with two and with a long one; "a query sees what the workflow has seen by then"; "a query on its own doesn't run a local activity that the workflow would start next". Our SDK answers each query of a task, with a failure if need be: "a query that can't be answered says why, and leaves the workflow alone" | `la_resolved_while_answering_attached_query_replays_like_live`, `attached_query_completion_without_response_fails_task`, `attached_query_on_heartbeat_task_forces_replacement`, `local_activity_results_across_attached_query`, `legacy_query_before_forced_task_leaves_la_result_held`, `la_resolve_during_legacy_query_does_not_combine`, `legacy_query_must_not_execute_local_activity`, `legacy_query_while_waiting_on_la_is_buffered` |
| local_activities.rs: Queries and cancellation together | works | "a query that comes with the task that cancels a local activity is answered, and the workflow waits for it to stop" | `la_cancelled_with_query_responses_forces_new_task` |
| local_activities.rs: Workflow task heartbeating | works | "a workflow task is answered before it times out, and the next one goes on", "a local activity longer than a workflow task is run once", "the local activities of a lost workflow task run again", "a workflow task that fails keeps no results" | `local_act_two_wfts_before_marker`, `local_act_heartbeat`, `two_las_with_heartbeat`, `resolved_las_not_recorded_if_wft_fails_many_times` |
| local_activities.rs: Heartbeats around failures and wakeups | works | "a local activity runs again after a task that failed, though an earlier one kept it"; "tasks that only keep the workflow don't wake a condition"; "a local activity that ends while the worker sends an answer is on time"; "a local activity is told to stop if its workflow task fails" | `one_la_heartbeating_wft_failure_still_executes`, `local_activity_with_heartbeat_only_causes_one_wakeup`, `heartbeat_timeout_does_not_overlap_local_activity_resolution_activation`, `wft_failure_cancels_running_las` |
| local_activities.rs: Retries, backoff timers and timeouts | works | "a failed attempt is tried again by the worker, or after a timer if the wait is long", "an attempt that takes too long is tried again, and one with no more tries fails", "one waits for its next try in a timer, and another in the worker", "after a timer, a local activity has what is left of its time, and all of its time to begin", "the timeouts that end a local activity" | `local_act_retry_timer_backoff`, `local_act_retry_long_backoff_uses_timer`, `local_act_fail_and_retry`, `timer_backoff_concurrent_with_non_timer_backoff`, `x_to_close_timeout`, `schedule_to_close_timeout_across_timer_backoff`, `test_schedule_to_start_timeout`, `test_schedule_to_start_timeout_not_based_on_original_time`, `start_to_close_timeout_allows_retries` |
| local_activities.rs: A failure that sets its own retry delay | works | "a failure's own retry delay counts before the retry policy's, also for whether there is a timer" | `local_act_retry_explicit_delay` |
| local_activities.rs: Counting the attempts for metering | not planned | `metering_metadata` is for Temporal Cloud | `local_act_records_nonfirst_attempts_ok` |
| local_activities.rs: Replay of local activity markers | works | "markers of older versions of the Rust SDK are read as it reads them", "histories of a worker that kept losing the workflow replay" | `weird_la_nondeterminism_repro`, `second_weird_la_nondeterminism_repro`, `third_weird_la_nondeterminism_repro`, `old_batched_local_activity_history_replays` |
| local_activities.rs: Replay of local activity markers around heartbeats and evictions | works | "a worker that takes over gives a local activity the same origin"; "a local activity that beats a timer cancels it, and replays"; "markers that come in another order than their local activities began replay"; "local activities that start others in the same task leave all their markers in its answer". We keep no cache. What comes of an eviction there comes of a lost task here: "after a crash, the local activities of the lost task run again" | `replay_after_heartbeat_keeps_local_activity_origin`, `repro_nondeterminism_with_timer_bug`, `eviction_while_la_result_held_executes_la_again`, `zero_cache_doesnt_evict_before_wft_is_answered`, `eviction_with_buffered_la_marker_replays_only_completed_la`, `replay_out_of_order_local_activity_markers_is_deterministic` |
| local_activities.rs: Delivery during shutdown, and after the workflow closes | works | "a worker that is told to stop finishes its local activities", "a local activity that still runs when its run ends leaves nothing" | `local_activities_can_be_delivered_during_shutdown`, `local_activity_after_wf_complete_is_discarded` |
| local_activities.rs: Run local activities, in series, in parallel and between timers | works | `tests/local_activity_tests.blood`, in tests whose comments name these | `one_local_activity`, `local_act_concurrent_with_timer`, `local_act_then_timer_then_wait_result`, `long_running_local_act_with_timer`, `local_act_fanout`, `local_act_many_concurrent`, `local_act_null_result`, `local_act_command_immediately_follows_la_marker`, `one_la_success`, `local_activity_marker_optionally_includes_arguments`, `local_activity_resolutions_are_delivered_incrementally`, `mixed_la_completion_times`, `two_sequential_las`, `las_separated_by_timer` |
| modify_wf_properties.rs: Change the memo from a workflow | works | "a workflow reads and changes its memo" | `workflow_modify_props` |
| modify_wf_properties.rs: Read the changed memo as a client | works | "a workflow reads and changes its memo" | `sends_modify_wf_props` |
| nexus.rs: Nexus operation cancellation | works | "our SDK replays the Nexus operations of the Rust SDK"; "a workflow cancels an operation that takes too long" | `nexus_cancel_before_start`, `workflow_cancellation_propagates_to_started_nexus_operation`, `nexus_cancellation_types` |
| nexus.rs: Nexus tasks at shutdown | blocked | worker execution and options | `nexus_must_complete_task_to_shutdown` |
| nexus.rs: Nexus operations | works | "a workflow calls an operation that is done at once, and one that goes on"; "a workflow hears how an operation failed"; "what becomes of an abandoned operation doesn't matter to the workflow" | `nexus_basic`, `nexus_async`, `nexus_abandoned_operation_outcome_is_ignored` |
| nexus_standalone.rs: Standalone Nexus operations | works | "a client starts operations on a real server"; "a client describes, finds and ends an operation" | `nexus_standalone`, `nexus_standalone_management_and_visibility` |
| nexus_typed.rs: Typed Nexus operations | works | "operations come out as their handlers say" | `nexus_typed`, `nexus_typed_async` |
| nexus_workers.rs: Nexus worker | works | "our workers do and call Nexus operations on a real server" | `nexus_worker` |
| patches.rs: Patch markers together with search attributes | works | `tests/patches_tests.blood`, in tests of the same names | `many_patches_combine_in_search_attrib_update`, `patch_marker_size_overflow_replay_is_deterministic` |
| patches.rs: Patching: markers, replay and deprecation | works | `tests/patches_tests.blood`, in tests of the same names | `writes_change_markers`, `can_add_change_markers`, `replaying_with_patch_marker`, `patched_on_second_workflow_task_is_deterministic`, `can_remove_deprecated_patch_near_other_patch`, `deprecated_patch_removal`, `v1_and_v4_changes`, `v2_and_v3_changes`, `same_change_multiple_spots` |
| patches.rs: Holding a new patch back during a rollout | blocked | patch activation | `patch_activation_callback_is_memoized_across_replay`, `declined_patch_can_roll_out_to_old_worker`, `activated_patch_replays_without_consulting_declining_callback` |
| priority.rs: Priority on workflows, children and activities | works | "children and activities have their workflow's priority on our server"; "children and activities have their workflow's priority on a real server"; "a task with a lower priority key goes first, and the older one of two with the same" | `priority_values_sent_to_server` |
| queries.rs: A query does not advance the workflow, and sees its latest state | works | "a query is answered from where the workflow has got to"; "a query that can't be answered says why, and leaves the workflow alone" | `query_only_activation_should_not_advance_workflow`, `nonexistent_query_should_not_advance_workflow`, `non_legacy_query_should_see_state_after_workflow_advances` |
| queries.rs: Workflow info inside a query | works | "a query can ask what the workflow is" | `query_returns_workflow_context_view_info` |
| queries.rs: The workflow metadata query | works | "the metadata query shows what the workflow and its handlers have set"; "a real server passes on the metadata query" | `workflow_metadata_query_returns_current_details`, `workflow_metadata_query_empty_details` |
| rejected_update_persistence.rs: A rejected update leaves no trace | works | "an update that is rejected while a local activity runs leaves nothing behind" | `rejected_update_on_forced_task_replays_real_history` |
| replay.rs: The replaying flag | works | "what changes while a run goes on is the same on a replay, apart from the flags" | `replay_flag_is_correct`, `replay_flag_is_correct_partial_history` |
| replay.rs: Replay a history, and report changed code | works | "our SDK replays the Rust SDK's histories"; "replaying with changed code reports nondeterminism" | `timer_workflow_replay`, `workflow_nondeterministic_replay`, `replay_using_wf_function` |
| replay.rs: Histories that end part way, terminated, timed out or with an empty task | works | "replay_endings: histories that end terminated, timed out or with an empty task" | `replay_ok_ending_with_terminated`, `replay_ok_ending_with_timed_out`, `replay_ends_with_empty_wft` |
| replay.rs: A history that ends between a completed task and the events of its commands | not planned | A server writes both at once, so none has such a history. Here it is reported as nondeterminism, which a changed workflow that still runs looks the same as | `replay_ending_wft_complete_with_commands_but_no_scheduled_started` |
| replay.rs: Replay many histories | works | "multiple_histories_replay: one set of workflows replays several histories, repeats too" | `multiple_histories_replay`, `multiple_histories_can_handle_dupe_run_ids` |
| replay.rs: A replay worker's shutdown hook | blocked | worker execution and options | `replay_shutdown_worker` |
| replay.rs: An older patch marker format | works | "a marker as Core once wrote it" | `replay_old_patch_format` |
| resets.rs: Reset a workflow | works | "reset_workflow: a reset workflow runs again from its first task" | `reset_workflow` |
| resets.rs: Random seeds after a reset | works | "after a reset, a workflow draws other numbers" | `reset_randomseed` |
| signals.rs: Signal another workflow from a workflow | works | "children start, end and are canceled on our server", "a workflow signals its child and another workflow, and cancels both", "a signal or a cancel that can't be passed on fails" | `sends_signal_to_missing_wf`, `sends_signal_to_other_wf`, `sends_signal`, `external_workflow_signal` |
| signals.rs: Signal-with-start from a workflow test | works | "sends_signal_with_create_wf: a signal starts a workflow, or reaches the one that runs"; "headers reach the code they are for on our server" | `sends_signal_with_create_wf` |
| signals.rs: Signal a child | works | "children start, end and are canceled on our server" | `sends_signal_to_child` |
| signals.rs: Cancel a signal before it is sent | works | "a signal canceled in the task that sends it is never sent" | `cancels_before_sending` |
| signals.rs: A signal that fails to serialize | works | "a workflow can go on after a value that can't be converted" | `signal_serialization_failure` |
| stickyness.rs: A workflow that never sticks, and one replayed after a cache miss | works | "every demo scenario completes with its expected result" (every task replays the whole history here, so each is a cache miss) | `timer_workflow_not_sticky`, `cache_miss_ok` |
| stickyness.rs: A task that fails or times out, after which the run leaves its sticky queue | works | "sticky queues work as on a real server", "a real server has sticky queues that work in the same way": the stories "failed" and "not answered" | `timer_workflow_timeout_on_sticky` |
| timers.rs: Timers, one or several at once | works | demo `timer`; "wait_any picks the first ready handle in argument order" | `timer_workflow_workflow_driver`, `timer_workflow_manual`, `parallel_timers`, `test_fire_happy_path_inc` |
| timers.rs: A history whose timer does not match the code | works | "a timer that isn't the code's, or fires without having started, is told" | `mismatched_timer_ids_errors` |
| timers.rs: Cancel a timer | works | "canceling a scope stops what is in it, and what is in scopes inside it", "canceling what has ended does nothing", "what is canceled in the workflow task that started it is never sent" | `timer_cancel_workflow`, `timer_immediate_cancel_workflow`, `cancel_unpolled_timer_after_both_timers_fire_same_activation`, `incremental_cancellation`, `cancel_before_sent_to_server` |
| timers.rs: Several branches each waiting on a condition | works | "wait_condition_waker_in_futures_unordered: a branch waits for what another changes"; "in every order of calls and tasks" | `wait_condition_waker_in_futures_unordered` |
| upsert_search_attrs.rs: Upsert search attributes | works | "a workflow reads and changes them, and sends only what differs"; "search attributes on a real server, from their definition to a list" | `sends_upsert`, `upsert_search_attrs_from_workflow` |
