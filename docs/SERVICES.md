# Services

Temporal's server is several services: frontend, history, matching, an internal worker, and the databases behind them. Ours runs in one process, but its parts are divided where Temporal's are. So it can be run whole or as separate services, and each part can be tested alone.

This document defines the parts: what each owns, what it stores, how it calls the others, and what can fail in between. [Differences in the code](#differences-in-the-code) lists where the code doesn't follow it. [DESIGN.md](DESIGN.md) describes how the server works inside those parts.

Everything said here about Temporal is from the source of [v1.33.0](https://github.com/temporalio/temporal/tree/v1.33.0).

## Rules

1. **Each piece of state has one owner.** Other services ask the owner. They never read or write its state.
2. **A step is atomic only if it is in Temporal.** One write covers runs of one workflow ID: a single run, or also the one that follows it. Two services never change together.
3. **What Temporal keeps in memory, we keep in memory.** A restart loses it.
4. **Every call between services can fail,** before it takes effect or after. The caller handles that as Temporal's does.
5. **A difference is a decision, not a shortcut.** If a client, a worker or an operator could notice it, it is listed in [SUPPORT.md](SUPPORT.md) with a reason.

## Who owns what

| Service | Stores | Keeps only in memory | Calls |
|---|---|---|---|
| Frontend | nothing | nothing | history, matching, visibility |
| History | runs: their state, events, and the tasks still to do for them | queries waiting for a workflow task, updates not accepted yet, speculative workflow tasks, clients waiting for new events | matching, visibility, and history for other workflows |
| Matching | tasks no worker has taken yet | how far each partition has been read, partitions, forwarding, polls, query tasks | history |
| Visibility | one record per run, for listing and searching | nothing | nothing |
| Worker | nothing | nothing | frontend, as any worker does, and history for close policies |

**Frontend** checks requests, fills in defaults and passes them on. A poll goes to matching, and everything about a run goes to history.

**History** decides what happens to a run. It alone writes events.

**Matching** decides which worker gets a task. It knows a task's run and event ID, but not what the task is for.

**Visibility** answers list, count and search. Its records are copies, and can be behind.

**Worker** runs Temporal's own workflows, such as the one behind a schedule, which we [keep in history](#other-paths). Most use only the public API. The one that applies close policies [calls history directly](https://github.com/temporalio/temporal/blob/v1.33.0/service/worker/parentclosepolicy/workflow.go#L87), because the public API can't say that a request is only for a child of a certain parent. History starts that workflow when a parent closes with 10 or more children to act on, and otherwise acts on them itself.

## Persistence

Persistence is a separate interface for each owner, as in [Temporal's](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/data_interfaces.go#L1147). Only the owner's package may use it.

### Executions, for history

| Operation | What it does | In Temporal |
|---|---|---|
| `create` | Writes a new run and its tasks, and makes it its workflow ID's current run | `CreateWorkflowExecution` |
| `update` | Writes a run's changes and new tasks. Can also create the run that follows it, as a retry, continue-as-new or reset does | `UpdateWorkflowExecution` |
| `load`, `current_run` | Reads a run's state, or the current run of a workflow ID | `GetWorkflowExecution`, `GetCurrentExecution` |
| `append_events`, `read_events` | Writes and reads events | `AppendHistoryNodes`, `ReadHistoryBranch` |
| `fork_events` | Starts a new history from part of an old one, for a reset | `ForkHistoryBranch` |
| `delete_current` | Leaves a workflow ID without a current run, if that is the given one | `DeleteCurrentWorkflowExecution` |
| `delete` | Deletes a run, with the events that no other run has | `DeleteWorkflowExecution`, `DeleteHistoryBranch` |
| `add_tasks` | Writes tasks alone, without a change to a run | `AddHistoryTasks` |
| `tasks`, `complete_tasks` | Reads the tasks due in one queue of a shard, and deletes a range of finished ones | `GetHistoryTasks`, `RangeCompleteHistoryTasks` |
| `shard`, `update_shard` | Reads what is stored of a [shard](#shards), and replaces it | `GetOrCreateShard`, `UpdateShard` |
| `namespaces`, `namespace_record` | Reads what is stored of every namespace, or of one | `ListNamespaces`, `GetNamespace` |
| `create_namespace`, `update_namespace`, `delete_namespace` | Makes, changes or removes one. The last also deletes all that is left of it here | `CreateNamespace`, `UpdateNamespace`, `DeleteNamespace` |

All but those that find, make or change namespaces take a namespace's ID first, and so do the operations of the other two stores.

A run's state and its tasks are written together. That is what makes the rest safe: once a workflow task is scheduled, the task that brings it to matching exists too, whatever crashes next.

Events are not part of that write. Temporal [appends them first](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution.go#L334), then writes the state that refers to them. A crash in between leaves events nobody refers to, and readers never see them.

A write names the version of the run it expects, and fails if the stored one differs.

The tasks are in queues by kind:

- **Transfer:** to be done at once. Give a workflow or activity task to matching, start a child, signal or cancel another workflow, tell the parent that this run closed, and delete a run.
- **Timer:** to be done at a set time. Fire a timer, time out a workflow task, an activity or a run, and start an activity's next attempt.
- **Visibility:** copy the run's start, changes or close to visibility, or delete its record there.

A task holds only what it is about: the run, the event and the attempt. Whoever does it loads the run and checks that it still matters. If not, or if the run was deleted, it drops the task. So doing a task twice has to be safe, and it does happen: finished tasks aren't deleted one by one, but [in ranges](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/queues/queue_base.go#L376), about every 30 seconds. After a crash, the tasks finished since then are done again. The shard's record also says how far each queue has got.

A task that no longer matters usually stays until its turn comes. Temporal deletes the timeouts of a finished workflow task early [when it can](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/workflow_task_state_machine.go#L1027), but nothing depends on it.

### Shards

A namespace's runs are divided into shards, so that several hosts can share them. Each namespace has shards of its own, unlike in Temporal ([why](DESIGN.md#namespaces)). The hash of the namespace's ID and the workflow's says which shard it is in, and all its runs and their tasks are there too. Each shard has its own queues, and one owner.

Whoever takes a shard raises its **range ID**. A write names the shard and the range ID it was made under, and the store refuses it if the shard has another one by now. So an owner that has lost its shard without knowing can't change anything. It learns it from the refusal, and forgets all it had in memory of the shard.

The range ID is also the upper part of the IDs that tasks get. A new owner's tasks therefore come after all of the old one's, and a queue that goes on from a stored place misses none.

If a write fails in a way that leaves open whether it was made, the owner takes a new range ID before it writes again. Until then the old write could still arrive. After that it is refused.

How far the queues are is saved with the shard [every 5 minutes, or after 1000 tasks](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L1336), as each save is a write. A new owner starts there. It finds nothing in the part that was deleted since. A save is refused if another host has taken the shard, so a host saves every 5 minutes even if nothing is new: a shard may have gone away and come back before it heard of either.

Membership says which host has which shard. A host that a request reaches by mistake [names the owner](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/controller_impl.go), and the caller goes there. If that is no help, the caller asks membership and tries once more. Then the client is told `Unavailable`, "shard unavailable, please backoff and retry".

When membership changes, the hosts don't hear of it at the same moment. For a while two hosts can take a shard for theirs, and then only the last one to have raised the range ID can write. Or two hosts name each other, and nobody serves the shard. What was only in memory is lost with the shard:

- A query that waits for a workflow task fails with `Unavailable`, "buffered query cleared, please retry".
- An update that no worker has accepted is sent again.
- A speculative workflow task is gone. An update sent again makes the next one.

A write that is on its way when its host loses the shard may still be made, though the caller is told that it failed. The request ID keeps a second try from doing it twice.

How many shards there are is decided once, when the database is new. Temporal keeps the number with its cluster metadata, and so do we.

### Tasks, for matching

| Operation | What it does | In Temporal |
|---|---|---|
| `create_tasks` | Adds tasks to a queue partition | `CreateTasks` |
| `tasks` | Reads tasks after a given one | `GetTasks` |
| `complete_tasks` | Deletes the tasks up to a given one | `CompleteTasksLessThan` |

Finished tasks are deleted in ranges here too, about every 15 seconds. Temporal also notes how far each partition has been read. We don't, for the same reason as in history.

### Endpoints, for matching

| Operation | What it does | In Temporal |
|---|---|---|
| `table` | Reads every Nexus endpoint, and the version of the table | `ListNexusEndpoints` |
| `put` | Adds or replaces one | `CreateOrUpdateNexusEndpoint` |
| `delete` | Deletes one | `DeleteNexusEndpoint` |

Endpoints belong to the whole server, not to a namespace. A write names the version of the table that it knows, and raises it. So no write is made by somebody who hasn't seen all the others.

### Records, for visibility

| Operation | What it does | Temporal's |
|---|---|---|
| `insert` | Adds a run's first record | `RecordWorkflowExecutionStarted` |
| `replace` | Adds a run's record, or replaces an earlier one | `UpsertWorkflowExecution`, `RecordWorkflowExecutionClosed` |
| `delete` | Deletes a run's record | `DeleteWorkflowExecution` |
| `list` | Reads a page of records: open runs first, then those that closed last | `ListWorkflowExecutions`, `CountWorkflowExecutions` |

A record has the ID of the task that made it, and gives way only to one with a higher ID. So a task that is done again, or late, changes nothing.

Temporal has the database apply the query of a list. Our store returns all records in order, and the caller picks. One search language then serves both stores, but a search reads every run.

## How a workflow task reaches a worker

1. **History schedules it.** One write has the scheduled event, the run's state and a transfer task.
2. **History's transfer queue gives it to matching** ([source](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_active_task_executor.go#L289)). The transfer task is finished once matching has accepted it.
3. **Matching keeps it** until a poll takes it. If a poll is waiting already, the task goes straight to it and isn't stored.
4. **A poll takes it, and matching asks history to record the start** ([source](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/matching_engine.go#L1037)). History checks that the task still exists and no other poll started it, writes the started event and returns the history.
5. **Matching gives the worker the task,** and forgets it.

| What goes wrong | What happens |
|---|---|
| Crash between 1 and 2 | The transfer task is still there, and is done after the restart |
| Matching took the task, but history didn't hear so, or crashed before it saved how far its queue was done | The task is given again, so matching has it twice. History starts the first and refuses the second, which matching drops |
| Matching restarts after 3 | A stored task is still there. Its place among tasks at the root, and polls, are lost |
| History can't be reached in 4 | Matching offers the task again |
| History recorded the start, but matching didn't hear so | Matching asks again with the same request ID, and history answers the same. If that is lost too, matching offers the task to another poll, with a new ID, and history refuses it: it has started. The worker never sees it, and it times out after the workflow task timeout |
| The run closed, or the task timed out, before 4 | History says that it doesn't exist, and matching drops it |

An activity takes the same path. Its retries wait in history's timer queue, which gives the next attempt to matching when it is due.

A **speculative** workflow task, for an update, skips the first two steps. History keeps it in memory and [gives it to matching itself](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/updateworkflow/api.go#L505). If that fails, or no worker takes it, an in-memory timer replaces it with an ordinary one after 5 seconds.

## Other paths

**Queries.** History decides. If a workflow task is on its way, the query waits in memory and goes out with it. Otherwise history [asks matching](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/queryworkflow/api.go#L180) to give it to the next poll. Nothing is stored either way.

**Children.** Parent and child are never written together. The parent's transfer task starts the child, then records in the parent that it started, then lets the child's first workflow task begin ([source](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_active_task_executor.go#L819)). A crash after any of these repeats the task, and the child's request ID keeps it from starting twice. If the parent has closed in the meantime, the task [stops there](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_active_task_executor.go#L869), unless the start was already recorded and the child is to be abandoned. So a child started in the same workflow task that closes its parent never starts. When the child closes, its own transfer task tells the parent. When the parent closes, its transfer task applies the close policies, to whichever run of the child is the current one, if that has the same first run and the same parent. Signals and cancels to other workflows (`pkg/temporal/server/external.blood`) work the same way: the task passes the request on, and then writes to the run that asked how it went. If that has closed, also in the same workflow task, nothing is passed on.

What a parent and its child do to each other goes through `Queries.between_runs` (`pkg/temporal/server/children.blood`), which `Dispatch` can make fail, before the call or after it. The call goes to the host that has the other run's shard, as a client's would. This is what is left then:

| What fails | What happens |
|---|---|
| The child wasn't created | The task is done again |
| The child was created, but the parent didn't hear so | The same, and the request ID finds that child. It has no workflow task until its parent knows of it, unless a signal, an update or a request to cancel comes first |
| The same, and the parent has closed since | The child never gets its first workflow task. Temporal [leaves it](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_active_task_executor.go#L876) like that too |
| The parent knows, but the child has no workflow task yet | The task is done again, and gives it one |
| The parent didn't hear how the child ended | The child's task is done again, and a parent that knows already ignores it. If the parent doesn't know yet that the child started, it is told both at once |
| The child ended while the parent was closed, and a reset opened that again | The new run asks for its first workflow task again, finds the child closed, and has the end [reported once more](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_active_task_executor.go#L1559) |
| The same, but no run of the parent had heard that the child started | The new run finds the child and records that it started, and is never told of its end. Temporal [drops the task](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_active_task_executor.go#L1093) there |
| A signal or a request to cancel didn't arrive, or the run that sent it didn't hear so | The task is done again. The other run knows the signal by its request ID, and a second request to cancel changes nothing |
| The other run is about to close and takes no signal | History tries again a second later, or at the next poll |
| A close policy didn't reach a child | The parent's task is done again for all its children. One that is closed, or was asked to cancel before, stays as it is |

A request ID is only known by the current run of a workflow ID. If the child has already continued as new, or another workflow has taken its ID, a repeated start is one of a new workflow, on Temporal's server too. In the same way, a repeated signal can come to the next run as well.

**The server's own workflows.** Temporal runs a schedule as a workflow on its own workers. Ours is a state machine in history (`pkg/temporal/server/machines.blood`). It is a run like any other, with a shard, a record in visibility and an event for its start and its end, but it has a machine in place of workflow tasks. One write has the machine's new state, the actions it decided on, each with a transfer task, and a timer task for when it goes on. Its actions reach other runs through `Queries.between_runs`, and a run that it started names it as its owner.

| What fails | What happens |
|---|---|
| An action didn't arrive, or its answer was lost | The task is done again, until the action's time is up. A start first looks for a run with this owner and this action, and so finds the one from before |
| An action's time is up | The machine is told that it failed, unless the workflow has started all the same |
| The machine was told how an action went, and the task is done again | The action is off its list, so nothing happens |
| The machine didn't hear how a workflow ended | The workflow's task is done again. If the machine doesn't know yet that it started, it is told both at once |
| The machine is gone | Nobody has to know |

What a list shows of a machine is in its run's memo and search attributes, as on Temporal's server. Each step says what they are, and visibility only gets a task if that is a change.

A worker deployment is one of these. It tells the owner of a task queue which versions poll the queue and which version gets new workflows. What it says is always the newest it knows, with a revision, and a queue takes in only what is newer than what it has. So it does no harm to say it twice, and a deployment goes on until every partition of each queue has heard.

**Listing.** A run is in history before it is in visibility. A client that starts a workflow and lists at once may not find it. The server in one process first does the visibility tasks that wait, so there it does, unless the store failed. Late, repeated and overtaken tasks end in the same record, as a task reads the run when it is done, and the store keeps the record of the latest task.

**Retries and continue-as-new.** Closing a run and creating the next is one `update`, so a workflow ID is never without a current run.

## Packages

Each service is a package, and Blood refuses code that uses a package its `package.blood` doesn't list.

| Package | Holds | May use |
|---|---|---|
| `temporal.server.api` | The interfaces between services, and Temporal's records | nothing below |
| `temporal.server.persistence.executions`, `.tasks`, `.endpoints`, `.visibility` | One store each, in memory | `api` |
| `temporal.server.sqlite` | The same stores in an SQLite file, and the connection to it, which they share | `api`, `persistence` |
| `temporal.server.history` | Runs, history's queues, queries, updates | `api`, `persistence.executions` |
| `temporal.server.matching` | Partitions, forwarding, polls, `Dispatch` | `api`, `persistence.tasks` |
| `temporal.server.visibility` | Records, the search language | `api`, `persistence.visibility` |
| `temporal.server.frontend` | Request checks and defaults, gRPC | `api` |
| `temporal.server` | All of it in one process | all |

A dependency covers a whole package. With one persistence package per owner, history can't open matching's tables.

`api` and the packages under `persistence` exist. The services are still one package, `temporal.server`, which lists all stores. So this is what Blood refuses today:

- One store using the other, or the server.
- The server using `temporal.server.sqlite`, and so its connection or any table except through a store.
- A function using a store that its `needs` doesn't name. None in `matching.blood` names history's.

It doesn't refuse a function of history's that names matching's store. Many have to, because they call matching's functions, and those use it.

### Two halves of matching

History calls matching, and matching calls history. Blood refuses two layers that need each other, so matching has one interface for each caller:

```blood
/// What history asks of matching.
pub service MatchingTasks {
    fn add_workflow_task(req: AddWorkflowTaskRequest) fails { temporal.Error };
    fn add_activity_task(req: AddActivityTaskRequest) fails { temporal.Error };
    fn query_workflow(req: QueryWorkflowRequest) -> temporal.QueryProgress fails { temporal.Error };
}

/// What the frontend asks of matching.
pub service MatchingPolls {
    fn poll_workflow_task_queue(req: PollWorkflowTaskQueueRequest) -> Option<PollWorkflowTaskQueueResponse> fails { temporal.Error };
    fn poll_activity_task_queue(req: PollActivityTaskQueueRequest) -> Option<PollActivityTaskQueueResponse> fails { temporal.Error };
    fn respond_query_task_completed(req: RespondQueryTaskCompletedRequest) fails { temporal.Error };
}
```

`MatchingTasks` only puts tasks in queues, so it doesn't need history. `MatchingPolls` does, to record starts. Both use the same queues, so they are one service to run and to restart.

This is possible because our polls never wait inside the server. In Temporal, adding a task can hand it to a waiting poll and call history from there. A poll that comes back a moment later sees the same thing, except that such a task is never stored.

### History

```blood
/// What the frontend and other workflows ask of history: start, signal,
/// cancel, terminate, reset, query, update, read events, and the answers
/// to tasks. What matching asks: to record a start, and to look at a run.
pub service History {
    fn start_workflow_execution(req: StartWorkflowExecutionRequest) -> StartWorkflowExecutionResponse fails { temporal.Error };
    fn record_workflow_task_started(req: RecordWorkflowTaskStartedRequest) -> RecordWorkflowTaskStartedResponse fails { temporal.Error };
    fn record_activity_task_started(req: RecordActivityTaskStartedRequest) -> RecordActivityTaskStartedResponse fails { temporal.Error };
    fn get_mutable_state(req: GetMutableStateRequest) -> GetMutableStateResponse fails { temporal.Error };
    fn record_child_execution_completed(req: RecordChildExecutionCompletedRequest) fails { temporal.Error };
    // ...
}

/// Does one task that is due at `now`, if there is one.
pub fn run_queue(queue: Queue, now: std.time.Timestamp) -> bool needs { Executions, History, MatchingTasks, Visibility } fails { temporal.Error }
```

The queues are functions outside the service, and reach other workflows through `History` like anyone else. Names and requests are those of Temporal's [history](https://github.com/temporalio/temporal/blob/v1.33.0/proto/internal/temporal/server/api/historyservice/v1/service.proto) and [matching](https://github.com/temporalio/temporal/blob/v1.33.0/proto/internal/temporal/server/api/matchingservice/v1/service.proto) services, with the fields we use.

## Running it

**In one process.** The services are layers, and a call between them is a function call. After each request the server runs the queues until nothing is due, so a task is ready for the next poll at once. Whoever drives the server still decides when time passes.

**As separate services.** Each interface gets a second layer that calls it over gRPC. The services don't change. With more than one history service, each has some of the [shards](#shards). In our process there is one host, which takes them all, unless `temporal.server.set_hosts` says otherwise. The simulation uses that to move shards around.

## Testing

**One service alone.** Matching runs against a fake `History` that answers or refuses starts. History runs against a `MatchingTasks` that records what it is given. The stores run the same tests as each other.

**Faults between services.** A fault is a layer around an interface, as it is around `Frontend`. It must be provided after the layer it wraps, and then history's own calls go through it too. The simulator chooses when each queue runs and which calls fail, so it can delay, repeat or reorder a task between two services.

**A service that restarts** loses its memory and nothing else. Restarting matching alone and history alone are different faults.

**Comparison with Temporal** stays as it is. The recorded histories don't depend on how the server is divided, so they show whether a change to these parts changed what it does.

Many failures between services look to a worker like a lost reply to its poll, which the simulator already has. What this adds is what a worker can't cause: a task that is given out twice or late, a list that is behind, a restart that loses a query but no poll, and a child that has started before its parent knows. `tests/family_sim.blood` is about the last ([TESTING.md](TESTING.md#parents-and-children)).

## Differences in the code

| Here | In the code | What it hides |
|---|---|---|
| Events are appended before the state | Both in one write | Events nobody refers to, which no reader sees |
| Only its owner can use a store | History and matching are one package, which can use both ([Packages](#packages)) | |
| Frontend checks requests | History's functions do | |
| Each service is a package, and its interface a service in Blood | One `Queries` value has history's and matching's memory, and whoever serves requests holds it. They call each other's functions, which `Dispatch` can make fail | |
| Queries belong to history and matching | One list has both kinds, and restarting one service drops what it would lose | A query that matching has and history doesn't hear of |
| Visibility and worker services | None | |
