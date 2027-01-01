# A model of Temporal's server

What Temporal's server promises, how it keeps its promises, and which of its parts follow from the promises and which from the databases below it. It is the base for [the design of a server on object storage](../OBJECT_STORAGE.md) and can be read without it.

Everything said about the server is from the source of v1.33.0, which the links point to. Sentences that are our conclusion and not in the code say so, or are marked *(ours)*. *Measured* means that we ran v1.33.0 with a log line in each call to its store, on SQLite with one shard and payloads of 100 bytes. *Reported* means that we only saw it in the summary of a search, mostly because the forum and temporal.io can't be read from here. Replication between clusters is left out, except where it explains something.

Contents: [the model in a page](#the-model-in-a-page), [what it promises](#what-it-promises), [the life of a workflow](#the-life-of-a-workflow), [why each part exists](#why-each-part-exists), [invariants](#invariants), [load](#load), [what operators suffer from](#what-operators-suffer-from), [what follows](#what-follows).

## The model in a page

1. **A workflow is a state machine with one input at a time.** A start, a signal, a worker's answer and a timer that is due are all inputs. The server takes the workflow's lock, applies one, and commits. The unit is an *execution*: a namespace, a kind and an ID ([schema.sql](https://github.com/temporalio/temporal/blob/v1.33.0/schema/postgresql/v12/temporal/schema.sql#L64)). Its runs follow each other, and a commit can hold up to three of them, as a reset needs. A workflow is one kind. Activities without a workflow, and soon schedules, are others, so one ID can be open once for each kind.
2. **A commit has three parts: what happened, what is now, and what has to happen next.** That is history, mutable state and tasks. History is for the worker, which replays it. State is for the server, which would be slow if it replayed too ([history-service.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/history-service.md?plain=1#L100)). Tasks are the server's own obligations.
3. **Everything that happens later is a task that was committed with its cause.** Giving work to matching, firing a timer, starting a child, telling the parent, updating search, deleting after the retention. The server calls this a transactional outbox ([history-service.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/history-service.md?plain=1#L322)). A task is a pointer: run, event, attempt, and a stamp, which rises when somebody pauses, resets or changes what it points to ([api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordactivitytaskstarted/api.go#L178)). Whoever does it looks at the state again. So a task may be done twice, or late, and never may be lost.
4. **A workflow touches another only by message.** Child, external signal and cancel are each a task here, a commit there, and a commit back here. A request ID makes the repeat harmless. No transaction ever covers two workflow IDs.
5. **Workers are outside.** They keep a copy of history and go on from it. So what a worker has seen can't change later: stored events are final, and what comes during a workflow task gets its place after it.
6. **Exactly once is a result, not a mechanism.** Attempts are started at most once, steps run at least once, and the commit takes one answer for each. So the *effect* on the workflow is once. An activity's effect on the world isn't.
7. **Lists and task queues are views.** The runs sorted by close time, the tasks sorted by queue, the timers sorted by due time: each can be rebuilt from the states *(ours; the server rebuilds the tasks of a run that way in [task_refresher.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/task_refresher.go))*. Only the order of a backlog can't be, and what people have set for a task queue. What makes views hard is that they must not miss a commit.

If one sentence has to do: **Temporal is one atomic commit for each step of each workflow, and a set of views that never miss one.** Most of the server's code isn't about either, but about getting both from databases that can't write all that at once *(ours)*.

## What it promises

### What an answer means

An OK always follows the commit. Calls go through one function: take the lock, check, change memory, commit, answer ([update_workflow_util.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/update_workflow_util.go)).

| Call | OK means | It doesn't mean | How a repeat is found |
|---|---|---|---|
| Start | Started is durable, and what comes next: a workflow task, or a timer if it was delayed | that a worker or a list knows of it | the request ID, in the run that is *current* for the ID ([api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/startworkflow/api.go#L471)) |
| Signal | It is in history, or among the buffered events, and will be shown before the workflow can complete itself | that it is handled: a termination or a timeout can come first | the request ID, in that run |
| Signal-with-start | Both in one commit. Nobody sees the run without the signal | | as a signal, in the current run only |
| Update, accepted | The request is in history | | the update ID, in that run |
| Update, completed | The outcome is in history | | the same |
| Update, admitted or rejected | Nothing is stored ([workflow-update.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/workflow-update.md?plain=1#L70)), except after a reset, which writes the updates that it carries over as admitted | | sent again |
| Query | A worker answered from all events committed before | that this host still owned the shard | not needed |
| Describe, history | The same | the same | not needed |
| Cancel | The request is an event, or the run had closed | that the workflow obeys | a second request changes nothing |
| Terminate | Closed | | the repeat says `NotFound` |
| Reset | The new run is current, the old one closed, in one commit. In two if no run was current | | the request ID, while that run is current |
| Delete | It will be deleted | that it is | |
| A workflow task in a poll | History has saved the start for this poll ([matching_engine.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/matching_engine.go#L1037)). Speculative tasks are the exception | | the request ID of the match |
| Workflow task completed | All commands are applied | | `NotFound`, by attempt and start time in the token |
| An activity in a poll | The start of this attempt is saved ([api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordactivitytaskstarted/api.go#L150)) | | the request ID of the match |
| Activity completed | The result is in history | | `NotFound` |
| Heartbeat | The details are durable | that the worker's last ones are: the SDK sends at most every 80% of the timeout ([docs](https://github.com/temporalio/documentation/blob/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/encyclopedia/detecting-activity-failures.mdx)) | |
| List, count | What visibility knows | how late that is: "can be several seconds or longer" ([docs](https://github.com/temporalio/documentation/blob/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/encyclopedia/visibility/visibility.mdx)) | |

**Not every client knows.** A commit goes on when its client gives up ([context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L2529)), and frontend and history try again by themselves. So each call can have happened though it failed, and that is why request IDs are in the run's own record.

**A request ID lives as long as its run is current.** After a continue-as-new, a retry or a cron run, a start that is repeated is judged by the ID policies, and can start a second workflow. A setting that would fix this is off ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L3435)). In the same way, `REJECT_DUPLICATE` knows only the last run, and only until that is deleted. Kinds other than workflows forget request IDs after 7 days or 25 later ones ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L2842)).

### How often

| | |
|---|---|
| **At most once** | An open run for an ID of a kind. The start of an attempt, of an activity as of a workflow task. An activity with one attempt: if the poll's answer is lost, it counts and never runs. An accepted update with one ID, in one run |
| **At least once** | The code of a workflow task. An activity with retries; two attempts can overlap after a timeout. Every internal task |
| **Effectively once** | The commands of a workflow task. A start, signal, child, external signal: as long as the run with their request ID is the one that is asked. The end of an activity, as the workflow sees it |
| **Usually** | Workflow tasks in the order of their schedule. A query's answer not older than the last commit: a host that has lost its shard and doesn't know can be behind, as neither query nor describe checks it ([consistency_checker.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/consistency_checker.go#L200)). Lists that are up to date. Every action of a schedule, within its catchup window |
| **Never** | A timer that fires early, by the clock of the host that has the shard, or by the run's own where time is skipped for tests. It can be late without a limit |

### What may be lost

Updates before they are accepted, speculative workflow tasks, queries that wait, polls that wait, how far the queues were since the last save, and what is known of the workers: their polls and heartbeats. The client or the worker is told `Unavailable` or times out, and asks again. Temporal chose this for updates so that a rejected one leaves no write ([workflow-update.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/workflow-update.md?plain=1#L31)).

Not lost: anything acknowledged. That includes two things that history doesn't show. Buffered events are stored beside it until the workflow task ends, and so are heartbeat details.

## The life of a workflow

*Commit* stands for what every step does, in this order ([context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L603), [transaction_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/transaction_impl.go#L203)):

1. Find the run. Without a run ID, the current-run row is read from the database each time.
2. Take the run's lock in the cache. Load its state if it isn't there.
3. Change the state in memory. Close the transaction: events get IDs, tasks are made, and of all user timers only the earliest gets a task.
4. Give the tasks their IDs, under the shard's lock.
5. **Write the events**, each batch by itself.
6. **Write state, current-run pointer and tasks**, in one transaction, if the shard's range ID and the run's version are still the same.
7. Wake the queues and the long polls. Release the lock. Answer.

If 6 fails with an unclear result, the shard takes a new range ID before it does anything else. Then the old write is either there or can't come any more ([context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L1649)). If anything fails, the run's memory is thrown away, with its queries and its updates that aren't accepted.

| Step | In memory | In the commit | Tasks made | Who wakes up |
|---|---|---|---|---|
| **Start** | Lock on the workflow ID. The new state isn't kept | Events 1 and 2, state, pointer | transfer: workflow task. visibility: started. timer: run timeout, if set | transfer queue, visibility queue |
| **Workflow task to matching** | Lock to check, then released | nothing | | matching gives it to a poll that waits (*sync match*), or stores it |
| **Started** | | Started event, attempt, request ID | timer: start-to-close | the worker gets the history, or only what is new if it is sticky |
| **Completed** | Commands are applied one after the other. One that is invalid discards all | Completed event, all events of commands, state. Then the buffered events, with ends of activities and children last ([event_store.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/historybuilder/event_store.go#L473)). If the worker can take it, the next workflow task too, already started | one for each command that needs it | updates and queries that waited are answered |
| **Failed or timed out** | | Once an event. From the second attempt on only a count, and the tasks' events are made up for the worker and not stored | transfer: the next attempt | matching |
| **Activity scheduled** | | with the above | transfer: activity task, or none if the worker takes it at once. timer: the earliest of its timeouts | matching |
| **Activity started** | The input is read from the event that scheduled it ([mutable_state_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/mutable_state_impl.go#L1631)) | State only. The event is written at the end, so that retries don't fill history | timer: the earliest of its timeouts | the worker |
| **Heartbeat** | | State only | | |
| **Activity failed, to retry** | | State only | timer: next attempt | |
| **Activity completed** | | Started and completed events, a workflow task | transfer: workflow task | matching |
| **Timer fires** | All that are due fire at once | Fired events, a workflow task | transfer; timer: the next | matching |
| **Signal**, no workflow task open | | Event, its request ID, a workflow task | transfer | matching |
| **Signal**, one scheduled | | Event, its request ID | none | nobody: that task will show it |
| **Signal**, one running | | The event without a number, beside history | none | nobody: it goes with the next one |
| **Query** | Waits for the next workflow task if one is on its way, or else goes to matching by itself | nothing | none | the worker |
| **Update** on an idle run | Registry, and a speculative workflow task, given to matching directly | nothing until it is completed. Then all events in **one** commit, or none if it was rejected and nothing else came between | in memory: a timeout of 5 s | the caller |
| **Child** | | parent: initiated. child: created, without a workflow task. parent: started. child: first workflow task | transfer, in both | |
| **Child closes** | | child: closed. parent: the end, a workflow task | transfer | the parent's worker |
| **External signal** | | here: initiated. there: signaled. here: done. there: its ID forgotten | transfer | |
| **Continue as new, retry, cron** | | The old run's close, the new run's start and the pointer, together | those of both | |
| **Reset** | Locks of both runs. History is read and replayed up to the point | First the branch. Then: old run closed, new run, pointer, and in the run that it starts from a link to the new one | those of the new run | matching |
| **Close** | | Event, state | transfer: tell the parent, apply policies to children. visibility: closed. timer: delete after retention and up to 30 minutes more | clients that wait for the result |
| **After the close** | | Callbacks are tried until they arrive, and each attempt is saved in the closed run ([mutable_state_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/mutable_state_impl.go#L7466)). A child of a run that was reset follows its link to the new one ([api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordchildworkflowcompleted/api.go#L20)) | outbound | |
| **Too large** | | Nothing of the step. A second commit ends the run ([context.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/context.go#L749)) | as a close | |
| **Retention** | | Four writes in a fixed order: search, pointer, state, history ([context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L1029)) | | |

**What that comes to.** A workflow with one activity is 7 commits one after the other, 6 writes of history before them, and 12 tasks, of which 4 are timers that never do anything. In bytes it is 9.5 KB, and 5.9 of them are the run's own record of 430 to 810 bytes, written again at each step *(measured)*. An accepted update of an idle run is one commit, a signal three.

**The lock is held over the commit.** So a run does one step for each commit's latency. With the default of one write at a time for each shard ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L2162)), a shard does too.

## Why each part exists

The last column is the one that matters for a new store: a part stays if it serves a promise, and can go if it only works around a limit. *Ours* throughout, from the evidence linked.

| Part | The promise that it serves | The limit that it works around | On a store with one atomic write for all that one owner has |
|---|---|---|---|
| **Mutable state** beside history | Answers without a replay | None | Stays. Needn't be one record: Cassandra's "very limited support" for more is why it is one row ([history-service.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/history-service.md?plain=1#L103)) |
| **History written apart**, before the state | A state never names events that aren't there | Cassandra has them in different partitions ([schema.cql](https://github.com/temporalio/temporal/blob/v1.33.0/schema/cassandra/temporal/schema.cql#L53)), and one transaction can't cover both | **Goes**, with all that it needs: transaction IDs and chains of nodes ([history_manager.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/history_manager.go#L1039)), trimming, orphans, and the scavenger that looks for them every 12 hours |
| **History branches** | A reset without a copy. Conflicts between clusters | None | Stays, as a name for a part of another run's history |
| **Buffered events** | What a worker has seen doesn't change | None | Stays |
| **Transfer queue** | A task reaches matching if and only if the state asks for it | No transaction over history and matching | **Goes only if the design lets it.** A task queue takes tasks of runs from everywhere, so a queue with an owner of its own always needs an outbox. It goes if tasks stay with their runs, and polls go to them. For children, signals and parents it stays |
| **Timer queue** | Timers outlive a restart, in any number | None: it is an index by time | Stays |
| **Visibility queue** | Search catches up with each commit | Another database ([history-service.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/history-service.md?plain=1#L237)) | **Goes** if search is cut like the data, so that a run and its record have one owner. Then each list asks all owners that a namespace has. With it go versions on records, and waiting for the record of the close before that of a delete |
| **Outbound queue** | One dead endpoint hurts only its own callers | None | Stays |
| **Shards** | One owner for each workflow, and many owners | The shard is the first part of the key, and its number is part of the hash. So it can't change ([history-service.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/history-service.md?plain=1#L80)) | The owner stays. The fixed number **goes** if data is cut by range |
| **Range ID** in each write | A host that lost its shard can change nothing | A database takes writes from anyone, so each write has to prove its right | The fence stays, once for each object of a log instead of once for each row |
| **Task IDs from the range ID** | A new owner's tasks come after all of the old one's | No cheap sequence | The place in the log can be the ID. But IDs are also clocks: in tokens, in children's links, in refreshed tasks. So they must still compare after data has moved |
| **Pending task keys, high watermark** ([task_key_manager.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/task_key_manager.go#L88)) | No reader passes a task that is still being written | IDs are given before the write, and writes finish in any order | **Goes** for tasks that are done in the order of their commits: in a log, nothing is read behind a gap. Not for timers, and not for fair queues, which file tasks before the place that was read last on purpose ([fairness.md](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/fairness.md?plain=1#L45)) |
| **Ack levels, slices, predicates** | A restart doesn't do everything again. One slow namespace doesn't stop the rest | Deleting single tasks leaves tombstones in Cassandra ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L1960)), and saving progress is a write | Progress goes with the commit that made it. Fairness stays |
| **One write at a time in a shard** | None | Conditional writes to one partition time out if there are several ([context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L125)) | **Goes** |
| **Sync match** | A task goes out at once | A write, a read and a delete for each task | The *wait* of a poll stays. That it saves a write no longer matters |
| **Partitions of task queues** | More than one owner can do | One lease for each queue, and one append at a time ([db.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/db.go#L92)) | Most queues need one. A queue above one owner's rate still needs more |
| **Forwarding** | A task and a poll in different partitions meet | The partitions | Stays with them |
| **Stored tasks in matching** | Tasks outlive a process, and more can wait than memory holds | History forgets a task once matching has it | The same row as in *transfer queue* |
| **Sticky queues** | A worker keeps its copy and gets only what is new | Long histories are dear to read, send and replay | Stays |
| **Speculative workflow tasks** | A rejected update leaves no trace | "to have zero writes" ([speculative-workflow-task.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/speculative-workflow-task.md?plain=1#L62)) | Stays, for the trace and the latency |
| **Archival** | Closed runs outlive retention | The database is dear | **Goes** |
| **Scavengers, validators** | Names of task queues and versions that nobody uses any more go away | Two stores that can disagree | That part **goes**. Clients make up names of queues, so somebody still has to forget them |
| **Dead letter queue** | One task that always fails doesn't stop the rest: after 70 tries it is put aside ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L3168)) | None | Stays, and should be seen |
| **CHASM** | New kinds of state machines without new tables. Parts that change apart are stored apart ([chasm.md](https://github.com/temporalio/temporal/blob/v1.33.0/docs/architecture/chasm.md?plain=1#L79)) | A workflow is too heavy for one activity | Fits: its nodes are records with a path as their key, its tasks are tasks |

Two things that look like workarounds and aren't. **Waiting polls**, as that is how latency is a round trip and not an interval. **The saved start** of an attempt, as "at most once" rests on it. For a workflow task's start that is weaker: if it were lost, the task would go out a second time, and the token would let one answer win.

## Invariants

What any store below this server has to keep. Each has what a user would see if it broke. The design is checked against all of them.

**The commit**

1. **Nothing is acknowledged before it is durable.** [transaction_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/transaction_impl.go#L185). *A signal that was accepted is gone after a crash.*
2. **A step is one change.** State, events, pointer, tasks and what other views need, for up to three runs of one execution: all or nothing. [execution.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution.go#L360). *A workflow that waits for ever for a task that was never made.*
3. **A state never names events that can't be read, and events that no state names are never shown.** [execution.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution.go#L339). *`DataLoss`, or an event in the history that never happened.*
4. **One owner. Whoever isn't it any more changes nothing, and deletes nothing.** [execution.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution.go#L40). *Two histories for one run.*
5. **A change is made to the newest version of a run.** [execution_util.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution_util.go#L622). *A signal is overwritten.*
6. **A failure is either certain or unclear, and the two are told apart. What is unclear is settled before anything is built on it.** "Too large" and "not the version I expected" are certain. [context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L1609). *A call that failed turns out to have happened, after somebody acted on its failure.*
7. **Nothing shows a change that isn't durable: no answer, no refusal, no task, no message to another owner.** In Temporal the lock sees to it, as it is held over the write. A store that goes on from unsaved state has to see to it itself. *"Already started", and after a crash nothing has.*

**Identity**

8. **An execution has at most one open run. The check and the start are one step.** Namespace, kind and ID make an execution. [execution.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution.go#L107). *Two runs of `order-17`.*
9. **A request that is repeated finds its first result**, for as long as Temporal promises it. [api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/startworkflow/api.go#L471), [api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/signalworkflow/api.go#L45). *A customer is charged twice.*
10. **Between a run and the one that follows it there is no gap, and a chain of runs has a state of its own**: its first run, and its execution timeout, which is a task of no single run. [execution.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/execution.go#L392), [task_generator.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/task_generator.go#L145). *A signal to a running chain fails with `NotFound`. A chain that should have timed out goes on.*

**History**

11. **Stored events have dense IDs in order, and never change.** The exception are the two events of a workflow task that is speculative or tried again: a worker is shown them before they are stored, if ever. [history_manager.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/history_manager.go#L349), [workflow_task_state_machine.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/workflow_task_state_machine.go#L566). *Non-determinism errors on every worker that has the run in its cache.*
12. **What comes during a workflow task is placed after it, and a workflow can't complete before it has seen it.** [event_store.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/historybuilder/event_store.go#L303), [workflow_task_completed_handler.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go#L914). *A signal that was accepted and that the workflow's code never saw.*
13. **History that several runs share lives as long as the last of them, and a run's state can be made again from its history up to any workflow task.** A reset needs both. [history_manager.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/history_manager.go#L141). *The reset run loses its beginning when the first one is deleted.*

**Tasks and time**

14. **A task stays until it is done, void, or put aside where somebody sees it.** One that can't be done doesn't stop others. [queue_base.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/queues/queue_base.go#L342), [executable.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/queues/executable.go#L661). *A workflow that stands still, and nothing says so.*
15. **A reader that has passed a place hears of every task that is filed there later.** In queues by commit there is none. Timers are moved forward, and fair queues read again. [task_key_manager.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/task_key_manager.go#L88), [task_key_generator.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/task_key_generator.go#L80). *The same.*
16. **A task can be done twice or late, and is checked against the newest state each time. One that became void stays void**, also if run, event and attempt fit again: after a reset of an activity its attempt is 1 again. [transfer_queue_active_task_executor.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_active_task_executor.go#L310), [api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordactivitytaskstarted/api.go#L178). *An old attempt is given out again.*
17. **A timer is never early.** [queue_scheduled.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/queues/queue_scheduled.go#L286). *A sleep that ends too soon.*
18. **The start of an attempt is saved before the worker has it, and an attempt has one start.** Speculative workflow tasks are the exception, and lose nothing by it. [api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordactivitytaskstarted/api.go#L150). *An activity that may run once runs twice.*
19. **Who asks for a start again, with the same request ID, gets the same start.** [api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordworkflowtaskstarted/api.go#L96). *After a lost answer, ten seconds of nothing.*
20. **What a close owes to its parent, its children and its callbacks is done before the run is deleted.** [transfer_queue_task_executor_base.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/transfer_queue_task_executor_base.go#L240). *A parent that waits for ever for a child that has long ended.*
21. **Who is shown proof that it is behind notices it.** Tokens carry a clock, and clocks still compare after data has moved. [consistency_checker.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/consistency_checker.go#L200). *A worker's right answer is refused.*

**Search**

22. **Every change gets there in the end, and an older one never replaces a newer one. A deleted run stays deleted.** [visibility.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/sqlplugin/postgresql/visibility.go#L48), [visibility_queue_task_executor.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/visibility_queue_task_executor.go#L342). *A closed run that is listed as running for ever.*
23. **A count of zero means none.** When a version of the workers has no more runs, people turn it off. The server itself asks every 3 minutes, and allows 3 minutes of lag ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L623)). Deleting a namespace rests on it too. *Workers are stopped while runs still need them.*
24. **Going through all pages gives each run that didn't change once.** [query_converter.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/sqlplugin/postgresql/query_converter.go#L141). *A batch job that forgets some.*

**Everything else**

25. **Namespaces never see each other.** [visibility_store.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/visibility/store/sql/visibility_store.go#L737). *Somebody else's workflows.*
26. **What people set is changed by comparing first**: namespaces, the versions and limits of a task queue, endpoints. A namespace's name is unique and its ID never changes. Copies can be late, and no single copy goes back. [metadata.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/metadata.go#L150), [user_data_manager.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/user_data_manager.go#L511). *New workflows go to a version that was taken out of use.*
27. **Deleting goes from what points to what is pointed at**, or is one step. [context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L1029). *An entry in the list for a run that has no history.*

**Where Temporal bends its own rules.** We looked, since a new store shouldn't promise less, and may promise more:

- *4, for deleting.* Ranges of finished timers are deleted without a check of the range ID ([queue_base.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/queues/queue_base.go#L375)). Temporal's own words, [nine days before v1.33.0](https://github.com/temporalio/temporal/commit/614394d1c33c591e98467afebe0464fda5828568): "A previous owner can range-delete timer tasks that the new owner just wrote [...] and those tasks are lost." The repair isn't in v1.33.0. Appends to history, and deletes of a run's state, pointer and history, carry no range ID either ([context_impl.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L985)).
- *7, for reads.* A host that has lost its shard without knowing can answer a query or a describe from old state, and can reject an update because of it. A comment says so ([workflow_task_state_machine.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/workflow/workflow_task_state_machine.go#L753)). It adds that the check isn't implemented in the repository, which is out of date: [shard.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/sql/shard.go#L115) and [shard_store.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/cassandra/shard_store.go#L158) have it.
- *22, in SQL.* If the record of a close is written after the delete, it comes back. The check against it is off by default ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L2666)).
- *9, over a chain.* As above, under [what it promises](#what-an-answer-means).
- *14, in matching.* It drops a task if history answers `Internal` or `DataLoss` ([matching_engine.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/matching_engine.go#L1040)).
- *19, for activities.* Who asks again gets the start without the details of the last heartbeat ([api.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordactivitytaskstarted/api.go#L150)), so an activity that could go on begins anew. That looks like a mistake. We haven't seen it on a server.

## Load

### What people expect

- **Temporal Cloud**, August 2026, median, 90th and 99th percentile in ms: a start 20, 32, 78. A signal 19, 42, 91. Signal-with-start 30, 47, 109. Its promise is 200 at the 99th ([slo.mdx](https://github.com/temporalio/documentation/blob/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/cloud/slo.mdx)). In January 2026 a start was 14, 21, 69.
- A commit counts some 7 times in the smallest useful workflow. At 5 ms that is 35 ms and at 50 ms it is 350 *(calculated)*. So a slow commit shows in the time from start to end long before it shows in any one call.
- Limits within which all this happens: 2 MB for a payload, 4 MB for one batch of events (state and tasks of the same commit come on top), 50 MB or 51,200 events for a history, 8 MB for a state, 2,000 pending activities, 10,000 signals for a run, 100 buffered events ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L433) and after).

### How much

- **Most tenants are tiny.** Temporal calls up to 40 million actions a month medium, which is 15 a second ([pricing.mdx](https://github.com/temporalio/documentation/blob/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/evaluate/cloud/pricing.mdx)). Its cloud had 15 billion actions a day in 7,000 namespaces, 25 a second each on average *(reported)*.
- **A few are huge.** Cadence at Uber: 12 billion runs a month, some 4,600 a second, with 22 actions each *(reported)*. LinkedIn: over 100 million runs a day *(reported)*.
- **Hundreds of millions of open runs** are normal for some *(reported)*. They cost storage and nothing else.

### How data lives

| | Size | Written | Read | |
|---|---|---|---|---|
| State of a run | 1 to 10 KB, 8 MB at most | at every step, whole | from memory, while it acts | **hot** while it acts, **cold** while it sleeps |
| Events | 0.1 to 2 KB, and payloads | once | by a sticky worker only the new ones. All of them on a miss, a reset, or by a person. By the server one at a time: the one that scheduled an activity, when it starts | hot for seconds, then cold until retention ends |
| Timers | 100 bytes | once | once, when due | cold until then |
| Tasks for workers | 150 to 300 bytes | once | once, ms later. In a backlog, much later | hot, or cold in order |
| Search record | 0.5 to 2 KB | at the start, the close and changes of attributes | the newest page often, others hardly | open runs and the last hour warm, the rest cold |
| Schedules | 2 to 20 KB | 2 to 3 times for each action | the same | warm, woken by a timer |
| Namespaces, endpoints, versions and limits of a queue. They belong to no run | 1 to 100 KB | by people | at every request, from memory | hot and tiny |

### Shapes, and what gives first

| Shape | What the server does | What gives first |
|---|---|---|
| **Many short runs** | 7 commits, 2 search records, and some 5 deletes later for each | calls to the database. Then search: each record goes into every index, and Postgres has 75 on that table ([schema.sql](https://github.com/temporalio/temporal/blob/v1.33.0/schema/postgresql/v12/visibility/schema.sql)) |
| **Few long runs** | As a worker's cache misses, it reads all of the history in pages | 51,200 events. Workers are told to continue as new at 4,096 |
| **Fan-out** | Each of 2,000 activities ends with its own commit on the same run | the lock: 200 a second at 5 ms, 20 at 50, unless several share a commit. Then 100 buffered events, and the workflow task is failed to make room |
| **Signal-heavy entity** | The same | the same. Then 10,000 signals |
| **A million sleeping timers** | One row each, no memory | nothing, until they wake: each needs the state of a run that is cold. All at once, some 2,000 a second for a host, 8 minutes *(calculated)* |
| **Big payloads** | They go through history, and failures of pending activities through the state | 2 MB for one. Then the cache: 256 MB for all events of a host |
| **Workers are gone** | Every task is stored. 1,000 of each queue are in memory | 1,200 requests a second for a matching host. Nothing is lost. When workers come back, new tasks wait behind old ones |
| **Retry storm** | Two commits for each attempt, none of them in history | the database, and history shows nothing. After 5 failed workflow tasks in a row, each run is written to search again |
| **Batch over a namespace** | Pages of 1,000, and 50 runs a second | its own limit: a million runs take 5.6 hours |

### What is asked of search

The server, its UI, its command line and its SDKs send few kinds of queries: the newest runs of a namespace with up to three equal conditions; a count by status *with every list in the UI*; all runs with one ID, parent or root; is there any open run with this version; and everything, for a batch or a deletion. Only people ask for texts or ranges of their own attributes. The language has `AND`, `OR`, `NOT`, comparisons, `IN`, `BETWEEN`, `STARTS_WITH` and `IS NULL`, one fixed order (open runs first, then the last closed), and `GROUP BY` one field for counts ([converter.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/visibility/store/query/converter.go)).

## What operators suffer from

From issues of the repository, whose titles and dates we read, the documentation, and the forum *(reported)*. Ranked by how many suffer times how badly, which is our judgment.

| | What | Evidence | Its cause | Would one atomic log in a bucket remove it? |
|---|---|---|---|---|
| 1 | **The database is the limit and the cost** | Some 2,350 changes of state a second at 60% of a large Postgres; "no formula converts a workload into database size" ([checklist](https://github.com/temporalio/documentation/tree/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/production-deployment/self-hosted-guide)) | Queues kept as rows that come and go, and a lock for each shard | Yes. In its place come requests to pay for and a slower commit |
| 2 | **Workflows that stand still and nobody knows** | [#12300](https://github.com/temporalio/temporal/issues/12300), [#11869](https://github.com/temporalio/temporal/issues/11869), [#13237](https://github.com/temporalio/temporal/issues/13237), [#14003](https://github.com/temporalio/temporal/issues/14003) and others, all since August 2026 | Invariants 4, 6, 14 and 15 each kept by a mechanism of its own | The cause, yes, if all of them rest on one mechanism. It also needs a check that looks for such runs. Temporal has one for schedules ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L718)) and one for workflows on Cassandra ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L3808)), both off by default |
| 3 | **The number of shards is for ever** | Nine threads over six years. No plan that we found | It is in the key | Yes, if data is cut by range and can be cut again |
| 4 | **Storage grows, and deleting is slow** | `history_node` that only grows, [#8790](https://github.com/temporalio/temporal/issues/8790), [#9549](https://github.com/temporalio/temporal/issues/9549) | History apart from state. Each run deleted by itself | Mostly |
| 5 | **Schema changes** | An upgrade locks the visibility table, which "can take hours" ([upgrade](https://github.com/temporalio/documentation/blob/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/production-deployment/self-hosted-guide/upgrade-server.mdx)) | A column and an index for each attribute | Yes. Versions of formats stay |
| 6 | **Restarts of history hosts** | Pauses, and membership that disagrees with itself, [#9987](https://github.com/temporalio/temporal/issues/9987) | Gossip says who owns what, and the database has the last word | The gossip. The pause stays, and may hit more at once |
| 7 | **Search is late, stale, and a second system** | Completed but listed as running, [#5643](https://github.com/temporalio/temporal/issues/5643) | Another database, behind a queue | Yes. It needs an index as good |
| 8 | **Partitions chosen by hand, counts that are wrong** | Temporal is at work on both | Counts are kept beside the rows | The counts. Partitions for the largest queues stay |
| 9 | **One busy workflow** | A few signals a second *(reported)* | One step for each commit | No. Worse, unless steps of one run share a commit |
| 10 | **Noisy neighbors** | Limits for each namespace are off by default at the database ([constants.go](https://github.com/temporalio/temporal/blob/v1.33.0/common/dynamicconfig/constants.go#L1937)), and on at the frontend | Everything is shared | No. Worse, if a tenant is on one core |

## What follows

For a new store *(ours)*:

1. **The one thing to build is the commit.** Invariants 1 to 7 and 27 are a sentence each if there is one log, one fence, and nothing is shown before it is saved. In Temporal each has a mechanism of its own, and the silent failures live between those.
2. **Then views.** State by execution, history by run, tasks by queue, timers by time, runs by attribute. Each is the log in another order. A view that is part of the commit can't miss one.
3. **The unit of ownership is a range of executions**, small, and able to be cut again. What Temporal can't change after the first day is the one thing that has to be right on the first day.
4. **Two views want to be cut differently, and that is the real choice.** A task queue and a list cross all ranges. Either they have owners of their own, and then there are queues between them and the runs, as in Temporal. Or they are cut like the runs, and then polls and lists have to ask several owners.
5. **Group commit isn't an optimization.** At 20 to 50 ms for a write, a server that waits for each one is useless. So it goes on from unsaved state, and invariant 7 becomes the hard one.
6. **What can't be made cheaper stays dear:** the chain of 7 commits. The only ways out are a faster log, and fewer waits for what nobody promised, such as a workflow task's start.
7. **Waking is harder than sleeping.** A million runs that sleep cost nothing. What they need when they wake should lie close together.
8. **A closed run isn't finished.** It has callbacks to deliver, children that look for it, and may be reset. It can be put away only when it owes nothing, and even then its links may change.

## What this leaves out

Replication between clusters: failover versions on events and tasks, histories with several versions, zombie runs, standby tasks, handover. None of it can be added to stored history later, so a format should have room for the version and the branch of an event. Also left out, though they write state: pausing workflows and activities, changing their options, and the transitions of worker versions, where the start of an activity can make a new workflow task. They are steps like others.
