# A Temporal server on object storage

A design for a Temporal server whose only storage is a bucket: state, history, queues, timers and search, with nothing beside it. For readers who know Temporal. It takes half an hour. The last two sections are for looking up.

It rests on [a model of Temporal's server](survey/temporal-model.md), whose 27 invariants are cited here by number, and on [what others do](survey/object-storage-systems.md). Part of it exists in [our server on a bucket](survey/object-storage-records.md), and [the way there](#from-todays-code) says what is new. [Words](#words) at the end has the few names that we use. Numbers are *measured* on today's server or its parts, *modeled* (by a program or by arithmetic, for a server that doesn't exist yet), *assumed*, or *reported* by others. **Only what is called measured has been.** Nothing has run on S3 itself: S3's latency was added to each request of a local store.

## In short

**Every step of every workflow is one entry in one log, and everything else is that log in another order.**

Five ideas, each used everywhere:

1. **Log.** A server process has one. Each step of each execution that it owns goes into it: state, events, tasks, timers and the search record together. Nothing leaves the server before its entry is saved.
2. **Shard.** A range of executions with one owner. Unlike Temporal's it can be cut, joined and moved, at any time and without a copy.
3. **File.** Sorted, and never changed. A shard is a list of *slices*: a file, and the range of keys in it that counts. Files are merged now and then, so that a read looks at few. Cutting, moving, restoring and forgetting change lists.
4. **View.** An order of the same commits: state and history by execution, timers by time, tasks by queue, runs by close time. A view is written with the step, so it can't miss one or be behind.
5. **Map.** One small object that says who has which shard, and which logs are over. It is replaced by compare-and-set, and has the last word.

```mermaid
flowchart TB
  C[Clients and workers] --> D[Any server: the door]
  D --> S1 & S2
  subgraph A[Server A]
    S1[shards, in memory] --> L1[its log]
  end
  subgraph B[Server B]
    S2[shards, in memory] --> L2[its log]
  end
  L1 --> Z[(log objects<br/>3 zones, or S3 Standard)]
  L2 --> Z
  S1 -. written out and merged .-> F
  S2 -. written out and merged .-> F
  F[(Files: state, history, timers, tasks, runs)]
  M[(Map: shard → log)]
  A & B <--> M
  F --> X[DuckDB, Athena: closed runs]
```

**What goes away from Temporal's server:** the fixed number of shards; the range ID in every write; history written apart, with its scavenger; transfer tasks to matching, and matching's tables; the visibility queue, and Elasticsearch; archival. **What stays:** mutable state, buffered events, sticky queues, speculative workflow tasks, the outbox between executions, CHASM. They are promises and not workarounds.

## The log

**An entry** has all changes of one step: up to three runs of an execution (2, 10). The server gathers the entries of all its shards for a few milliseconds into one numbered object, which is created only if there is none by that number. It is *saved* once it is there and all before it are.

**Inside, the server goes on at once. What leaves it waits.** An activity's result, the next workflow task and the start of the next activity are decided in memory, one after the other, and may share an object. The rule:

- **No fact leaves unsaved:** no answer, no refusal, no task for a worker, no message to another server (1, 7).
- **Advice may:** "shard 7 will have a task for queue `orders`".
- **An answer that changes nothing waits for an object that was begun after the question.** A server that stood still for a minute would otherwise answer from a past that others have left behind. Under load it shares the next object. A server at rest writes an empty one. Temporal's query and describe have that gap. Here they don't.

**Where it is** is a setting. *S3 Standard*: one PUT, a median of 28 ms *(reported)*. *Three zones*: the object goes to three S3 Express buckets, and two have to answer, in some 7 ms *(assumed from reported times of one zone)*. Up to 168 KB that is also cheaper. Each slow PUT is sent a second time, as about one in 8,000 takes seconds *(reported, for another store)*. Each object has its writer's mark, so that a writer knows its own.

**How long an object gathers.** It goes at once if none is on its way. Else it waits for about a third of what a write takes, 10 ms on Standard and 2 in three zones, and at most four are on their way at once. A server that has all it can do doesn't wait at all. Tried on today's server with S3 Standard's latency, ten activities in turn, two runs each *(measured)*:

| A write waits | 1 workflow a second | 10 a second | PUTs a second at 10 |
|---|---|---|---|
| not at all, as today | 0.90 s | 1.44 s | 69 |
| 20 ms, always | 1.36 s | 1.38 s | 22 |
| **10 ms, while another is on its way** | **0.92 s** | **1.24 s** | **41** |
| 20 ms, while another is on its way | 0.95 s | 1.40 s | 35 |

With S3 Express's latency the same 10 ms made it 0.38 s instead of 0.26, hence a part of the write's time and no fixed number. On a server at its limit they doubled or tripled the 99th percentile of a start, from some 260 ms to 500 and 790. We can't explain that, and our model doesn't show it.

**How it ends.** Who wants a server's shards *seals* its log: it creates a seal at the first free number, in two of three zones. An entry that it finds in only one zone counts. Then it writes what isn't in files yet as a file, for those shards that the map still gives to this log, and replaces the map: this log is over, and its shards belong to these servers. From then on the old server can save nothing, as it would need that number, whether it is dead or only slow. Two can do this at once, and the map takes one. Seals are kept for ever. Nobody can be given a shard for a log that is over. And a zone that lost its data and comes back empty has no vote on logs that began before.

**How it stays short.** Every 256 MB of log, 2,000 objects or 30 seconds the server writes out its memory, one file for each view and all shards, and then a *checkpoint*: the lists of its shards. The log before the *last but one* is then deleted, a thousand objects in a request and beside all other work. If the next one is due before this one is done, new work waits.

At 800 workflows a second that is every 6 s. Merges then write 28 MB/s, four at a time with the smallest first, and no view of the server has more than 13 files, or 18 at twice the load *(modeled, [bytes_sim.py](../harness/bucket/bytes_sim.py), with the sizes of real rows)*. A filter in memory for each file spares a read nearly all of them. With 64 MB and one merge at a time it is a checkpoint every 1.4 s, and up to 87 files. And if objects are deleted one by one, a million wait after half an hour, or the server stands still if memory waits for that.

**Garbage is looked for, not counted.** A sweep lists the files, reads the map, the checkpoints, and the map again. What none of them names goes, unless its writer hasn't said that it is done with it. It goes to a list first, and really after 7 days. For as long, a map and the checkpoints of each hour are kept. So yesterday can come back, for all or for one namespace beside the live one, as lists.

*Modeled*, in [fence_sim.py](../harness/bucket/fence_sim.py): shards that are cut, joined and moved, servers that die and stand still, sweepers that sleep, zones that go away and one that loses everything. 18,000 worlds pass, with some 11,000 cuts and 2,700 joins. It finds 25 planted mistakes. It and a reviewer who extended it found nine gaps in our first sketch. These rules have the repairs.

## Keys and views

A key begins with the namespace, then a hash of kind and ID, then kind and ID. Kind is workflow, activity, schedule and so on, as in CHASM. So a small namespace lies together in one shard, and a large one can be cut anywhere.

| View | Order | What it replaces |
|---|---|---|
| **state** | execution, run, part: the current run, request IDs, activities, timers, buffered events, CHASM's nodes | `executions`, `current_executions` and the maps |
| **history** | execution, run, event | `history_node`, `history_tree` |
| **timers** | due time | timer tasks |
| **tasks** | queue, priority, age. Also messages to other shards and to endpoints, by destination | transfer and outbound tasks, matching's `tasks` |
| **runs** | open ones by start, closed ones by close | Elasticsearch |

Most tasks are gone before memory is written out, so they never reach a file. At low load that is so for most state too.

**No branches.** A reset reads the old history anyway, to replay it. It writes what it keeps as a file, and the new run's first entry names it. So no run needs another's history (13).

**A task that always fails** goes to a part of the view for tasks that are put aside, with its error, and the rest goes on (14). **Every merge of a shard checks** that each open run that waits for the server has a task or a timer. Temporal's worst failures are silent, and this is where they would show.

## Life

```mermaid
sequenceDiagram
  participant W as Worker
  participant H as Home of the queue
  participant S as Shard
  participant L as Log
  W->>H: poll for activities
  W->>S: workflow task completed: schedule an activity
  S-->>H: advice: a task is coming
  H->>S: this poll
  S->>L: one object: completed, scheduled, started
  L-->>S: saved
  S->>W: the activity, by way of the door that holds the poll
  W->>S: its result
  Note over S: result, next workflow task and its start: one object again
```

| | What is saved | Waits |
|---|---|---|
| **Start** | 1 entry: run, events, task, search record | 1 |
| **Signal** | 1 entry | 1 |
| **From one activity's result to the next activity** | Temporal: 4 commits in turn. Here: 4 entries in 2 objects | 2 |
| **Timer** | the due ones of the next minute are in memory, and the states of their runs are fetched together | 1 |
| **Child, or a signal to another workflow** | as in Temporal: an entry here, a message with a request ID, an entry there, and back. Also between two shards of one server | 1 for each |
| **Query** | nothing, or an empty object if the server is at rest | 1 |
| **History of a run closed last month** | the record by ID, the file's index, one page of some 58 KB *(measured)* | 2 to 3 GETs in turn |

**Two objects for an activity is what today's server does**: a workflow alone with 10 activities makes 24 PUTs, and one with 20 makes 45 *(measured)*. What it waits for is more than its own PUT, since an object counts only once those before it are there:

| Ten activities in turn, median / 99th, s | Today, S3 Standard's latency, *measured* | The same, *modeled* | This design on Standard, *modeled* | In three zones, *modeled* |
|---|---|---|---|---|
| One workflow alone | 0.90 / 1.07 | 0.86 / 1.28 | 0.91 / 1.12 | 0.28 / 0.29 |
| 10 a second | 1.68 / 2.16 | 1.56 / 1.91 | 1.1 / 1.3 | 0.32 / 0.33 |
| A server at its limit, objects of 1 MB | | | 2.1 | 0.5 |

Temporal on a database of 5 ms takes some 0.4 *(modeled)*. All have 0.13 s for server and worker in them *(measured)*. Each measurement is one run of 15 to 25 s with a worker on the Rust SDK. The model is in [designs.py](../harness/bucket/designs.py). Today's server sends up to four objects without waiting, so each often waits for three others.

## Task queues: the work stays, the polls move

In Temporal a task goes from history to matching, and into a second table if nobody waits. Here **a task is a row in its run's shard, written with the step that made it**, and polls are sent there. So a task exists if and only if the state asks for it, closing a run removes its tasks, and a backlog's size is exact in each shard.

**How does a poll find the one shard that has a task?** Each queue has a *home*: the server of the shard that the hash of its name falls into. On a thread of its own it has the polls that wait, and what each shard said last: for each priority how many tasks, and how old the oldest is. All of it is in memory.

- A shard tells *all* that it has for a queue, with a number, and again until the home has confirmed it. So a lost, late or doubled message does no harm, and a new home soon knows all. Until then it says "unknown" and not "none".
- The home offers a poll to the shard with the best task, and to no second one until that has answered. The shard takes the task, saves the start, and says with its answer what it has left. Asked again for the same poll, it gives the same start (19).
- **However many shards a namespace has, a poll asks the home and one shard**, and one more if the task was just gone.

**A queue that is too much for one home gets several.** One home costs some 7 messages for each task *(modeled)*. That it does 10,000 to 20,000 tasks a second is *assumed*. Above that the queue's record says how many homes there are. Each shard tells one of them, and each poll waits at one. **To another home, a home looks like a shard:** it says what its shards have beyond its own polls, and takes an offered poll or sends it back. So a poll never waits at one home while another has work, and there is no second mechanism.

| | How it holds across shards | With several homes |
|---|---|---|
| Priority, and age within one | The home sees the best of each shard, as fresh as the messages, some ms. Temporal promises no order between partitions | In each home, as in Temporal's partitions |
| Rate limits | One counter. A new home begins with an empty bucket | The rate is divided |
| Fairness | The home picks the key, [see below](#fairness) | In each home, as in Temporal |
| Sticky | A worker's own queue has the same home. A task waits for that worker up to its timeout, 5 s by default, if it has polled within 10 s. Falling back moves no task | The same |
| Versions | A shard tells how many tasks are pinned to a version. The others are routed when they go out | The same |
| Speculative tasks, queries, Nexus tasks | Messages to the home, in memory, and lost with it. As today | The same |

*Modeled* in [queue_sim.py](../harness/bucket/queue_sim.py), with one home and with four, lost, late and doubled messages, shards that move and homes that die: every task goes out, no poll waits beside a task, and a start is wasted only if a home died or a shard moved. 24,000 worlds pass. It finds 13 planted mistakes, the rarest only after 3,000 worlds with four homes. Rates, versions and sticky queues aren't in it.

### Fairness

Temporal gives each task a *pass* when it is stored, so each partition counts for itself. Here the home counts when a poll comes: of the keys that have tasks, the one goes next that has had the least for its weight. A key that comes back starts where the others are, and a new home starts all at the same. Nothing of it is stored, and a weight that is changed counts at once for tasks that already wait.

For that a shard tells how many tasks it has *of each key*. It sends only those that have changed since what the home has confirmed, and for each the number that there is now, and not the difference. A lost or late message still does no harm. Above 1,000 keys those that no weight is set for share 4,096 places by their hash, as in Temporal keys can share a counter.

*Modeled* in [fair_sim.py](../harness/bucket/fair_sim.py): one tenant has 10,000 tasks over 400 shards, then 100 tenants come with 5 each. All of theirs have gone out after 504 tasks. With 4 partitions as in Temporal it is 519, if each shard counted 1,299, and with the oldest first 10,499. Three planted mistakes in the messages are found.

## Search

Two kinds of runs, as they are two problems.

**Closed runs are cut by time.** They don't change any more, so each file has an index of its own, built once:

- Rows lie by namespace and close time, the newest first. That is the order in which people list them, so "the newest 100 that failed" reads the front of one list and stops.
- For each attribute a dictionary of its values, each with a count and its rows in blocks of 256. For numbers and times a column. Seven ordinary attributes take 7.6 bytes a run, and with workflow IDs and columns it is 33 *(measured on 1 million)*: 33 GB for a billion.
- A count by status is read from the dictionary. A deleted run is masked, and the mask has its own counts.

A merge in a shard puts closed runs into files by day of closing. Then it passes the *names* of these files to the namespace's **archive**, a list that one of its shards keeps, which merges files of all shards into large ones. A search takes the union of both lists, so a file in both counts once.

**Open runs, and those closed just now, are cut like the data.** They change 3 to 20 times, and files don't. So **a new file says which rows of older files it hides**: those of the runs that it has anew, and of runs that have closed. They are taken out before conditions are combined, or a run would be found by the status that it used to have. What is in memory has both the new record and the one that files still have, so a count is that of the files, less what memory has changed, and reads no record. A merge leaves hidden rows out, and carries over what newer files hide. A list asks each *server* that has a part of the namespace once, and merges. Every answer says which range it covers. A list waits some seconds for a range that is just moving, and then is an error and no number. So zero means none (23).

| A namespace with | 1 shard | 100 shards | 1,000 shards |
|---|---|---|---|
| is on | 1 server | 2 to 12 | 16 to 100 |
| A poll asks | 1 home, 1 shard | the same | the same, or 1 of several homes |
| A list or a count asks | 1 server | each of them once | each of them once |
| and takes, median, Standard / three zones *(modeled)* | 41 / 9 ms | | 130 / 12 ms at 100 servers, as the slowest decides |
| and of the archive | the newest files. For a count the footers of all, which are in memory | the same | the same |
| One customer of 100,000 in a billion closed runs, nothing in memory *(modeled)* | | 220 GETs, 0.14 s | the same |

*Modeled* in [open_runs_sim.py](../harness/bucket/open_runs_sim.py): random conditions while runs change and merges go on count the same as a look at every run, and five planted mistakes are found. Of 200,000 open runs in 21 files the masks take 44 KB in memory, and what finds a row by its run 1.4 MB *(modeled)*. Open runs that nobody works on are cheap already: with 200,000 of them today's server starts in 0.8 to 0.9 s and takes 60 MB *(measured)*. A server searches a file once for all its shards, and leaves out rows of shards that have moved by a column with their hash.

Had closed runs stayed with their shards, the last row of the table would be 8,000 GETs at 400 shards, and more with each day.

**What it isn't:** texts are exact words without ranks, and a range over a number of your own reads a column of the whole namespace. Searches run beside the shards' threads and have limits for each namespace. An attribute gets an ID that is never used again, so there is no schema to change and no limit of ten keywords.

**The archive is a table that anyone can read.** Closed runs and their events are Parquet: a row for each event, with the event's protobuf beside time and type, and pages that end where a run ends. The server gets a history with one GET, once the file's index is in memory, byte for byte what the API returns, and DuckDB counts 1.3 million events by type from 0.24 MB *(measured on 1 million runs made for it)*. It can be published as an Iceberg table, for who wants that. Retention drops a day's file whole. Erasing one person's run hides it at once and rewrites its file within days, and a week after that the old bytes are gone.

By ID a closed run keeps its state until retention ends. It may still owe callbacks, be reset, or be asked for the outcome of an update (9, 20).

## How it scales

**What happens when a tenant grows.** It has one shard and needs 0.2 cores, and from one second to the next it wants more *(modeled, [scale_sim.py](../harness/bucket/scale_sim.py), with 0.3 s for which a shard stands still when it is cut or moved)*:

| It wants | All of it is done after | Then it has |
|---|---|---|
| 10 cores | 13 s | 64 shards, on 2 servers |
| 250 cores | 76 s, if 30 servers are there | 846 shards, on 28 |
| twice as much every 10 minutes, from 1 core to 250 | always, but for seconds | 648 shards, on 29 |

```mermaid
flowchart LR
  subgraph one["1. A shard is busy"]
    direction TB
    A1["Server A: shard a to z"] --> F1[("file 7")]
  end
  subgraph two["2. Cut: two lists, the same file"]
    direction TB
    A2["Server A: a to m"] -- "slice a to m" --> F2[("file 7")]
    A3["Server A: m to z"] -- "slice m to z" --> F2
  end
  subgraph three["3. Moved: only what was in memory is written"]
    direction TB
    A4["Server A: a to m"] --> F3[("file 7")]
    B4["Server B: m to z"] --> F3
  end
  subgraph four["4. Merged some time later"]
    direction TB
    A5["Server A: a to m"] --> F5[("file 9")]
    B5["Server B: m to z"] --> F6[("file 12")]
  end
  one --> two --> three --> four
```

**How a call finds its shard.** It can go to any server. This *door* looks into its copy of the map and passes it on. A server that hasn't the shard says so, and the door reads the map again. Each server asks for a new map once a second, and hears of changes sooner from the others. Polls and calls that wait are held by the door, which asks again when a home or a shard has moved.

**Who decides what, and what keeps it from going back and forth:**

| | When | Who | The brake |
|---|---|---|---|
| **Cut** | A shard has used half a core over 10 s. Into as many parts as bring each to a quarter, between two namespaces if possible | its owner, alone | A part has five times the load at which two are joined |
| **Join** | Two neighbors have used less than a twentieth of a core together, for 10 minutes | the planner brings them together, their owner joins them | 10 minutes of looking |
| **Move** | The busiest and the least busy server differ by more than a fifth of the average, and the move brings them nearer | the planner proposes, the owner does it | It ends when they are close. A shard then rests 5 minutes, unless its server is over 80% |
| **One more server writes** | the average is over 60% | the planner | Below 30%, one fewer |

The *planner* is the living server with the lowest log number. It needs no election: servers tell each other their loads, it only proposes, and if two think that they are it, the map takes one change after the other. *Modeled:* 40 cores settle after some 140 moves, and a load that swings between 2 and 20 cores costs some 100 each time, of 0.3 s for one shard.

**Cut, join and move are one operation**: write memory out while work goes on, stop the shard, wait until all that the server has begun is saved, write out the rest, replace the map. We assume 0.1 to 0.5 s in which calls wait. Today's unit, a *group* of namespaces with a log of its own, takes 0.5 to 0.8 *(measured)*. A slice only ever shrinks, also in a join, so nothing counts twice.

| | What happens |
|---|---|
| **A server is added** | It writes itself into the map, and the planner gives it shards, 4 a second from each server |
| **Drained** | The planner gives its shards away, and it ends its log when it has none |
| **Lost** | Another server seals its log, writes its rest as a file, and all others get its shards at once. [When a server counts as lost](#when-things-go-wrong) |

| | 1 server | 3 | 100 |
|---|---|---|---|
| Workflows a second, 10 activities each, 16 cores a server, 60% busy *(modeled)* | 800 | 1,600, and one may fail | 80,000 |
| Shards, 4 for each core | 64 | 192 | 6,400 |
| The map, 150 bytes for each *(assumed)* | 10 KB | 30 KB | 1 MB |
| Log, S3 Standard, at that load, a month | $830 | $2,500 | $83,000 |

**With little to do, few write.** A log costs nearly the same whether it is full or not. So one server writes until it is 60% busy, and the others stand by. At 10 workflows a second that is $575 a month instead of $1,460 *(modeled)*. The price: if that one dies, all wait until it is replaced, 1.5 to 5 s. Who would rather lose a third sets a least number of writers.

**A log for each process, not for each core.** At what 16 cores make, 35,000 commits a second, one log keeps up *(modeled)*. A log for each core would cost 16 times as much, and bring little on S3 Standard and nothing in three zones. Who wants a crash to take less along runs two processes on a machine.

**Where the map ends.** It changes when shards do, not when work is done. On S3 it can be replaced some 10 times a second *(modeled)*. Google's and Cloudflare's buckets allow one a second for an object, so there the planner gathers the changes. At a thousand servers the map is some 10 MB, and then it has to be cut itself. We leave that.

**What can't be cut:**

| | How fast | Why, and what then |
|---|---|---|
| **One workflow** | A chain of steps that each wait for the outside: 25 to 110 a second *(modeled)*. Signals that don't wait for each other share an object: as many as a core does, not measured. Temporal: some 200 at 5 ms, one after the other | It is one state machine. If one ID makes most of a shard's load, it gets a shard of its own, which isn't cut again |
| **One home of a queue** | 10,000 to 20,000 tasks a second *(assumed)* | One thread chooses. The queue gets more homes |
| **One namespace's list** | The slowest server decides, see above | No list without all |
| **One namespace's archive** | One core merges some 10,000 closed runs a second *(measured for the writing alone)* | One list. Cutting it by time of day would do, and isn't designed |

### When something is short

All namespaces of a server share its cores, its log, its memory and its reads. **Wherever something is short, they take turns by what they have used of it**: in the line of a shard, for a core, for room in the next log object, and for reads from the bucket. Each has a weight, 1 if nobody says otherwise. Who wants little waits for hardly anything, and what nobody else wants goes to who wants it.

- **What waits has a limit for each namespace:** 200 ms of work. Above that it is refused with `ResourceExhausted`, and only it. In which order kinds of calls give way stays as [today](survey/object-storage-records.md#piece-by-piece).
- **Memory** can't take turns. When it is short, new work is refused to the namespaces that have more than their share.
- **A hard limit**, such as 500 actions a second, is counted in one place for each namespace, as a queue's rate is at its home. That place lends each door a part for a second at a time. So it holds over the whole cluster, but for a second.
- **Refusing costs too.** The header of a refused call must still be read. So the door does that on threads of its own, never on those that work.
- **The answer to real noise is to move it.** The planner cuts at the namespace, and an operator can name the servers for it.

*Modeled* in [share_sim.py](../harness/bucket/share_sim.py): one namespace wants three times what there is, and nine others 2% each. With one line for all, the nine wait 21 s. With one limit for all, 70% of their calls are refused. With turns they wait 2 ms, none is refused, and the loud one gets the other 83%. But if a refusal takes a 25th of a call's work, and the same thread does it, turns fail at 20 times what there is: the nine wait 61 ms, 329 at the 99th percentile.

*Measured* on today's server, which has turns and refuses on its one core: beside 17,000 signals a second the 99th percentile of a quiet namespace's start goes from 193 to 469 ms, and to 337 with a second core. Before it had turns, 29 of 30 starts were refused.

## When things go wrong

Today's server was run for 45 minutes with 711 faults of 16 kinds, and each of 1.7 million answers was checked: no promise was broken *(measured)*. What that drill and its authors found has shaped these rules.

**A server is lost** if its log hasn't grown for 3 s. Each writes at least one object a second, $13 a month. Silence alone can't tell a dead server from a slow bucket. So **only who has saved something itself in each of these seconds may judge**. If S3 answers nobody, nobody is judged. And a connection that is *refused* is a hint to look sooner: a process that is gone refuses at once. Then half a second without a new object is enough, **if a second server that is asked is refused too**. Otherwise a break between just two servers would seal one that lives and has little to do *(modeled)*. With only two servers there is nobody to ask, and the 3 s count.

Two servers that can't reach each other, while both save, both stay. A door that can't reach a shard's server passes the call on by way of a third.

| | Until it is noticed *(modeled)* | Until its shards answer |
|---|---|---|
| The process is killed, three servers or more | 0.5 s | 1.3 to 1.7 s on today's server at 200 workflows a second *(measured)*. We expect the same, and some 1 s more at full load, as there are 256 MB of log to read *(modeled)* |
| The machine is silent | 3 s | 4 to 5 s *(modeled)* |
| S3 answers nobody for 10 s | never. By silence alone 7 living servers of 12 would be sealed | once S3 answers |

After that, runs that aren't in memory are read: up to 20 s of slower answers where workflows last minutes *(modeled)*.

**A call that kills its server** comes again, as its client tries again, and kills the next. A caller who doesn't wait between tries ended today's servers 78 times in 46 seconds with two of them, and 181 times with three *(measured)*. With Temporal's usual pauses, and 20 s until a server is back, it is 53 times in ten minutes, and 300 for a task *(modeled, [trouble_sim.py](../harness/bucket/trouble_sim.py))*. So:

1. A server is two processes. A small one does no work and outlives the other. It sees in shared memory what each thread is at: the execution, and the call's method, namespace and caller. After a death it writes that to the bucket and tells the other servers, before it starts a new one.
2. **Calls** of a method, namespace and caller that were there at two deaths are refused, by their headers alone, for a minute and then longer. If it goes on with other callers, then for all of that namespace. Going by the execution isn't enough: a start that is tried with a new ID each time is never there twice.
3. **An execution** that was there at two deaths is suspect, since its tasks come back without any call. Each such execution is cut out into a shard of its own, and that shard runs in a process of its own.
4. If that dies, this run is set aside: its calls are refused with a clear error and its tasks rest, until an operator lets it go on. The other suspects go back.

That costs two deaths, or up to four while servers are still telling each other, and no innocent run is set aside *(modeled)*. But innocent calls of the same kind and caller are refused meanwhile. Setting suspects aside at once would take 3 innocent ones along *(modeled)*.

**Time has three witnesses:** the machine's clock, a counter that can't jump, and the `Date` of each answer from the bucket. What two of them say is the time, and only that goes into the log. A new owner has no counter yet, and takes the log's last time in its place. If no two agree, it counts on and says so. Never going below the log is right only for such times. With the machine's clock alone, one jump of ten hours stays in the log for every later owner. With the bucket's alone, the bucket's mistake does. With two of three neither goes through *(modeled)*.

**Damage stays small.** In a log object each shard has a part of its own with a checksum, and the head names the shards of this object and of the one before. A wrong byte is read again first, then from another zone. If no copy is good:

- **The takeover goes on for all others.** The shard that needs the part is marked in the map as *broken, from this entry on*, and refuses calls. It is never opened with less than it had. An operator can open it as of that entry.
- **A bad copy isn't a free number.** Who finds one asks all three zones, also the slow one. And at the end of a log it looks as far ahead as objects can be on their way, so a missing object isn't taken for the end.
- **The last two checkpoints stay, with the log since the older.** So one damaged checkpoint, or file of rows written since the older one, costs nothing.
- **Timers, tasks and the search record are made again from the states of the runs**, as each follows from its run's state. Today one damaged block of timers stops all later timers of its namespace. Here the shard reads the states of its runs, writes what was due in the block's range as a new file, and the other timers go on meanwhile.
- **A bad block of state or history in an older file** fails the reads that need it, and the merge leaves that file as it is. Hourly checkpoints and the 7 days of grace are the backup against our own mistakes. They are in the same bucket. Against its loss only a copy elsewhere helps.
- **A missing map is never made anew.** A bucket in use has a mark, and with the mark and without a map no server starts. A command builds the map from checkpoints: for each range, the highest term.

*Modeled* in [damage_sim.py](../harness/bucket/damage_sim.py): 400,000 takeovers with parts, heads, copies and checkpoints damaged or gone. No shard is silently wrong, and none is broken that could have been read. Eight planted mistakes are found. One loss can't be seen: when copies of the very newest objects vanish and nothing later can be read. The log just looks shorter. 7% of these worlds had that, and are left out.

## What it costs

A month, S3's prices in us-east-1, workflows of 10 activities *(all modeled, [designs.py](../harness/bucket/designs.py))*. In brackets with merges, traffic between zones and servers:

| Workflows a second | Servers that write | S3 Standard, 10 ms | Three zones, 2 ms | Three zones, 20 ms |
|---|---|---|---|---|
| 1 | 1 of 3 | $248 ($433) | $197 ($383) | $193 ($378) |
| 10 | 1 of 3 | $575 ($773) | $1,344 ($1,542) | $1,110 ($1,307) |
| 100 | 1 of 3 | $890 ($1,212) | $2,229 ($2,551) | $1,355 ($1,677) |
| 100 | 3 | $2,009 ($2,330) | $5,595 ($5,916) | $3,864 ($4,185) |
| 10,000 | 12 | $9,944 ($29,479) | $43,238 ($62,773) | $22,057 ($41,592) |

- **One write**, median / 99th percentile in ms. Today's server, with Standard's latency and 10 clients: 59 to 70 / 160 to 270 *(measured)*. This design *(modeled)*: Standard 31 / 130 alone, 41 / 119 under load, 90 / 171 at the limit. Three zones 7 / 10, 9 / 12 and 17 / 25.
- **A billion closed runs** of 11 KB: $125 a month, $90 of it for histories and $34 for their states, whose 1.5 KB are assumed. Encrypted payloads hardly shrink, and then it is some $300.
- zstd on the log takes a fifth off at the top in three zones.
- At the top the log isn't the largest part. Traffic between zones is $12,000, and each GET that every workflow makes is $10,400. So a timer of a closed run must never read anything: its row goes with the close.
- **A small Postgres is cheaper** below some 10 workflows a second. What we offer there is nothing to run.

## What would surprise Temporal's authors

1. **Matching has no storage.** A task is never written twice and never stale.
2. **The number of shards is a matter of the moment**, and a tenant can grow from one to 800 in a minute or two.
3. **The failures that lose tasks silently have one place to live in**, and a check looks there all the time. In v1.33.0 a former owner can still delete a new owner's timers.
4. **In three zones, ten activities should be as fast as on a database**, though each write takes twice as long, because there are half as many to wait for *(modeled)*.
5. **Search isn't behind**, a namespace can be restored beside the live one, and closed runs open in DuckDB.

## What they would object to

| Objection | Our answer |
|---|---|
| "One slow PUT holds up everyone on the server" | Yes, and it is in all numbers here. With a second try the 99th percentile is 12 ms in three zones and some 120 on Standard *(modeled)*. Waiting only for one's own shard would save some 7 ms of 41 on Standard, and 1 in three zones. Payloads above 256 KB go beside the log |
| "A crash takes 64 shards along" | To all other servers at once, within seconds. Smaller processes cost a log each. A history host takes its shards along too. What kills twice [gets a process of its own](#when-things-go-wrong) |
| "The home is a single point" | For seconds, as a partition is, until its server's log is sealed. It has nothing that the shards don't have |
| "Your index isn't Elasticsearch" | No. It answers what the UI, the server and the SDKs ask, exactly and at once. For texts with ranks we'd offer a stream of records |
| "You haven't run this" | Right. The log, the files, and that nothing leaves unsaved are running today. One log for many shards, homes and the index are models |
| "S3 can be down" | Then everything stands, and nothing is lost. So does a database |
| "And a second region?" | **One region.** Each event has room for a failover version and a cluster from the first day. A follower that reads the logs in order is the next step, and isn't designed |
| "How do I go back a version?" | Formats are fixed before the first user, and then stay. The map has one number for them, and a server that doesn't know it doesn't start. There is nothing to convert |

## Designs that we rejected

The first three were worked out beside this one, and all attacked by three reviewers: for correctness, for cost, and as a Temporal engineer. The fourth is a choice inside ours, and wasn't worked out as a whole.

| | What it is | Why not |
|---|---|---|
| **A log for each group** of namespaces, as today | Each group has a log, a manifest and a core | Sound, and the safest to build. But cost follows groups: 20 medium ones at 100 workflows a second are $10,800 against $2,000 or less, and 10,000 a second need 120 logs. What is good in it, we keep |
| **One log for all, servers without state**, as WarpStream and Aurora DSQL | Anyone writes, and a sequencer checks versions afterwards | Two durable steps for each commit, and nobody can go on from a step that may still be refused: 10 activities take 0.9 to 3.7 s. Timers and queues need owners again. We keep: anyone may read what is finished |
| **An open table as the base**, as Iceberg | State, history and tasks are tables | A commit takes 0.6 s, and 10 activities 25. Every faster version has a log in front. We keep: closed runs as a table, cut by time |
| **Queues and search with owners of their own**, as Temporal | Shards of their own for both | It brings back the queues in between, and with them lag, doubles and repairs |

## From today's code

Each step is a server that runs, and that is tested by itself: by the drill with real processes, and by the simulation of its store with planted mistakes, which must be found. Nobody has data yet. So the order of keys is chosen early, since all else depends on it, and **formats are frozen last, before the first user**. We write no code to convert or to read older ones. *Groups*, *directory* and *lending* are those of [today's server](survey/object-storage-records.md#many-namespaces-many-servers).

| | Step | What it brings |
|---|---|---|
| 1 | **What kills**: the small process beside each server, what was under way at a death, and refusing that call or setting that run aside | One bad call no longer stops a cluster. The drill's caller has to end after a few deaths, not 78 |
| 2 | **Time**: two of three witnesses, and nothing else into the log | A wrong clock does no harm, also later |
| 3 | **Silence**: only who saves may judge, and a refused connection is a hint if two are refused. Today each goes by its own view alone | A stall of S3 moves nothing, and a break between two servers neither |
| 4 | **Damage**: two checkpoints, a mark for a bucket in use, a command that builds the directory and manifests anew, and timers made again from the states of runs | One bad manifest or fresh run no longer closes a group. A part for each shard in the log comes with 8b |
| 5 | **The log's rules**: a short wait while another object is on its way, a second try, a mark in each object, reads and refusals that wait for a fresh object. 256 MB of memory, several merges, the smallest first | At 10 workflows a second 14% less time and 40% fewer PUTs *(measured for the wait alone)*, and invariant 7 without a gap |
| 6 | **The order of keys**: hash behind the namespace, kind, term, failover version, IDs for attributes | The steps after it don't change it again |
| 7 | **Index and columns in the files of runs.** Schedules and open state machines leave memory | Search without all filters in memory. We aim at 50 million runs a namespace, to be tested |
| 8a | **Slices and the sweep** inside today's groups, in place of lending | Splitting off a namespace is a list. Looking into a bucket without a server, restoring, the check for runs that stand still |
| 8b | **One log for several groups of a process**, a part and a checksum for each. They still move whole | The log of each medium group, $500 and more |
| 8c | **The map** in place of the directory and manifests | One object decides who has what |
| 9 | **Tasks stay with their runs**, and homes, one for each queue at first | Namespaces over several servers |
| 10 | **Cut, join and move by load** | Scaling by itself |
| 11 | **The archive**: closed runs by time, in Parquet. Then publishing it | A billion closed runs |
| 12 | **Three zones** for the log | 9 ms instead of 41 *(modeled)* |
| 13 | **Formats are frozen** | The first user |

Steps 1 to 4 are wanted whatever becomes of the rest. Step 12 can come any time after 5, and 7 after 6. Who needs neither large namespaces nor a billion runs can be served after 8b: then 9 to 11 come later, and only their keys must be right before 13. The first users should be teams with many small namespaces and a Postgres that they'd rather not run. Not a queue with 20,000 tasks a second, and nobody who needs two regions.

## What we don't know

These can change the design, and are cheap to find out:

1. **How long a PUT takes in another zone of S3 Express**, and how often S3 stalls. Nobody publishes either. It decides whether three zones are the default. *An afternoon with an AWS account.*
2. **What one home can do**, in messages a second. It decides when queues need several. *Before step 9.*
3. **The time from killing a server to the last shard that answers**, at 100 workflows a second, and from one shard to 64 when a load jumps. *With steps 8 and 10.*
4. **How real payloads shrink**, and what an index of 50 attributes takes.
5. **Whether memory is written out and merged as fast as modeled.** One connection to S3 with 80 MB a second and a core that merges 300 are *assumed*. *With step 5, on today's server.*
6. **Why waiting makes starts slower on a server at its limit.** *With step 5.*

And some things are only described here and not worked out: a map in parts, more than one list for a namespace's archive, and copying what people set for a queue to all shards.

## Against the invariants

| | Kept by |
|---|---|
| 1, 2, 3, 5 | One entry for a step, and one owner that compares in memory |
| 4, 6 | The seal. A number is either taken or free, and who doesn't know reads it. Deleting goes through the log and the sweep |
| 7, 21 | The rules for what leaves. A term is a version of the map, so it only grows, also over cuts and joins |
| 8 to 12, 16, 18, 19 | As in Temporal, in the state of the execution. An execution is always in one shard |
| 13 | No shared history |
| 14, 15 | A task goes with its state. In a log nobody reads behind a gap. Advice is repeated. Timers are in the same shard as the reader that looks for them |
| 17 | The shard's clock, which never goes below what its log has seen. Only a time that two of three witnesses agree on gets there |
| 20, 27 | State is kept until retention, and a run that owes something isn't archived |
| 22 to 24 | The record goes with the step. All ranges or an error. A page's token is a place in the order |
| 25, 26 | The namespace is first in each key and each dictionary. What people set has a version, in the home's shard |

## Words

| | |
|---|---|
| Archive | A namespace's closed runs, as files by time |
| Door | The server that a call came to |
| Checkpoint | What a log's shards are at one number. The log before it can go |
| File | Sorted records of one view. Never changed |
| Home | What matches a queue's polls with shards |
| Log | The numbered objects of one server process |
| Map | The object that says which log each shard belongs to |
| Planner | The server that proposes moves |
| Seal | What ends a log: its first free number, taken by somebody else |
| Shard | A range of executions with one owner |
| Slice | A file and a range of keys in it |
| Sweep | What looks for files that nobody names |
| Term | The version of the map that gave a shard to its owner |
| View | An order of the same commits |
