# A Temporal server on object storage

A design for a Temporal server whose only storage is a bucket: state, history, queues, timers and search, with nothing beside it. For readers who know Temporal. It takes some twenty minutes.

It rests on [a model of Temporal's server](survey/temporal-model.md), whose 27 invariants are cited here by number, and on [what others do](survey/object-storage-systems.md). Part of it exists in [our server on a bucket](survey/object-storage-records.md), and [the way there](#from-todays-code) says what is new. Each number is marked: *measured*, *simulated* (a model without real bytes), *calculated* or *assumed*. Nothing has run on S3 itself.

## In short

**Every step of every workflow is one entry in one log, and everything else is that log in another order.**

Five ideas, each used everywhere:

1. **Log.** A server process has one. Each step of each execution that it owns goes into it: state, events, tasks, timers and the search record together. Nothing leaves the server before its entry is saved.
2. **Shard.** A range of executions with one owner. Unlike Temporal's it can be cut, joined and moved, at any time and without a copy.
3. **File.** Sorted, and never changed. A shard is a list of *slices*: a file, and the range of keys in it that counts. Cutting, moving, restoring and forgetting change lists.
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

**Where it is** is a setting. *S3 Standard*: one PUT, 28 ms in the middle. *Three zones*: the object goes to three S3 Express buckets, and two have to answer, in some 7 ms *(assumed from reported times of one zone)*. Up to 168 KB that is also cheaper. Each slow PUT is sent a second time, as about one in 8,000 takes seconds *(read, for another store)*. Each object has its writer's mark, so that a writer knows its own.

**How it ends.** Nobody asks whether a server lives. Who wants its shards *seals* its log: it creates a seal at the first free number, in two of three zones. An entry that it finds in only one zone counts. Then it writes what isn't in files yet as a file, and replaces the map: this log is over, and its shards belong to these servers. From then on the old server can save nothing, as it would need that number. Two can do this at once, and the map takes one. Seals are kept for ever.

**How it stays short.** Every 64 MB, 500 objects or 30 seconds the server writes out its memory, one file for each view and all shards, and then a *checkpoint*: the lists of its shards. Only then the log before that is deleted.

**Garbage is looked for, not counted.** A sweep lists the files, reads the map, the checkpoints, and the map again. What none of them names goes, unless its writer hasn't said that it is done with it. It goes to a list first, and really after 7 days. So yesterday can come back, for the whole server or for one namespace beside the live one, as lists.

*Simulated*, in [fence_sim.py](../harness/bucket/fence_sim.py): shards that are cut, joined and moved, servers that die and stand still, sweepers that sleep, zones that go away and one that loses everything. It finds 25 planted mistakes. It also found one in our first sketch that we hadn't planted, and a reviewer who extended it found eight more gaps. The rules above have all the repairs.

## Keys and views

A key begins with the namespace, then a hash of kind and ID, then kind and ID. Kind is workflow, activity, schedule and so on, as in CHASM. So a small namespace lies together in one shard, and a large one can be cut anywhere.

| View | Order | What it replaces |
|---|---|---|
| **state** | execution, run, part. The current run, request IDs, activities, timers, buffered events, CHASM's nodes | `executions`, `current_executions` and the maps |
| **history** | execution, run, event | `history_node`, `history_tree` |
| **timers** | due time | timer tasks |
| **tasks** | queue, priority, age. Also messages to other shards and to endpoints, by destination | transfer and outbound tasks, matching's `tasks` |
| **runs** | open ones by start, closed ones by close | Elasticsearch |

Most state is overwritten, and most tasks are gone, before memory is written out. So they never reach a file.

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
  S->>W: the activity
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
| **Query** | nothing. The state has to be fresh, see above | 1 |
| **History of a run closed last month** | the record by ID, the file's index, one page of some 58 KB *(measured)* | 2 to 3 GETs in turn |

Ten activities in turn take 0.2 s in three zones and 0.9 on S3 Standard, without the worker's time. Temporal on a database of 5 ms takes some 0.27 *(calculated, [designs.py](../harness/bucket/designs.py))*.

## Task queues: the work stays, the polls move

In Temporal a task goes from history to matching, and into a second table if nobody waits. Here **a task is a row in its run's shard, written with the step that made it**, and polls are sent there. So a task exists if and only if the state asks for it, closing a run removes its tasks, and a backlog's size is exact.

**How does a poll find the one shard that has a task?** Each queue has a *home*: the server of the shard that the hash of its name falls into. It has the polls that wait, and for each shard what that said last: for each priority how many tasks, and how old the oldest is. All of it is in memory.

- A shard always tells *all* that it has for a queue, with a number, and repeats it until this home has confirmed it. So a lost, late or doubled message does no harm, and a new home soon knows all.
- The home sends a poll to the shard with the best task, and to no second one until that has answered. The shard takes the task, saves the start, and answers the worker directly.
- **However many shards a namespace has, a poll asks the home and one shard.** Three, if the best task was just gone.

| | How it holds across shards |
|---|---|
| Priority | The home sees the best of each shard. As exact as the advice is fresh, some ms |
| Order | By age within a priority. Temporal promises none between partitions either |
| Fairness | The home picks the key, as it counts all keys. Temporal counts in each partition |
| Rate limits | One counter at the home, where Temporal divides the rate by partitions. A new home begins with an empty bucket |
| Sticky | A worker's own queue has the same home. The task waits for that worker if it has polled within 10 s, as in Temporal. Falling back moves no task |
| Versions | A shard tells how many tasks are pinned to a version. The others are routed when they go out |
| Speculative tasks, queries, Nexus tasks | Messages to the home, in memory, and lost with it. As today |

*Simulated* in [queue_sim.py](../harness/bucket/queue_sim.py), with lost, late and doubled messages, shards that move and homes that die: every task goes out, and a start is wasted only if a home died or a shard moved. It finds 10 planted mistakes. It also found three in our first version of these rules. Fairness, versions and sticky queues aren't in it.

**The limit:** one home is one thread. We assume 20,000 to 50,000 matches a second, and haven't measured it. A queue above that gets several homes, chosen by the server from the load. Then a shard tells one of them, and polls go where tasks wait. Those are partitions again, for the few queues that need them.

## Search

Two kinds of runs, as they are two problems.

**Closed runs are cut by time.** They don't change any more, so each file has an index of its own, built once:

- Rows lie by namespace and close time, the newest first. That is the order in which people list them, so "the newest 100 that failed" reads the front of one list and stops.
- For each attribute a dictionary of its values, each with a count and its rows in blocks of 256. For numbers and times a column. Seven ordinary attributes take 7.6 bytes a run, and with workflow IDs and columns it is 33 *(measured on 1 million)*: 33 GB for a billion.
- A count by status is read from the dictionary. A deleted run is masked, and the mask has its own counts.

A merge in a shard puts closed runs into files by day of closing. Then it passes the *names* of these files to the namespace's **archive**, a list that one of its shards keeps, which merges files of all shards into large ones. A search takes the union of both lists, so a file in both counts once.

**Open runs, and those closed just now, are cut like the data.** They change 3 to 20 times. The newest version hides older ones, and that happens before conditions are combined: otherwise a run is found by the status that it used to have. A list asks each *server* that has a part of the namespace once, and merges. Every answer says which range it covers, and without all ranges there is an error and no number. So zero means none (23).

| A namespace with | 1 shard | 100 shards | 1,000 shards |
|---|---|---|---|
| A poll asks | 1 home, 1 shard | the same | the same |
| A list or a count asks | 1 server | 2 to 12 servers | 16 to 100 servers |
| and of the archive | the newest files, for a count all footers, which are in memory | the same | the same |
| One customer of 100,000, a billion closed runs, cold | | 220 GETs, 0.14 s *(simulated)* | the same |

Had closed runs stayed with their shards, the last row would be 8,000 GETs at 400 shards, and more with each day.

**What it isn't:** texts are exact words without ranks, and a range over a number of your own reads a column of the whole namespace. Searches run beside the shards' threads and have limits for each namespace. An attribute gets an ID that is never used again, so there is no schema to change and no limit of ten keywords.

**The archive is a table that anyone can read.** Closed runs and their events are Parquet: a row for each event, with the event's protobuf beside time and type, and pages that end where a run ends. The server gets a history with one GET, byte for byte what the API returns, and DuckDB counts 1.3 million events by type from 0.24 MB *(measured on 1 million runs made for it)*. It can be published as an Iceberg table, for who wants that. Retention drops a day's file whole. Erasing one person's run hides it at once, and rewrites its file within days.

By ID a closed run keeps its state until retention ends. It may still owe callbacks, be reset, or be asked for the outcome of an update (9, 20).

## How it scales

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
  subgraph three["3. Moved: the map has changed, no data"]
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

**A shard is cut** once it has used half a core for a minute. Its owner alone decides, and cuts at a key that halves the load, if possible between two namespaces. **Two neighbors are joined** once both together have used a twentieth of a core for ten minutes. The gap of ten times and the longer look keep it from going back and forth, and a shard that was cut, joined or moved rests for five minutes.

**Moves** are proposed by one server, the living one with the lowest log number. That needs no election: it only proposes, and the map decides. It moves a shard if that lowers the highest load by a fifth.

**Cut, join and move are one operation**: stop the shard, wait until all that the server has begun is saved, write its memory out, replace the map. We expect 0.1 to 0.5 s in which calls wait *(assumed; today a group takes 0.5 to 0.8, measured)*.

| | What happens |
|---|---|
| **A server is added** | It writes itself into the map and gets shards, a few each second |
| **Drained** | It proposes its shards to the others, and ends its log when it has none |
| **Lost** | Silent for 3 s, or nobody can connect. Another seals its log, and all others get its shards at once. They read at most 500 objects of it. At full load, 0.5 to 1.1 s after the seal *(simulated)*, and then up to 20 s of cold reads if workflows last minutes |

| | 1 server | 3 | 100 |
|---|---|---|---|
| Workflows a second, 10 activities each, 16 cores a server *(calculated)* | 800 | 1,600, and one may fail | 80,000 |
| Shards, 4 for each core | 64 | 192 | 6,400 |
| The map, 150 bytes for each | 10 KB | 30 KB | 1 MB |
| Log, S3 Standard, 20 ms, at full load, a month | $650 | $2,000 | $65,000 |

**With little to do, few write.** A log costs the same whether it is full or not. So shards gather on as few servers as the load needs, and the others stand by. At 10 workflows a second that is $592 a month instead of $1,470 *(calculated)*.

**A log for each process, not for each core.** All cores of a process share its log. 16 logs would cost 16 times as much and bring nothing: a log takes some 35,000 commits a second, which is what 16 cores make *(simulated, calculated)*. Who wants a crash to take less along runs two processes on a machine, and pays for two logs.

**Where the map ends.** It changes when shards do, not when work is done. All that is due goes into one replacement, and once a second is enough. Google's and Cloudflare's buckets don't allow more. At a thousand servers it is some 10 MB, and then it has to be cut itself, with a map of maps. We leave that.

**What can't be cut:**

| | How fast | Why |
|---|---|---|
| **One workflow** | A chain of steps that each wait for the outside: 25 to 110 a second. Signals that don't wait for each other share an object: as many as a core does, not measured. Temporal: some 200 at 5 ms, in turn | It is one state machine |
| **One busy queue** | 20,000 to 50,000 tasks a second for each home *(assumed)* | One place has to choose |
| **One namespace's list** | Each server with a part of it is asked. The slowest one decides | No list without all |

## What it costs

A month, S3's prices in us-east-1, workflows of 10 activities *(calculated, [designs.py](../harness/bucket/designs.py))*. In brackets with merges, traffic between zones and servers:

| Workflows a second | Servers that write | S3 Standard, 20 ms | Three zones, 5 ms | Three zones, 20 ms |
|---|---|---|---|---|
| 1 | 1 of 3 | $306 ($491) | $319 ($504) | $209 ($394) |
| 10 | 1 of 3 | $592 ($790) | $1,237 ($1,434) | $415 ($612) |
| 100 | 3 | $1,916 ($2,237) | $4,851 ($5,172) | $1,431 ($1,752) |
| 10,000 | 12 | $7,920 ($27,927) | $34,579 ($54,586) | $18,558 ($38,565) |

- One write takes 38 / 111 ms on Standard, and 9 / 14 in three zones at 5 ms, median and 99th percentile. At full load, with objects of 1 MB, 83 / 165 and 17 / 25.
- **A billion closed runs** of 11 KB: $125 a month, $90 of it for histories. Encrypted payloads hardly shrink, and then it is some $360.
- At the top the log isn't the largest part. Traffic between zones is $12,000, and each GET that every workflow makes is $10,400. So a timer of a closed run must never read anything: its row goes with the close.
- **A small Postgres is cheaper** below some 10 workflows a second. What we offer there is nothing to run.

## Against the invariants

| | Kept by |
|---|---|
| 1, 2, 3, 5 | One entry for a step, and one owner that compares in memory |
| 4, 6 | The seal. A number is either taken or free, and who doesn't know reads it. Deleting goes through the log and the sweep |
| 7, 21 | The rules for what leaves. A term is a version of the map, so it only grows, also over cuts and joins |
| 8 to 12, 16, 18, 19 | As in Temporal, in the state of the execution. An execution is always in one shard |
| 13 | No shared history |
| 14, 15 | A task goes with its state. In a log nobody reads behind a gap. Advice is repeated. Timers are in the same shard as the reader that looks for them |
| 17 | The shard's clock, which never goes below what its log has seen |
| 20, 27 | State is kept until retention, and a run that owes something isn't archived |
| 22 to 24 | The record goes with the step. All ranges or an error. A page's token is a place in the order |
| 25, 26 | The namespace is first in each key and each dictionary. What people set has a version, in the home's shard |

## What would surprise Temporal's authors

1. **Matching has no storage.** A task is never written twice, never stale, and its count is exact.
2. **The number of shards is a matter of the moment.**
3. **Search isn't behind**, and there is no second system.
4. **The class of bugs that loses tasks silently has one place to live in**, and a check looks there all the time.
5. **Ten activities are as fast as on a database**, though each write takes twice as long, because there are half as many to wait for.
6. **A namespace can be restored beside the live one** in seconds, and closed runs can be read with DuckDB.

## What they would object to

| Objection | Our answer |
|---|---|
| "One slow PUT holds up everyone on the server" | Yes. A second try, and two of three zones, keep it at 14 ms at the 99th percentile *(simulated)*. Waiting only for one's own shard would save 3 ms at most. Payloads above 256 KB go beside the log |
| "A crash takes 64 shards along" | To all other servers at once, within seconds. Smaller processes cost a log each. A history host takes its shards along too |
| "The home is a single point" | For seconds, as a partition is. It has nothing that the shards don't have |
| "Your index isn't Elasticsearch" | No. It answers what the UI, the server and the SDKs ask, exactly and at once. For texts with ranks we'd offer a stream of records |
| "You haven't run this" | Right. The log, files, groups and the gate are running. Shared logs, homes and the index are models |
| "S3 can be down" | Then everything stands, and nothing is lost. So does a database |
| "And a second region?" | **One region.** Each event has room for a failover version and a cluster from the first day. A follower that reads the logs in order is the next step, and isn't designed |
| "How do I go back a version?" | The map says which format may be written. That is raised by hand once all servers can read it |

## Designs that we rejected

Each was worked out and attacked by three reviewers, for correctness, for cost, and as a Temporal engineer.

| | What it is | Why not |
|---|---|---|
| **A log for each group** of namespaces, as today | Each group has a log, a manifest and a core | Sound, and the safest to build. But cost follows groups: 20 medium ones at 100 workflows a second are $10,700 against $1,900, and 10,000 a second need 120 logs. What is good in it, we keep |
| **One log for all, servers without state**, as WarpStream and Aurora DSQL | Anyone writes, and a sequencer checks versions afterwards | Two durable steps for each commit, and nobody can go on from a step that may still be refused: 10 activities take 0.8 to 3.6 s. Timers and queues need owners again. We keep: anyone may read what is finished |
| **An open table as the base**, as Iceberg | State, history and tasks are tables | A commit takes 0.6 s, and 10 activities 25. Every faster version has a log in front. We keep: closed runs as a table, cut by time |
| **Queues and search with owners of their own**, as Temporal | Shards of their own for both | It brings back the queues in between, and with them lag, doubles and repairs |

## From today's code

Each step works by itself, and passes the simulations and conformance tests that we have. Nobody has data in the old format yet, so formats can still change freely. After step 2 they can't.

| | Step | What it brings |
|---|---|---|
| 1 | **The log's rules**: a window, a second try, a mark in each object, reads that wait for a fresh object, and refusals too | Cheaper by a third at 10 a second, and invariant 7 without a gap |
| 2 | **Keys and formats for good**: hash behind the namespace, kind, term, failover version, IDs for attributes, and which format may be written | Everything after it needs no rewriting |
| 3 | **Index and columns in the files of runs.** Schedules and open state machines leave memory | Search for 100 million runs. It fits today's groups as they are |
| 4 | **Shards as lists of slices, several for each log.** The map takes the place of directory and manifests, and the sweep that of lending. With it: looking into a bucket without a server, restoring, the check for runs that stand still | The $900 for each medium group |
| 5 | **Tasks stay with their runs**, and homes | Namespaces over several servers |
| 6 | **Cut, join and move by load** | Scaling by itself |
| 7 | **The archive**: closed runs by time, in Parquet. Then publishing it | A billion closed runs |
| 8 | **Three zones** for the log | 9 ms instead of 38 |

Steps 3 and 8 can come at any time after 2. The first users should be teams with many small namespaces and a Postgres that they'd rather not run. Not a queue with 20,000 tasks a second, and nobody who needs two regions.

## What we don't know

These can change the design, and are cheap to find out:

1. **How long a PUT takes in another zone of S3 Express**, and how often S3 stalls. Nobody publishes either. It decides whether three zones are the default. *An afternoon with an AWS account.*
2. **What one home can do.** It decides when queues need several. *Before step 5.*
3. **The time from killing a server to the last shard that answers**, at 100 workflows a second. *With step 4.*
4. **How real payloads shrink**, and what an index of 50 attributes takes.

And some things are only described here and not worked out: the home's fairness by key, the hiding of older versions in files of open runs, limits for each namespace within a server, and copying what people set for a queue to all shards.

## Words

| | |
|---|---|
| Archive | A namespace's closed runs, as files by time |
| Checkpoint | What a log's shards are at one number. The log before it can go |
| File | Sorted records of one view. Never changed |
| Home | The server that matches a queue's polls with shards |
| Log | The numbered objects of one server process |
| Map | The object that says which log each shard belongs to |
| Seal | What ends a log: its first free number, taken by somebody else |
| Shard | A range of executions with one owner |
| Slice | A file and a range of keys in it |
| Sweep | What looks for files that nobody names |
| Term | The version of the map that gave a shard to its owner |
| View | An order of the same commits |
