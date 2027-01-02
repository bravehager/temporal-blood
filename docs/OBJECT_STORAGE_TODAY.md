# The server on a bucket

How our server works when a bucket is its only storage. For engineers who know Temporal and not this code. It describes what the code on this branch does. Why it is so, what else there was, and what was measured is in [the survey](survey/object-storage-records.md). [SERVICES.md](SERVICES.md) says how history, matching and visibility divide the work, which is the same over every store.

Paths are below `pkg/temporal/server` if nothing else is said. Names in `code` can be searched for.

## The idea

Everything that a request changes is a few *records*: a key and a value. They go into memory at once, and with the next write into a *log* in the bucket. The answer waits for that write. Later the records are written again in the order of their keys, as *sorted runs*, and the log before that is deleted. Whatever reads looks into memory first and then into the sorted runs, the newest first.

Only one server at a time may write a log. Namespaces are in *groups*, and each group has all of this for itself: a log, memory, sorted runs, and a *manifest* that names them. So groups can be on different servers and move between them. Nothing but the bucket keeps any state.

```mermaid
flowchart TB
  C[Clients and workers] --> D
  subgraph P[A server process]
    D[Door: connections, routing] --> S1[Slot: group 0] & S2[Slot: group 2]
    D <--> K[Station: who has which group]
    S1 --> R1[Store: memory, cache]
    S2 --> R2[Store: memory, cache]
  end
  D <-- calls for other groups --> O[Other servers]
  subgraph B[Bucket]
    Dir[(all/directory)]
    G0[(g0/ manifest, log, sorted runs)]
    G2[(g2/ manifest, log, sorted runs)]
  end
  K <--> Dir
  R1 <--> G0
  R2 <--> G2
```

- The **door** has the connections of all clients and hands each call to who has its namespace.
- A **slot** is a thread that serves one group, with a store of its own. A server has some to spare.
- The **station** knows which server has which group, and what each slot should do next. Another thread keeps it up to date, and one more has the links to other servers.

Two words have two meanings in the code. A *run* is a workflow's run, and a sorted run is always called that here. A *group* is a group of namespaces. The *group of a key* is a part of the key: all records of one workflow's run, or of one queue, have the same.

## What is in the bucket

| Object | What it is | Written by | Deleted by |
|---|---|---|---|
| `all/directory` | Which servers there are, which has which group, and which group a namespace's name is in. JSON, with a checksum on the first line | any server, if it is unchanged | nobody |
| `g2/manifest` | What group 2's store is made of: its epoch, its sorted runs, its logs, how far queues are done, what it lends | the group's server, if it is unchanged. The first of a namespace's new group: the group that it comes from | nobody |
| `g2/log/<epoch>/<number>` | Changed records, in order. Or a seal, which ends a log | the server of that epoch, if there is none by that number. Seals: who takes the store next. The first of a namespace's new group: the group that it comes from | the group's server, once sorted runs have it. Seals stay for good |
| `g2/runs/<epoch>.<number>` | A sorted run of one table, or a part of one | the group's server | the same group's server, once neither its own manifest nor that of a group that it was lent to names it |

Numbers have twelve digits, so that a list gives them in order. Objects never change, but for the directory and the manifests. All but the directory end with a checksum (XXH64), and so does each block in a sorted run. Their first bytes say which format it is (`TRlog001`, `TRman008`, `TRblk001`, `TRidx001`). A server takes one that it doesn't know for damaged, and says so.

A key is the table (1 byte), the namespace's ID (16 bytes), the length of the key's group and the group, and the rest (`persistence/records/sorted.blood`). What belongs to no namespace has zeros there.

| Table | What | Group of the key, and the rest |
|---|---|---|
| 0 | In the log only: how far queues are done, and deleted namespaces | |
| 1 | Runs: the state, and each activity, timer and child in a record of its own | run ID; part |
| 2 | History: batches of events | branch ID; first event |
| 3, 12 | The current run of a workflow ID, or of an activity without a workflow | hash of the ID |
| 4, 5, 6 | Tasks of a history shard: timers, transfer, visibility | shard; due time or number |
| 7 | History shards, and how many there are | |
| 8 | Which runs are state machines, such as schedules. Their state is in table 1 | none; run ID |
| 9 | Tasks that wait for a worker | partition, version and level, hashed; number |
| 16 | Which versions and levels a partition has ever had tasks of | partition; version and level, hashed |
| 10, 11 | What people set for queues, and up to which number tasks may be numbered | |
| 13 | History branches that resets have made | tree; branch |
| 14, 15 | Visibility: open runs by start, closed ones by close, the newest first | none; time and run ID |
| 17 | Namespaces | none; ID |

## The life of a write

`StartWorkflowExecution` for namespace `orders`, which is in group 2:

1. The **door** reads the request and its header `temporal-namespace`. If the client didn't send one, it takes the first field of the message. The **router** asks the **station** for the way: a slot here, another server, or nowhere just now. In the last case it holds the call.
2. The slot's thread takes its calls in, a line for each namespace, and takes the next ones in turn (`fairness.blood`). `Gate.lets_in` says whether the server can do it now.
3. The call is done in memory, against the same history and matching code as over any other store. What it changes are records, which the **store** puts into memory and into the next object of the log.
4. At the end of a *pass*, `commit` makes a **cut**: all that was changed since the last one gets a number. Changes of cuts that nobody has begun to send share an object. Up to `log_writes` objects are on their way at once.
5. The next passes go on from what isn't saved yet. The answer waits for its cut. A cut is saved once its object and all before it are there.
6. The answer goes back to the door, and out.

An answer that changes nothing waits too, and so does an error: `mark` makes a cut even if nothing changed. Once that is saved, no other server had the group when it was asked. So nobody hears anything about workflows from a server that has been replaced without knowing it. What doesn't wait says nothing about them: refusals for having too much to do, and the empty answer to a poll.

**A read that isn't in memory.** While a slot serves, its thread never waits for the bucket. A read fails with `Missing`, the blocks that it lacked are asked for, and the whole request is set aside. Once they are there, it is done again from the start. So a request looks for all that it needs before it changes anything (`Server.ahead` in `grpc.blood`). Whoever adds a request that reads has to add a case there. Without it, the request fails with `Unavailable` once something isn't in memory, and the server says `not made ahead`. Polls, timers and the server's own tasks do the same, each for itself, and the others go on meanwhile.

## The parts

**The log** (`persistence/records/store.blood`). Numbered from 0 in each epoch. An object is created only if there is none by that number. If the answer to that is lost, the server reads the object: it is its own if it has the same bytes, as each has its writer's random number.

**Memory.** There are two tables, each with records in order. One takes changes, and the other is being written out. That begins after 16 MB or 1,024 cuts, as each cut counts for at least 16 KB. Overwrites meet here, so most of what the log has is never written out.

**Sorted runs** (`run.blood`). Blocks of 16 KB, then an index with the first key of each, and a filter for the groups of keys. Blocks of closed workflows also say which types, statuses, IDs and attributes are in them, and how many there are of each status. An index is read whole and stays in memory.

**Compaction.** Four sorted runs of a table that are about as large and were written one after the other become one. For a table with queues it is sixteen. If more than half of what a table has are only marks that something was deleted, all of it is merged at once, or from a quarter if it is all one group of keys. One merge of up to 64 MB goes on at a time, and one larger one beside it. A result of more than 64 MB is in parts. What is lent by another group is merged first, so that it can be given back.

**Garbage.** An object goes once the manifest that doesn't name it is saved. That is a job of its own, with up to 1,000 objects in a request. A server that dies in between, or a request that fails, leaves some. So each new server **sweeps** once, and not again if that fails: it lists the sorted runs, and the logs since the last sweep, and deletes what nobody names, but for seals.

**How far a queue is done** is a *floor*: one key of a queue, before which everything is deleted. Tasks leave no marks behind for that reason. Floors go with the next cut and are in the manifest. A floor that changes alone doesn't cause a cut. If the server dies before there is one, the next does some tasks again. Each looks at its run first, so nothing happens twice.

**Blocks in memory.** The cache keeps blocks that were used more than once longest, up to `cache_bytes`. What a waiting request has asked for stays until it is done, up to `most_read_bytes` more.

**State at hand** (`persistence/executions/records.blood`). Beside the blocks, decoded states of workflows: those that the present pass needs, and some more. The shards of history (each namespace has one), the runs of all state machines and what people set for queues are always there. They are read when the group opens.

**Tasks that wait for a worker.** A partition has up to 1,000 of each priority and version in memory, and reads the next ones when half are gone.

**Timers** lie by due time, in the shard of their run. A timer of a closed run is read too, and then dropped.

**Search** (`searches.blood`). Two tasks beside the slot's thread make lists and counts, so a long one stops nobody. They read page by page and leave out blocks whose filters say that nothing in them can match. They wait up to 2 seconds for visibility to have what history did before. There is no index by value: a condition on closed workflows that neither a filter nor the close time helps with reads all of them. Open ones have no filters, so a search for them reads all.

**Retention.** When a run closes it gets a task for when its retention is over. That deletes it, with its history and its visibility record, as a deletion by a client does. A namespace is deleted with one floor for all of its keys.

**Beside each slot's thread** are tasks that wait for the bucket (`beside.blood`): `log_writes` and two more for writes, the reads, and two for searches. The store hands out jobs in this order: log, writing memory out, deletes, the sweep, looking for what was lent, merges.

## Who owns what

**The epoch is the only fence.** Each server that takes a group's store counts the manifest's epoch up by one and begins a new log. Before that it *seals* the old one: it creates a seal at the first number that is missing. If the old server still lives, it needs that number for its next object, finds the seal, and knows that it has lost the store. It can have saved nothing after that. Nobody looks at a clock for this.

No seal is ever deleted. An old server may still be on its way to any number, and if it found that free, it would take its write for saved. Which number that is, nobody can tell: two servers that want the same store can have read different manifests, and so seal at different numbers.

**The directory decides nothing about safety.** It says who should have a group, so that calls find their way. A server that knows an old one loses time and nothing else.

**Start.** The server writes itself into the directory. With the same change it takes groups that nobody has, and those of servers that are gone. Slots open them side by side: each takes the store, reads the log that isn't in sorted runs yet, and then namespaces, shards and state machines. If objects are there and the manifest or the directory is missing, it refuses, as a new one in its place would have the rest swept away.

**Crash.** Servers say hello to each other every 0.4 s. For a server, another counts as gone if it can't connect to it for 0.5 s, or hears nothing for 2 s. It doesn't ask the others what they see. It then writes itself into the directory and takes the store. If the first was only slow or cut off, it learns of it with its next write.

**A server that loses a store** drops what it has in memory for that group. Calls in hand fail with `Unavailable`, and may have been done. If the directory still says that the group is its own, it takes it again after 0.5 s, and if that fails, after twice as long each time, up to 30 s.

**Room.** A server has as many slots as there are groups and four more, but at most 20. If all are taken, the groups of a server that is gone stay without one. Each server says so on stderr (`Station.left_over`).

**Planned move.** The directory names the next server. That one reads the indexes ahead. The present one writes its memory out, ends the waits of polls with an empty answer, saves all, and says that it has left. Other waits end with `Unavailable`. The next takes the store and serves, and the directory follows. In between, the doors of both hold the group's calls. Other servers still send theirs to the first, which sends them on. If it can't leave within 5 s, it stops and opens the group again, and the move begins anew.

**A group of its own.** `Directory.plan_parting` names a namespace. The server of its group lets go of it and takes it again. Before it serves anyone, it has the store *lend*: the next manifest says that the namespace is gone, and names the sorted runs that have any of it. It also writes the new group's first manifest, which names the same objects. Of what is in them, only that namespace exists for the new group. Its merges soon write what it needs into its own. The lender looks into the other's manifest now and then, and deletes what neither needs.

**Damage.** What doesn't fit its checksum is read four times. If it is never right, a block or an index only fails what needs it, and its sorted run isn't merged any more. Requests fail with `DataLoss` and the object's name, lists with `Unavailable`. Timers and tasks for workers whose block is damaged wait for good: for timers, that is all later ones of the namespace too. The server names each damaged object once on stderr. Before that the server looks whether it still has the store: another may have deleted the object. Without the manifest, a part of the log or something that the start reads, the group doesn't open. The server tries again and again, and the other groups go on. Nothing repairs it.

**The time.** All servers hear the time from the bucket with each answer. A machine's clock counts as long as it is within 2.5 s of that. If it is further off or jumps away, the time goes on evenly from before, or from the bucket's if that was off too (`persistence/objects/bucket_time.blood`).

## Load

**What is measured** (`admission.blood`), each in percent of a limit: the process's memory, changes on their way to the bucket, reads that wait, changes and sorted runs that wait to be merged, bytes of calls in hand, how late the server is, and how busy its thread.

**Who gives way first.** Searches, then reads, then what starts something new, then what changes a workflow. Each class is let in up to a share of each limit (`share`). Searches and reads don't care about changes that wait to be written, as they add none. For how busy the thread is, the order is searches, starts, reads, and changes don't count. Starts have a rate besides, which falls while there is too much to do.

**What is hardly ever refused:** what workers answer. That happens only when changes, sorted runs or bytes of calls are at their limit. Polls wait, and get no task while there are too many changes, reads or sorted runs. Then the server's own tasks and timers pause too.

**Between namespaces.** Each has a line, and a pass takes up to 64 calls, one from each line in turn. A namespace is refused once 1,000 of its calls wait or the first has waited for a second. Who takes less than its part of the thread's time isn't held back by the rate of starts. Who has written more than all others together is refused at half of the usual shares for reads, memory and sorted runs, and at a sixth of them for changes on their way. That isn't so for what its workers answer. Besides, each has Temporal's own limits: 2,400 requests a second and 10 lists, with twice that at once.

**What the client sees.** `ResourceExhausted`, which SDKs try again. The cause is `SYSTEM_OVERLOADED` with the scope *system*, or with the scope *namespace* if that one's line is full. With too many searches it is `CONCURRENT_LIMIT`. Beyond Temporal's limits it is `RPS_LIMIT`. Calls for a group on the move wait at the door, up to 2,000 or 32 MB and 8 s. After that they are `Unavailable`.

**Groups on servers.** Each server with two more than the one with the fewest gives one away, one at a time. Only their number counts, not their load. Nothing decides by itself that a namespace gets its own group.

**Names.** A namespace's name goes to the group with the fewest. It stays in the directory for good, even if the namespace is deleted. Calls that name none go to the first group.

## What we rely on

S3's promises. The quotes are from AWS's documentation as a search showed it: the pages can't be opened from where this was written. The test column names checks in `persistence/objects/conformance.blood`, which run on the simulated bucket and on MinIO. `checks_bodies` is in `persistence/objects/s3.blood` and runs on MinIO only. None has run on S3.

| Promise | AWS says | Test |
|---|---|---|
| A read sees every write and delete that ended before it | ["strong read-after-write consistency for PUT and DELETE requests"](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html) | `reads see writes` |
| So does a list | the same page: a list reflects a write that is done | `reads see writes` |
| A read gives one write whole, never a mixture | "you will get either the old data or the new data, but never partial or corrupt data" | `one of many replaces` |
| `If-None-Match: *` creates only if there is none | [412 if there is one](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) | `only absent` |
| `If-Match` replaces only what is unchanged | 412 if the ETag is another, 404 if the object is gone | `only unchanged`, `conditions on what isn't there` |
| Of several at once, one succeeds | "The first write operation to finish succeeds". Others get 412, or 409 and may try again | `one of many creates`, `one of many replaces` |
| Another content has another ETag | [it "reflects changes only to the contents"](https://docs.aws.amazon.com/AmazonS3/latest/API/RESTCommonResponseHeaders.html) | `one ETag for each content` |
| Lists are in the order of the keys, from any key on | ["lexicographical order"](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html), for general purpose buckets | `lists`, `long lists` |
| Parts of an object can be read | not looked up | `ranges` |
| Many are deleted at once, and what isn't there counts as deleted | [up to 1,000, with a result for each](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html) | `many deletes` |
| An answer says the time | ["the date and time that Amazon S3 responded"](https://docs.aws.amazon.com/AmazonS3/latest/API/RESTCommonResponseHeaders.html) | `checks_bodies` |
| A body that isn't the signed one is refused | not looked up | `checks_bodies` |
| An object that was written stays | durability | none |

**Not promised, so we don't rely on it:** how long anything takes; that a request without an answer did nothing, or won't do something later; that a page of a list is full, or has any key; and a rate of requests. S3 takes at least 3,500 writes a second for a prefix, but [gets there step by step, with 503 until then](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html).

The simulated bucket (`persistence/objects/simulated.blood`) does what it may, but for taking long by itself: it refuses, loses requests and answers, does writes and deletes long after their sender gave up, gives short and empty pages, and deletes only some of many keys. MinIO hardly ever does. So `harness/bucket/drill.py` has a proxy before it.

## What must always hold

| Rule | Where it is kept | What tests it |
|---|---|---|
| Nothing is told before it is saved | `pass` in `commits.blood` | `tests/bucket_sim.blood`, `tests/groups_sim.blood`, the drill |
| What was told is there after any crash | the log's conditions, and seals | `persistence/records/store_sim.blood`, with planted mistakes such as `NoSeal`, `BlindLog`, `GapsIgnored` |
| A server that was replaced changes nothing and answers nothing | the seal, and `mark` | `NoSeal`, `AnswersUnmarked` |
| The newest record by a key counts | the order of sorted runs in the manifest | `OldRunWins`, `MergeKeepsOld`, `MergedIsNewest` |
| What is deleted doesn't come back | marks and floors, until no older record can be there | `DeletedComesBack`, `MergeForgetsDeleted`, `FloorsForgotten`, `EndForgotten` |
| Nothing goes that somebody still needs | manifest first, then deletes | `DeletesEarly`, `MergeDeletesEarly`, `SealSwept`, `LentDeleted`, `LentSwept` |
| A namespace is in one group | the directory, replaced only if unchanged | `BlindDirectory`, `TwoHomes`, `PartsEarly` |
| A request that is set aside has changed nothing | `Server.ahead` | `tests/reading_ahead.blood`, which the simulations of whole servers use |
| A store is never begun anew over what is there | `take`, `begin_directory` | `harness/bucket/damage.py`, tests in `directory.blood` |
| A group's troubles stay with it, but for a crash | a thread and a store for each | `harness/bucket/damage.py` |

`damage.py`, the drill and the tests with the tag `s3` need a bucket, so CI doesn't run them.

## Limits and settings

`Options` are in `persistence/records/store.blood`. Where the harness sets another value, it is in brackets.

| What | Value | Why |
|---|---|---|
| `memory_bytes` | 16 MB, or 1,024 cuts | A new server reads what isn't written out yet from the log. That is about this much, and more if writing out is slow |
| `log_writes` | 4 (2 to 4) | How many objects are on their way. More bring little |
| `most_unsaved_bytes` | 32 MB | Changes on their way. What is refused from which part of this and the next limits on is in `share` |
| `most_memory_bytes` | 64 MB | What isn't written out yet |
| `merge_bytes` | 64 MB (a sixteenth of the memory, 8 to 64) | A merge has this much of its result in memory. Two can go on at once |
| `most_runs` | 200 | Sorted runs of a table |
| `cache_bytes` | 256 MB (an argument) | For each group, not for the process |
| `most_read_bytes`, `most_misses` | 64 MB, 1,000 | For requests that wait for the bucket |
| `give_up` | 30 s | A store that gets no answer for so long begins again |
| `log_reads`, `seals` | 256, 16 | A takeover has so many log objects in memory, and reads 64 at once. It tries one seal, and then so many at once |
| `TIMEOUT_MS` | 10 s | For one request to S3 |
| `BLOCK_BYTES` | 16 KB | |
| `HELLO_EVERY`, `UNREACHABLE`, `SILENCE` | 0.4, 0.5 and 2 s | When a server counts as gone |
| `AFTER_LOSS`, `LONGEST_AFTER_LOSS` | 0.5 and 30 s | Before a server takes a lost group again |
| `LOOK_AGAIN` | 3 s | How often each server reads the directory |
| `PREPARE_TIME`, `LEAVE_TIME` | 5 s each | How long a planned move may take to get ready, and to leave |
| `MOST_HELD`, `MOST_HELD_BYTES`, `HOLD_TIME` | 2,000, 32 MB, 8 s | Calls at the door while a group moves |
| `MOST_SENT_ON` | 2 | How often a call goes on to another server |
| `CALLS_A_PASS`, `MOST_WAITING`, `LONGEST_WAIT_NS` | 64, 1,000, 1 s | The lines of namespaces |
| `Limits` | 2,400 requests and 10 lists a second, twice that at once | Temporal's |
| `MOST_SEARCHES`, `CATCH_UP_WAIT` | 200, 2 s | Searches that wait, and how long for visibility |
| `most_late_ns`, `most_wait_ns`, `most_call_bytes` | 400 ms, 1 s, 64 MB | When a server counts as late, for calls and for tasks, and bytes of calls in hand (`admission.blood`) |
| `LEAST_STARTS` | 2 a second | The rate of starts never falls below |
| `MOST_KEPT` | 32 MB | Decoded history of a namespace |
| `MAX_REQUEST` | 4 MB | gRPC's |
| `LASTS` | 10 minutes | How long the bucket's time counts once it was heard |
| `MOST_SLOTS` in the harness | 20 groups in a server | Blood has 254 threads for tasks, and each group needs at least 9 |

## Running it

The only program that has its state in a bucket is [harness/bucket/server.blood](../harness/bucket/server.blood). Its comment has its arguments and what it writes each second. Build it with `blood build harness/bucket/server.blood -o build/temporal-bucket-server`.

```sh
temporal-bucket-server PORT BUCKET[/PREFIX] none|standard|express CACHE_MB MOST_RUNS [MEMORY_MB] [GROUPS] [NAMESPACES]
temporal-bucket-server move BUCKET GROUP PORT     # a planned move to the server on PORT
temporal-bucket-server part BUCKET NAMESPACE      # a group of its own
```

- The third argument adds S3's latency to a bucket that is close by. At S3 itself it is `none`.
- The bucket's address and keys come from `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_REGION`.
- It listens on 127.0.0.1 only, so all servers of a bucket are on one machine. `TEMPORAL_BLOOD_ADDRESS` is for a proxy between them.
- Servers that share a bucket need the same number of groups and namespaces.
- `harness/bucket/drill.py` and `damage.py` do harm to running servers and check what clients were told. [harness/bucket/s3.md](../harness/bucket/s3.md) says how the conformance test would run on S3.

## Where it is weakest

- **A request that crashes the server** does so on each server that it comes to. The SDK sends it again and again. In the drill one such request ended a server 78 times in 46 seconds.
- **A crash takes the whole process**, with all of its groups.
- **All state machines are in memory**, closed ones until retention deletes them. So are the indexes and filters of all sorted runs.
- **A group is one thread.** A namespace can't have more than one core.
- **Each group writes its own log**, so many groups with a little to do cost as much as busy ones.
- **Damaged timers stop all later timers of their namespace**, and only a line on stderr says so.
- **Searches have filters and no index.**
- **A group can't open without each object that its start needs**, and there is no backup.
- **Memory is limited for the process, and caches for each group.** Nothing gives each group its part.

## What isn't there

- Servers on several machines, an option of the server's command line, metrics on a port, and a way to drain a server.
- A check or a repair of a bucket.
- Groups or splits by load, namespaces in several groups, and joining groups.
- A list of all namespaces: each group knows its own.
- Temporal's limit on how many polls of a namespace wait.
- More than one region.
- A run on S3 itself.
