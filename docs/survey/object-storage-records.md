# Temporal's state as records in a bucket

What we know about keeping all of a Temporal server's state natively in object storage: every change is a record in one log, and the log is laid out again for reading. It goes on from [the study](object-storage.md). We chose this design. The numbers for the other one, SQLite's file in the bucket, come from a server that we built, measured and removed. It is in the history of this repository before the commit that removed it.

Each statement below is one of these:

- **measured**: a running server or program did it.
- **simulated**: whole servers did it on a simulated bucket and clock, against the store in memory.
- **modeled**: `harness/bucket/records.py` or `cold.py` counted it. No bytes went to a bucket.
- **read**: it is in a source that we read ourselves.
- **reported**: we only saw it in summaries of a search. WarpStream's and turbopuffer's sites are blocked on this machine.
- **reasoned**: nothing has tested it.

## One write, four layouts

```
request -> server's memory -> one record group for everything that it changed
                                |
          log/<epoch>/<number>  | groups of many requests, one object
                                v
                 answers go out, once it is saved
                                |
                 written out later, and merged
      +-----------------+-------+---------+------------------+
      v                 v                 v                  v
  executions         history            tasks            visibility
  by run             by run and event   in order, by due  open runs, and closed
                                        time or number    ones by close time
```

Built so far: all four. Visibility has filters and counts for each block of records instead of columns and an index.

There is one bucket, and for each group of namespaces one log, one fence, one manifest and one garbage collection. Only the layouts for reading differ.

What can't follow it (reasoned): a change that concerns two units of ownership, such as a signal to another workflow or the start of a child, when another server has that one. It stays two writes with a task between them, as in Temporal. While one server has everything, the task that history gives to matching can be in the same write, and then no crash can leave one without the other. The recovery for that stays for the stores in memory and SQLite.

## The numbers

For a workflow with 10 activities in turn:

| | Records | SQLite's file in the bucket |
|---|---|---|
| Rows that change | 44 KB, measured | the same |
| Sent to the bucket, 10 workflows a second for 3 minutes, S3 Standard's latency | 65 to 67 KB, measured in five runs, as the model said | 642 KB, measured |
| The same without merging | 53 KB, measured before visibility was in it | |
| PUTs, the same load | 7.2 to 7.4, measured | 6.9, measured |
| GETs and bytes read, the same load | 0.3 and 28 KB, measured. All of it is merging | |
| How long one takes there, median and 99th percentile | 1.6 to 1.7 s and 2.1 to 3.2 s in six runs, measured | |
| Sent with a bucket close by, so that hardly any commits share an object | 75 KB in 28 PUTs, measured | 1,359 KB in 32 PUTs, measured |
| As fast as it goes, 20 at a time, a bucket close by | 135 workflows a second, 56 KB each, measured | 60 a second, 712 KB each, measured |
| Over an hour, with more merging | 82 KB, modeled | not measured |
| Of that in the background | 36 KB, modeled | 52 to 89 KB up to 115 MB, 273 KB at 1 GB |
| Start with a database of 115 MB, after a quiet time | | 0.2 s, measured |
| The same right after a load | | 9 s, measured |
| Start with 1.5 GB in 78 runs and some hundreds of schedules | 2.2, 2.6 and 2.7 s with S3 Standard's latency, 0.3 s with a bucket close by, measured | |
| Move a part of the work to another server | 0.5 to 0.8 s, measured | only the whole database |

At the same load records send about a ninth of the bytes. PUTs don't favor records: they depend on how many commits share an object, which is the same for both. Visibility is part of them.

**What the requests cost** (calculated from these and S3's prices, $0.005 for 1,000 PUTs): $37 for a million of these workflows at 10 a second, so some $3 for a million actions. A server that writes without a pause makes some 70 PUTs a second, whatever it does, and that is about $900 a month. More work makes objects larger and not more: at 100 small workflows a second, each took 0.7 PUTs, $3.60 a million. An idle server makes one PUT a minute.

**What a start waits for** (measured on a local MinIO, one run each):

| Database | How SQLite's file is opened | Right after a load | After 40 quiet seconds |
|---|---|---|---|
| 46 MB | `open_rw` | 17.9 s | 5.8 s |
| | `open_rw_trusted` | 13.8 s | 0.17 s |
| 115 MB | `open_rw` | 27.0 s | 22.1 s |
| | `open_rw_trusted` | 8.9 s | 0.18 s |
| 1 GB | `open_rw` | 540 s | 532 s |
| | `open_rw_trusted` | 0.26 s | 0.26 s |

The first call checks every page of the file, which grows with the database. The second doesn't. What stays is work that is done again: finished tasks are deleted only about every 30 seconds, and a new server does the rest again before its first answer. That grows with the load just before, not with the database. At 1 GB there was hardly anything to do again, probably because the server did so little there. Taking over from a busy server took 0.4 to 0.5 s at all three sizes. With records it isn't so: how far a queue is done goes along with every commit. What a start with records reads first are the indexes and all state machines, such as schedules, since these are always in memory. At first it read one machine after the other, and the start in the table above took 13 s.

**What happens when the data doesn't fit in memory** (measured, 20 workflows at a time with 10 activities each, a bucket on the same machine):

| Database | Memory for pages | Workflows a second | GETs a workflow | Sent for a workflow |
|---|---|---|---|---|
| 46 MB | 256 MB | 60 | 0.03 | 712 KB |
| 115 MB | 256 MB | 53 | 0.04 | 785 KB |
| 1 GB | 256 MB | 11 | 35 | 994 KB |
| 105 MB | 28 MB | 12.5 | 57 | 793 KB |

The last row shows that it is the memory and not the size. Every miss stops the whole server. That bucket is close by. At the 25 ms that S3 Standard takes at the median, 35 GETs in turn are about 0.9 s, so the server would do about one workflow a second (calculated).

**Bytes cost little at S3.** Sending data in is free, and 700 KB is some 8 ms of a PUT. What the difference buys is less to replay, less to merge, and far less traffic for a busy server: at 1,000 of these workflows a second, 82 MB/s against some 750 MB/s.

**Merging in the background leaves the usual times as they are.** Measured with 6,000 closed workflows, 8 MB of memory for blocks, S3 Standard's latency, and 10 clients that start, signal and update workflows. Median and 99th percentile in ms, two rounds:

| | Start | Update | Cold histories | Runs at the end |
|---|---|---|---|---|
| merging, no cold reads | 52 / 222 and 54 / 176 | 136 / 364 and 137 / 280 | | 27 |
| no merging, no cold reads | 56 / 176 and 56 / 189 | 144 / 333 and 136 / 302 | | 201 |
| merging, 50 cold histories a second | 58 / 193 and 61 / 237 | 143 / 386 and 154 / 592 | 112 / 317 and 115 / 479 | 27 |
| no merging, 50 cold histories a second | 58 / 165 and 62 / 223 | 136 / 315 and 147 / 301 | 126 / 280 and 129 / 301 | 201 |

The medians are about the same. The 99th percentiles are higher with merging in most pairs, but the rounds differ from each other by as much. Two rounds don't settle it.

**Memory hardly grows with closed history.** Measured with 16 MB for blocks, 1,000 runs kept at hand, 50 workflows at a time and a bucket close by, one run of 9 minutes:

| Closed workflows | Bytes in runs | Server's memory |
|---|---|---|
| 12,600 | 97 MB | 114 MB |
| 48,300 | 349 MB | 171 MB |
| 71,700 | 524 MB | 200 MB |
| 105,100 | 771 MB | 198 MB, 279 MB at most |

- A server that keeps everything in memory takes 12.4 GB for 49,000 of them.
- With a part of the memory for each thread, as the C library has it by itself, it was 456 MB at 95,000. See "Tasks that wait for a worker" below.
- At first it was 1,020 MB for 43,600. Blood doesn't use small blocks again that another thread has freed, as long as others beside them are in use ([BLOOD_BUGS.md](../BLOOD_BUGS.md#12-small-blocks-that-another-thread-frees-arent-used-again)). The server's thread made the records and the tasks that write to the bucket freed them. Now the server's thread frees them itself, and blocks and changes for the log stay as the bytes that they are in the bucket.

## Temporal's own load generator

[omes](https://github.com/temporalio/omes) with its Go worker, which is on Temporal's own SDK, against a server with S3 Standard's latency and 64 MB for blocks, on a bucket that already had 1.4 GB. omes checks each result, and at the end that visibility has every workflow and that none failed. One run each. `throughput_stress` mixes activities, children, signals, queries, updates, timers and continued runs, 14 workflows in an iteration, 20 iterations at a time:

| The worker's pollers | Store | Iterations | In | One takes about |
|---|---|---|---|---|
| the SDK's default | in memory | 360 | 184 s | 10 s |
| the SDK's default | the bucket | 160 | 661 s | 83 s |
| Temporal's autoscaling, up to 100 of each kind | the bucket | 96 | 139 s | 29 s |
| 40 of each kind | the bucket | 140 | 130 s | 19 s |

- **All passed**, also with no state of open runs kept in memory between requests. No read was forgotten, in some 6,400 workflows.
- **A worker needs more pollers with a store that is far away.** A poll gives its task only once the start is saved, so a poller gets some 8 tasks a second (calculated). The server isn't what waits: with the default it used a third of a core. One iteration alone takes 15 s, and 11 s in memory.

**How much one server carries.** With 150 iterations at a time and 200 pollers of each kind, on a machine with 4 cores that also runs the worker, omes and the bucket:

| Store | Workflows a second | CPU for each | PUTs | GETs | Sent |
|---|---|---|---|---|---|
| in memory | 91 | 11 ms | | | |
| the bucket, with 2.4 GB in it | 58 | 19 ms | 1.2 | 1.3 | 145 KB |
| the bucket, empty at first | 64 | 16 ms | 1.1 | 0.5 | 173 KB |

- At first it was 32 a second and 36 ms, and 64 ms with 20 iterations at a time. A profile showed why: the server read far more than it used. Each waiting update had its run's history read again in every pass. Each timeout of a run that has closed read both ends of its history. Each touch of a run read how all its updates ever ended. A query read the whole history, and so did every poll that couldn't even take the query. And machines counted for the limit of runs in memory, so with many schedules all other runs were thrown out in each pass.
- Now a server keeps the first and the last events of open runs, up to 32 MB, and the rest of these reads are gone. The simulations run with and without runs in memory.
- One thread serves everything, here as in memory. It is the limit in the end.

**Does a poll have to wait for its write?** Temporal's own server waits: it saves the start of a workflow task or an activity before the worker gets it ([for workflow tasks](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordworkflowtaskstarted/api.go), [for activities](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/recordactivitytaskstarted/api.go)). The exception are speculative workflow tasks, whose start stays in memory. What it promises allows less (reasoned):

- *An activity has to wait.* Temporal [documents](https://docs.temporal.io/encyclopedia/retry-policies#maximum-attempts) that at most one attempt means at most once. If a server gave the task out and forgot that in a crash, the next one would give it out again. Activities with more attempts could go without, but then a crash can have two attempts run at once and count as one.
- *A workflow task needn't.* If its start is lost, the task is given out again, and the answer to the first is refused, as it names another start. That is as if the task had timed out. But all that is in the history that the worker gets has to be saved. Or a worker could act on a signal that, after a crash, nobody has sent.
- *What it would bring*: a workflow task that waited for a poller for a while would go out at once. One that was just scheduled gains little, as it waits for the write before in any case. Most of the delay above is for lack of pollers, so the setting comes first. Not built.

Also:

- These passed too: `ebb_and_flow` with a backlog of up to 2,000 (8,600 activities at least), `out_of_order_signals`, `workflow_with_many_timers`, `workflow_with_single_noop_activity`, `scheduler_stress`, and `state_transitions_steady` with 100 workflows a second for 2 minutes. `workflow_with_many_actions` passes with one iteration at a time. With more it gives different workflows children with the same ID, and fails in memory as well.
- Nexus was left out, as our server has it with no store. In the tables above every workflow starts the usual way. omes starts half of them with an update (`ExecuteMultiOperation`), which our server couldn't do then. It can now, and `throughput_stress` as it is passes in memory and on the bucket: with 40 pollers and 20 iterations at a time, 120 in 61 s and 100 in 92 s. With no state of runs in memory and 1 MB for blocks it still passes, 100 in 113 s.

## A read that isn't in memory

One task serves everything, so a read that waits for the bucket stops everyone. With SQLite's file this is measured above. With records our own code does the read. `Records` (`pkg/temporal/server/persistence/records`) never waits: a read that needs a block it doesn't have fails, and the block is asked for. `serve_grpc` sets such a request aside, serves the others, and does it again once the block is there.

**It works.** The first request that could be set aside was `GetWorkflowExecutionHistory`. Measured with 6,000 closed workflows of 10 activities, 8 MB of memory for blocks, S3 Standard's latency, and 10 clients that start, signal and update workflows. Their times are the median and the 99th percentile in ms, over 25 seconds, two rounds:

| Cold histories asked for | A miss | Start | Update | Workflows done | Histories a second |
|---|---|---|---|---|---|
| none (12 runs) | | 59 to 66 / 167 to 266 | 147 to 162 / 307 to 380 | 659 to 720 | |
| 10 a second | is set aside | 62 / 187 and 63 / 191 | 157 / 322 and 161 / 359 | 683 and 652 | 11 |
| 10 a second | stops the server | 69 / 206 and 70 / 185 | 197 / 507 and 203 / 415 | 547 and 543 | 11 |
| 50 a second | is set aside | 61 / 224 and 64 / 196 | 158 / 390 and 152 / 364 | 654 and 665 | 51 |
| 50 a second | stops the server | 663 / 821 and 688 / 854 | 1,798 / 2,058 and 1,754 / 2,039 | 73 and 72 | 29 |
| as many as 100 readers can | is set aside | 73 / 180 and 73 / 227 | 181 / 445 and 161 / 395 | 559 and 590 | 737 and 731 |

- Set aside, the others' times stay within the spread between runs, at 50 cold histories a second. At more than 700 a second the server is busy and they take about a fifth longer. A history takes about 100 ms: the read, and the wait for the log that every answer has.
- If the server waits instead, it does about 29 histories a second and no more, and everyone else waits with them.

The history of closed runs came from the bucket here, and everything else was in memory.

**Requests that write read first.** Doing a request again from the start is only right if it has changed nothing before it misses. So every request has two parts. The first asks for all that it may need and may miss. The second works on what is there: its calls to the store can't fail with a miss, and the compiler refuses code that lets one through. If the first part forgot something, the call fails with `Unavailable`, which SDKs try again, and the server notes it. In tests that is a failure. It never happened in the loads above, but the tests for a real server found two such calls: a workflow task that goes to another worker than the one that keeps the workflow, and a look at a schedule whose workflows aren't in memory. Both are fixed, and what the tests tell of real servers runs on records in every test run now.

- What a request saw before it was set aside is old when it is done again, so it checks everything again. A planted mistake that keeps the first look is found.
- A poll looks for a task and reads its run before it takes the task. So queries to closed workflows and workers that don't keep the run miss before anything has changed.
- Timers and the tasks between a workflow's parts do the same. One that misses waits, and the others go on.
- The state of runs leaves memory, open ones too. In the simulation it leaves at random moments.

**What is simulated.** Whole servers on a simulated bucket that is slow, loses answers and stops, with servers that crash and take over: 3,000 worlds, each compared with the store in memory. The simulations of child workflows, state machines, worker versions, deletions, activities without a workflow and batch operations run on records too, at least 60 worlds each. All 47 scenarios of the conformance tests end the same as in memory.

**Limits.** When memory can't be written out as fast as it fills, at four times its normal size, requests that write get `ResourceExhausted`, which SDKs try again. The same goes for more than 1,000 requests that wait for a read.

## Piece by piece

**The log.** Numbered objects, each created only if there is none by its number, several on their way at once. As in SlateDB. *Proven* by simulation of the disk that we removed, whose log doesn't care what is in an object, with ten planted mistakes. The same simulation now runs with records, with twelve planted mistakes: 40,000 worlds pass. An earlier sweep found a read that never ended: what it had missed first was let go before it was done, so with little memory its blocks pushed each other out. Now a request keeps what it has missed until it is answered.

**Tickets.** The server goes on from what isn't saved, and every answer waits for its commit. *Proven* in `serve_grpc` and in a simulation of whole servers. Measured over 40 seconds, two runs each, one activity, S3 Standard's latency, 4 objects of the log on their way at once:

| Workflows at once | Polls | Workflows a second | Median | PUTs a workflow | PUTs a second |
|---|---|---|---|---|---|
| 20 | 5 | 18 | 1.1 s | 3.8 | 66 |
| 20 | 10 | 32 | 0.61 s | 2.1 | 68 |
| 20 | 20 | 55 | 0.35 s | 1.2 | 66 |
| 20 | 40 | 65 | 0.30 s | 1.0 | 67 |
| 20 | 80 | 65 | 0.30 s | 1.0 | 65 |
| 100 | 100 | 120 | 0.81 s | 0.5 | 62 |

The log writes as fast as it may, some 66 objects a second, whatever the polls do. More polls bring more work into each object, so answers to several polls do share a write. Beyond as many polls as workflows at once nothing is gained. 16 objects at once instead of 4 brought 10% more workflows in the last row and a third more PUTs for each. The worker has to send enough answers at once too: with at most 10, ours got no further than about 145 tasks a second.

**Fencing and takeover.** Seals at the end of the old log, then a manifest replaced by compare-and-set. As in SlateDB, except for the row of seals and for seals that are kept. *Proven* by simulation and by takeovers on MinIO.

**Reads need no write of their own** (read). Temporal answers `DescribeWorkflowExecution`, histories and queries from the host's cache. It checks that it still has the shard only when a task token's clock is ahead ([consistency_checker.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/consistency_checker.go)). So a host that has lost its shard without knowing can give an old answer. An answer still waits until what it shows is saved. Tasks for workers always need the write.

**Memory not yet in runs.** The newest rows, by key. Written out at 16 MB, *and* it should be after some hundred objects of the log: after a takeover, 16 MB of log take 0.1 s in 50 objects and 3.4 s in 2,000 (modeled). Overwrites and deletes meet here: state is 25 KB in the log and 1.4 KB when it is written out.

**The cache.** State of open runs, indexes, filters and recently read blocks. Indexes and filters are 21 MB for 1 million closed workflows and 2.1 GB for 100 million (modeled), so at that size they have to be cached in parts. With them in memory a run is one round of 2 GETs, 35 ms at the median on Standard. Without, two rounds and about 115 ms. A miss doesn't stop the server: see above.

**Compaction.** Four runs of a size become one, as in SlateDB's and Husky's size tiers. For queues it is sixteen, see below. Modeled: 1.8 times the log's bytes in all, 0.01 PUTs a workflow. Blood merges runs at 3 to 4 GB/s in memory on one core, 1.1 GB/s with a checksum (measured), so the network is the limit. At an assumed 100 MB/s one compactor keeps up with some 1,600 such workflows a second. It runs in the same process. A run can be larger than the memory. A merge writes it in parts of 64 MB and has only one of them in memory, and the next manifest names all of them at once. A merge of more than 64 MB can take long, so it goes on beside the smaller ones. Only runs of a quarter of that or more wait for it. For history, merging once makes the background write a quarter less and leaves less garbage, but it leaves up to 11 runs instead of 9. With filters in memory that costs a read nothing, so merging once is the better choice.

**Tasks and tombstones.** The known weak spot of sorted runs, and not one here. How far a queue is done is one small record that goes with the commit that has the work, and everything before it is gone. So no task leaves a tombstone, and a server that starts does nothing again that is saved. *Simulated*: at the end of each world of whole servers another one looks, and finds nothing left to do. By itself such a record never causes a commit. At first it did, and a new server that went through 200 timeouts of workflows long closed made as many PUTs.

A new server takes a queue's position from that same record. If it took an older one, and its clock were behind, it could write a timer where nobody looks any more. *Simulated*, with that mistake planted.

Tasks that live long do cost. Timers aren't merged until sixteen runs are of a size, and a run goes without being read once all in it is done. Measured in virtual time, with 21 timers for each workflow that are due an hour later, 10 workflows a second for 3 hours:

| How many runs become one | Sent for a workflow's timers | Runs at most |
|---|---|---|
| 16 | 8.2 KB | 23 |
| 4, as other tables | 10.6 KB | 13 |

Pieces by due time, each merged once just before it is due, would take 6.9 KB (modeled), but 100 runs at once and a longer manifest. That isn't worth it.

What isn't solved: a timeout of a workflow that has closed still needs the workflow's state, only to see that. If that isn't in memory, it is a read of the bucket. Measured: a server took over from one that had just done 145 workflows a second. In its first 10 seconds it read 208 MB in 1,742 GETs, most of it probably for that. The others don't wait for these reads.

**Tasks that wait for a worker.** A partition of a task queue has up to 1,000 tasks of each priority in memory, and of each version that tasks must have. It reads the next ones once half of them are gone, and the rest stay in the bucket. Temporal does the same with its database ([pri_task_reader.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/matching/pri_task_reader.go)). A new server reads nothing of them when it starts. *Simulated*: with one, two or five in memory, each poll gets the oldest task of the lowest level that it may have, over restarts too. Four planted mistakes are found.

Before that, all of them were in memory. Measured with workflows that are started and that no worker takes, and a server that may take 500 MB, on a bucket close by:

| | Workflows that wait | What happened then | A new server with the same memory |
|---|---|---|---|
| All tasks in memory | 220,000 | it was killed | was killed too, while it read them |
| A window of tasks | 240,000 | it was killed | 107 MB, answers after 2 s |
| The same, and one part of the memory for all threads | 1,010,000 | it was killed in a merge | 107 MB |
| The same, and it keeps to its limit | 1,720,000 | it takes no new ones, and goes on with the rest | 116 MB, answers within a second |
| The same, and large runs are merged in parts | 2,020,000 | nothing: the measurement ended, with the server at 353 MB and 478 at most | 95 MB, answers after 2 s |

- **Most of the memory was waste.** The C library gives each thread its own part of the memory, and what one thread takes and another gives back isn't used again for long. With one part for all (`mallopt`), a server with 120,000 waiting workflows takes 127 MB instead of 306. The bucket server sets this itself.
- **A server can be told how much memory it may take.** It then merges less at once, and from four fifths of that on it refuses new workflows and activities with `ResourceExhausted`, which SDKs try again. Signals, answers and timers go on. Temporal has nothing like it.
- Starts stay at 4,000 to 5,500 a second all the way.
- A count of all 1.7 million open workflows takes 2.5 s. Blocks of open runs have no counts.

**What queues leave behind.** How far each queue is done is in the manifest, some 40 bytes for each. A worker has a queue of its own for as long as it runs, so a million workers that start one after the other would leave 40 MB (calculated), written again with every new manifest. So it goes from there once no run can have a task of that queue, which the filters in memory say. *Simulated*: of 3,000 queues with one task each, fewer than 1,000 are left at the end. Before, it was all of them.

**Garbage.** Objects go once no manifest names them and the new manifest is known to be there. *Proven* for the disk that we removed. Between 0 and 2% before retention sets in, then 20 to 49%, or 12 to 20% with history merged once (modeled).

**Deleting a run.** Each of its records gets a mark that hides the older one until merging drops both. That takes a read of its history first, for the keys. A reset leaves a record of its branch, so that a deletion knows which other runs read the same history, and leaves them their part. *Simulated*, with the same tests as the other stores, and no record is left in the end. What it costs isn't measured. Once half of a table's records are such marks, all of it is merged into one run, and nothing of what was deleted is left. *Simulated*: 1,500 records written again and again, and then nearly all deleted. Before that rule, 327 KB stayed for 5 KB that were still there. Retention could delete a run with one mark for its whole history.

**Visibility.** Its records come with history's commit, so it costs no write of its own. Open runs are one table and closed ones another, the last closed first. Each block of closed runs says which types, statuses, IDs and attributes are in it, as a filter, and how many runs of each status it has. A search leaves out blocks that can't have what it wants, reads up to 512 others at once, and doesn't read those that it only has to count. Two tasks beside the server's make searches, so one that takes long stops nobody.

Measured on 1 million closed runs, 179 MB, after a start with nothing in memory. Three tries each, in ms:

| Query | A bucket close by | S3 Standard's latency |
|---|---|---|
| The newest 100 | 237, 19, 27 | 754, 59, 36 |
| The newest 100 that failed, one in 1,000 | 99, 66, 69 | 179, 112, 107 |
| 100 that closed in one hour, long ago | 9, 7, 4 | 48, 19, 46 |
| One of 100,000 customers, 15 runs | 84, 74, 73 | 208, 216, 132 |
| A count of all, by status | 62, 62, 60 | 92, 151, 94 |
| A count of those that failed | 62, 62, 63 | 126, 86, 72 |

The server never took more than 82 MB for this.

- What these take grows with the number of blocks, and all filters are in memory: 7.6 MB for the million before blocks had counts. At 100 million that is too much, so they would have to be read in parts, or there would be an inverted index, as turbopuffer has (reported).
- A search that no filter helps reads everything: `STARTS_WITH`, `!=`, times other than the close time, and counts of anything but the status. Before blocks had counts, counting the million took 1.6 to 1.8 s, and 3.3 to 4.4 s with S3 Standard's latency. That is what these still take, one million at a time. Columns would make them faster, since only one or two would be read. Not built.
- *Simulated*: random conditions, joined with `AND`, `OR` and `NOT`, find the same as a look at every record, with little memory, deleted runs and merging. Three planted mistakes are found. The first try at counts was wrong when a block began with a deleted run, and this test found that.
- A run that closes during a search is found once. At first a count of more than 1,000 open runs could count it twice.
- As in Temporal, pages aren't a snapshot: a run that closes between two calls can be on both pages.
- A record that can't be read back from visibility could be built again from history. There is no such repair.

**Backpressure.** A server that took more than it could do did less than before, and didn't recover. Measured with one core, 500 MB, S3 Standard's latency, workflows of 10 activities, a worker on Temporal's Rust SDK, and calls that come whether or not the earlier ones are over. One run each:

| Offered | Done a second, before | Now | Refused a second |
|---|---|---|---|
| 100 a second | 89 | 92 | 0 |
| 250 for a minute | 3 | 111 | 560 |
| then 100 for a minute | 0 | 122 | 71 |
| 600 for a minute | 2 | 121 | 1,924 |
| then 100 for a minute | 0 | 113 | 180 |
| 90 for 130 seconds, and the bucket takes ten times as long for 30 of them | 27 | 83 | 38 |
| 90 for two minutes, and after 40 seconds the server is killed and another starts with nothing in memory | 17 | 89 | 0 |

Before, most of the work wasn't done four minutes after the load had ended, in each of these. Now all that was taken is done two seconds after the end. A refusal takes 3 to 4 ms in the middle, and a start that is taken 70 to 80, with a 99th percentile of 250. The memory stays under 240 MB. Each refused call is made again up to three times, as the SDK does it.

Most of this was no lack of limits but mistakes that only show with a backlog:

- **Everyone who waits was asked again.** In each pass the server looked at each run that a client waits for. That was 56% of its time, and another 16% went to forgetting those runs. Now it looks once someone has written to the run.
- **All polls waited for the first task.** If its run had to be read, no other task of the queue went out. So tasks of runs that aren't in memory went out one at a time. Now such a task is set aside, and the polls go on (`cold_tasks.blood`).
- **Each commit woke every task that reads.** With 64 of them that was 39% of the CPU.

With the first of these alone it did up to 140 workflows a second instead of 90. With 250 offered it still fell to 34, and then to 9 with 100.

What lets requests in is in one place (`admission.blood`). Each resource has a limit: memory, changes on their way, reads, runs that aren't merged, bytes of calls, how late the server is, and its CPU. Each class of requests is let in up to a share of each.

- **The order:** searches, then reads, then new workflows and activities, then signals and updates, then answers of workers. Temporal's order is another ([quotas.go](https://github.com/temporalio/temporal/blob/v1.33.0/service/frontend/configs/quotas.go), read): there starts, signals and answers are equal, and polls give way first.
- **Polls are never refused.** The Rust and the Go SDK then halve the number of their polls (read). They wait, and get no tasks while bytes are short. When the CPU is, they do get them, since that is how the work that was let in ends.
- **By the headers alone.** The body isn't read, and a refusal doesn't wait for a commit. At first it did, and each pass with only refusals wrote an object.
- **Not by TCP.** WarpStream has clients wait by not reading from them (reported). SDKs have all calls of a worker on one connection, so that would stop its answers too.
- **Starts have a rate.** What a start costs comes later. With a limit that is either on or off, 2,500 workflows too many came in before it took effect, and it did 50 a second for the next 20 seconds. The rate falls by a tenth every quarter of a second while the server has too much to do, and rises by a 25th while it hasn't. Temporal's limit on its database does the same every 10 seconds (read).
- **Memory stops only what is new.** What a program has taken it doesn't give back, so whatever that stops would stay stopped. A server that runs out starts again within seconds, and has all that it told anyone.
- **How a small cache shows:** blocks read again soon after they left. While 300 workflows a second came that weren't refused, it was 9 of 10. By itself that is no reason to refuse: with runs that are used once in a while it is so at any load. The reads that wait are.

*Simulated*: whole servers that are short of something at random. What they refuse is asked again, nothing that was answered is lost, and every workflow ends. A planted mistake, a task that stays aside, is found.

Signals to 20,000 open workflows at random, with a cache of 8 MB for some 24 MB that they need:

| Offered | Taken a second, before | Now |
|---|---|---|
| 100 | 99 | 92 |
| 400 | 394 | 367 |
| 800 | 792 | 657 |

Here the server now takes fewer. Before, the workers got next to nothing to do, as each of these tasks waited for the one before it. Now both go on, and share the reads. With the first limit for reads, half of the cache, it was only 288 of 800. So reads have a limit of their own, 64 MB. Tasks get half of that, and signals may have the rest. Each signal still costs some 200 KB from the bucket, 12 blocks: its workflow has a part in many runs.

The same loop serves a server in memory, and it broke down there too. With 500 workflows a second for 20 seconds it did 18 a second, and then 3 at 200 a second. Now it is 118 and then 230, with the worker as the limit.

**When S3 is slow.** Passes that wait for a free write share the next object, so there are fewer and larger ones. *Proven* in the simulation with outages: after 30 seconds without an answer the server starts again.

## Many namespaces, many servers

A namespace belongs to a group. A group has a log, a manifest, memory and runs of its own, at its own place in the bucket (`g3/`), and one server at a time has it. A server has several, each on a thread, behind one door for all connections. Nothing but the bucket keeps any of this.

*Simulated*: three servers with everything but the sockets, `tests/groups_sim.blood`. Groups move, as planned and because servers die; servers are paused until others take them for gone, and then go on; namespaces get groups of their own; the bucket loses answers. Nothing that anyone was told was undone in 350 such worlds, and every workflow ended as on one server in memory. Eleven planted mistakes are found, such as an old owner that still writes, an object deleted too early and a namespace in two groups.

Two real mistakes came out of that. A server that was late could find the number free where a seal had been tidied away, and told clients of changes that nobody else would ever see. And a namespace could be lent without what was still in memory, if the bucket was away at that moment.

The times below are of two server processes on one machine, MinIO with S3 Standard's latency added, one or two runs each, and our own load generator, not Temporal's.

**Who has which group.** One object, `all/directory`, replaced by compare-and-set: servers, groups with their owner and the next one, and the group of each namespace's name. So no two groups have a namespace of the same name. Every server takes its part by the same rule, and no one leads. It decides nothing about safety: that is the epoch in the group's manifest. A server with an old directory only loses time.

**Any server takes any call.** One that isn't for its own groups goes on to the owner, over one connection between each two servers. The owner sends it on once more if it has just let go of the group, and then it is refused, so nothing goes in circles. At 100 workflows a second for each of two groups, the clients used the wrong server for all calls, and then the right one: 46% of a core for each server instead of 39%, and no difference in a start's median time. At 300 it was 75 to 78% instead of 67%, and 94 ms instead of 75.

**A group moves.** While it does, the doors hold its calls: 2,000 at most, 32 MB, 8 seconds. What workers say about finished work is the last to be refused.

| At 200 workflows a second in two groups | No start was answered for | Calls that failed |
|---|---|---|
| Planned move, with its counter-move, five runs | 0.5 to 0.8 s | none |
| The owner is killed, four runs | 1.3 to 1.7 s | 3 to 15, in the first 0.15 s |
| The same without any move, as a measure | 0.2 s | none |

A planned move is short because the next owner has read the indexes ahead and the last one has written its memory out. What is left is a few requests one after the other. After a kill, half a second goes by until a server to which nobody can connect counts as gone. One that is silent but not closed, such as a machine without power, counts as gone after 2 seconds. That wasn't measured.

**A namespace gets a group of its own** without a copy. The old store writes its memory out, and its next manifest says that it lends the namespace, with the runs that have any of it. The new store begins with a manifest that names the same objects and a range of keys that it sees of each. Its first merges write what it needs into runs of its own. Only the store that wrote an object deletes it, once neither manifest names it, and it finds that out by reading the other one. So there is no count to keep, and nothing that two servers would have to agree on. If the namespace is deleted meanwhile, its store lets go of the runs at once.

*Simulated* in 4,200 worlds, half of them with a namespace that is lent: servers of both stores die at any request, and eight planted mistakes are found. *Measured* with four namespaces in two groups, two runs: no call failed, the namespace paused for 2.0 s and its neighbor for 1.5 and 1.7.

**What a group costs at rest.** None at all in the bucket: no PUT in half a minute. A worker that waits for tasks makes it one a minute, $0.22 a month. Each server reads the directory every 3 seconds, $0.35 a month. One group takes 2.6% of a core at rest, 16 take 8.1%, and each new one less than 1 MB. Most of that is the door, which looks for answers every 5 ms.

**What it costs in use** (PUTs measured with three activities for each workflow, prices calculated):

| Workflows a second in a group | PUTs a second | for each workflow | a month without a pause |
|---|---|---|---|
| 1 | 10.5 | 10.5 | $137 |
| 10 | 66 | 6.6 | $860 |
| 100 | 74 | 0.74 | $960 |
| 300 | 80 | 0.27 | $1,040 |

So many quiet groups are cheap, many medium ones are dear, and a busy one costs hardly more than a medium one. For namespaces with one workflow a minute each (calculated):

| Namespaces | Each in a group of its own | All in one group |
|---|---|---|
| 1 | $2.30 | $2.30 |
| 10 | $23 | $23 |
| 100 | $230 | some $200 |
| 1,000 | $2,300 | some $880 |

That is the reason for groups of many namespaces, and for splitting one off only when it is busy. Groups that share a server could also share the objects of its log, as WarpStream's agents do (reported), and then a server would never make more than some 80 PUTs a second. We leave that: to move one group, its next owner would have to read the log of all, and a server could only lose all groups together.

**Two servers do more than one.** With two groups and more work than it can do, one server on one core did 352 to 448 workflows a second, at 97% of it. Two did 552 to 590. They weren't at their limit, at 67 to 83% of a core each: the load generator and the bucket used what was left of the machine.

**Small groups cost more of a core too.** One server did 120 workflows a second in twelve groups at 84%, and 200 in two at 68%. Less goes into each pass and each object.

**A slow part of the bucket stays with its group.** With ten times the latency for one of three, a start there took 517 ms, and 62 in the others, as before. But one thread that crashes takes the whole process with it, and all groups move. Blood has no way to contain that, other than a process for each group.

**Threads are the limit for groups in one server.** Blood has 254 for tasks, and a group wants 56: 48 to read. They get fewer the more groups there are, and a server takes twenty at most. Beyond that, reading would have to be one pool for all groups.

**Memory is the process's.** Each group looks at all of it and refuses new workflows when it is nearly used up, whichever group has used it. So a busy group can have others refused. Shares for each group aren't built.

**Deleting what is over costs little.** With a retention of 20 seconds, 100 workflows were deleted in each second while 100 others ran: 1% more PUTs, as they share objects, 5% more bytes, and a third more reads for merging. After 9,000 workflows the bucket had 12 MB instead of 46. On an idle server 2,000 deletions took some 500 PUTs.

**What isn't built.**

- A namespace that is too large for one core. Keys would need a hash of the workflow ID before the rest, and a lent run already has a range of keys, so a half of a namespace could be lent as a whole one is. Queues and the list of workflows would then be in several places.
- Load decides nothing. Servers even out the number of groups, and someone has to say which namespace gets its own.
- Joining two groups, and removing one that is empty.
- A list of all namespaces: each group only knows its own. A deleted one keeps its name in the directory.
- A limit on how many polls of a namespace wait, which Temporal has.

## When things go wrong

The simulations only find what we thought of. So `harness/bucket/drill.py` runs real servers while it does harm, and a checker in Rust, which shares no code with the server, writes down every answer that clients get. Afterwards it compares those with the histories and lists.

*Measured* on one machine with MinIO, in 45 minutes with two servers: 1,692,559 answers and 711 faults, of 16 kinds and often two at once. No promise was broken. The faults were kills, stops, too little memory, clocks that are wrong by minutes or hours, servers that can't reach each other, groups that move, and a bucket that is cut off, silent, busy, full, late or slow, loses answers, or sends half of one or a wrong byte. Once nobody had an answer for 10.1 seconds. We don't know why yet.

The checker finds servers that lie. Of six planted mistakes it found five, such as an answer before its write. The sixth only has a server do again what was done, which no client can see.

What the drills broke, and what we changed:

- **One wrong byte on its way** made a server give up its store. Now it reads again.
- **A clock that was wrong for a moment** made timers late by as much, since they were set by it. The bucket says the time with each answer. When the machine's clock jumps, that counts.
- **A group without its manifest** began as an empty one, and its first cleaning would have deleted all that was left. Now it refuses. So does a server whose bucket has groups and no directory.
- **Deleting one object after the other** kept the memory from being written out. It is a job beside the others now, for a thousand objects at once. We hadn't seen it, as our added latency had left deletes out.
- **A server that starts while the bucket has troubles** ended at once. It tries for half a minute.

**What is damaged in the bucket stays with those who need it.** `damage.py` gives each kind of object a wrong byte, cuts it short or removes it. *Measured*: no read gave anything wrong, each failure named its object, and the other group noticed nothing. A damaged block in a large run fails the reads that need it. Without its manifest, the part of the log that is still needed, or a run that a start reads, a group doesn't open. Nothing repairs that yet, and there is no backup.

**One namespace can't keep another from working.** Calls wait in a line for each, and a pass takes as many from each. When there is too much to do, only those are refused that take more than their part. Temporal's limits are there too: 2,400 requests and 10 lists a second. *Measured* with 30 new workflows a second in one namespace, and the same core for everything:

| What the other namespace does | New workflows let in | p99 of a start |
|---|---|---|
| Nothing | all | 193 ms |
| 600 new workflows a second, before | 12 of 30 | 292 ms |
| The same, now | all | 240 ms |
| 17,000 signals a second, before | 1 of 30 | 1,464 ms |
| The same, now | all | 469 ms, or 337 with a second core |

**Many open runs cost little.** *Measured* with S3 Standard's latency: after 200,000 workflows that stay open, a server starts in 0.8 to 0.9 seconds and takes some 60 MB. Nobody worked on them, and they had no timers.

## What we take, and what we leave

| | Take | Leave |
|---|---|---|
| WarpStream (reported) | One file for everything on a host. Order decided when it is committed. Compaction later | Its metadata store, which isn't object storage. Our order comes from the object's number, so one server writes a log. Agents that can each serve anything: a workflow needs one owner |
| turbopuffer (reported) | A query reads the index and what isn't in it yet. Inverted indexes | One commit a second for a namespace. An object of the log each time |
| Husky (read) | Columns, skipping by smallest and largest, buckets of time, waiting until a merge pays | FoundationDB for metadata |
| SlateDB (read) | Numbered log, epoch in a manifest, tiers, a bound on runs | One key space for all. Tombstones for queues |

Two of WarpStream's ideas would lower our latency and are untried: sending a slow request again early, which is safe here because a log object can only be created once, and writing to a majority of Express zones.

## What it costs to build

- **More code.** SQLite gives transactions, indexes and queries. Records need a memory table, four layouts, merging, a cache with misses set aside, and a query planner for visibility.
- **More risk.** Every one of these can lose or resurrect a row. Against that stand the stores in memory and SQLite, which every test can be compared with.

## What is missing

- Nothing here ran against S3 itself. All times come from MinIO on the same machine, most of them with S3's latency added.
- Only the server in `harness/bucket` has its state in a bucket. The command line has no option for it.
- All schedules, and all state machines that are open, are in memory all the time.

## Verdict so far

Records are the better fit, for reasons that don't depend on the exact factor: work that can move in parts, history that is written once and hardly touched again, and a start that has nothing to do again. SQLite's file starts as fast once it isn't checked page by page. SQLite's file in the bucket was much less code. For a small server with one database it is good enough. It needs memory for all pages in use, though: at 1 GB with 256 MB for them it does a fifth of the work.

With records such a read stops nobody.

## Sources

Read: SlateDB's [manifest](https://github.com/slatedb/slatedb/blob/main/rfcs/0001-manifest.md) and [compaction](https://github.com/slatedb/slatedb/blob/main/rfcs/0002-compaction.md) notes, Datadog on [Husky's compaction](https://www.datadoghq.com/blog/engineering/husky-storage-compaction/), and Temporal v1.33.0. Seen only as search summaries: WarpStream's [write path](https://docs.warpstream.com/warpstream/overview/architecture/write-path) and [delayed sequencing](https://www.warpstream.com/blog/the-art-of-being-lazy-log-lower-latency-and-higher-availability-with-delayed-sequencing), and turbopuffer's [architecture](https://turbopuffer.com/docs/architecture). The summaries didn't confirm WarpStream's batch sizes, its shared cache or its repeated requests.
