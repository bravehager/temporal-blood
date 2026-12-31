# Object storage under a Temporal server

Could Temporal keep its state in S3 instead of Cassandra or Postgres? A study from December 2026, against server v1.33.0. No one has to act on it.

Marks on numbers: † was only seen in a search result's summary, not on the page itself. ‡ is from memory, or assumed. The rest was read at the link.

## Summary

**Object storage alone is enough, and it can be fast.** On S3 Standard, with nothing else, our server runs 10 activities in a row in 0.33 s of storage time. If every write waits, as in Temporal today, it takes 1.5 s. On Cassandra it is about 0.4, by our estimate.

**It was slow because every step waited for its commit, and most don't need to.** A crash may undo anything that nobody outside has seen. So the server goes on in memory, and only what leaves it waits: an activity that is handed out, and an answer to a client. Workflow tasks don't count, because a worker only thinks and answers, unless it has local activities. That makes 11 waits of 43, and Temporal's promises stay as they are.

**A workflow can wait even less, if its author says where that is safe.** An activity that only reads may start before the history that led to it is stored. Then 10 of them wait once, at the end. The price: after a crash the workflow may take another path, and an activity has run for nothing. A payment must never be one of those, so waiting stays the default.

**What it would be like to use.** One program and a bucket. Existing workflows run unchanged, and nobody has to say anything in their code. Whoever wants the last bit of speed marks activities that may run in vain. It suits nearly everything Temporal is used for, chains of short activities included. It doesn't suit steps that have to follow each other within a few milliseconds, or, on S3 Express, data that has to outlive its zone.

**It is cheap if all workflows of a process share one log:** $0.10 to $0.33 per million actions at medium and high load. Cassandra is about $3.

**The prototype loses no money in our tests.** A simulation kills servers and workers at every point, brings paused servers back, and loses answers. In 960 runs of each mode, no payment was made that history doesn't know, and no acknowledged signal was lost. It also showed what Temporal would have to change: an activity's task token has to name its dispatch. Otherwise a late result can be taken for another activity's.

**What is left:** with 40 workflows at once, ours take 1.4 s, partly because our server works on one request at a time, and partly because writes of the log follow one another. S3's slowest requests are the other limit. A small log on disks would be faster (2 to 5 ms for a write), but it isn't needed to be as fast as today.

**What is assumed:** the latencies of Cassandra and Postgres, as nobody publishes them in a usable form. S3's are published numbers in a model. We measured no real S3.

## Running ahead

### Which waits are real

| What leaves the server | Waits until it is stored? | Why |
|---|---|---|
| Answer to a start, signal, cancel, update | yes | the client relies on it |
| Answer to a query, a description, a history | yes | it may tell of something that is then lost. Netherite [forgets this one](https://github.com/microsoft/durabletask-netherite/blob/main/src/DurableTask.Netherite/Events/PartitionEvents/External/FromClients/StateRequestReceived.cs) |
| A workflow's result | yes | |
| A workflow task | **no**, if the workflow has no local activities | the worker only thinks and answers. If the history is lost, its answer is refused. A local activity acts on the world inside the task, so then it has to wait |
| That a workflow task's answer was taken | **no** | the worker needs nothing from it. If activities come with it (eager), they wait as any do |
| An activity handed out | yes, unless its author says otherwise | it acts on the world |
| That an activity's result was taken | yes, but nothing waits for it | the worker would send it again. The workflow goes on meanwhile |
| Answer to a heartbeat | yes | it can say that the activity is canceled |
| A timer that fires, a child, a signal to another workflow | **no**, within one server | they are changes in the same log. To another server: yes |
| Visibility | no | it is behind already |

So an activity's round trip has one wait. Its result, the workflow task that follows and the next activity are four writes in memory and one object in the log.

### What each step brings

Ten activities in a row, one workflow at a time, p50 / p99 of the time in the store, by `tools/object-storage-math.py`:

| | waits | Standard | Express |
|---|---|---|---|
| Every write waits | 43 | 1.5 s / 2.0 s | 269 ms / 301 ms |
| + not for what says that a task has started | 22 | 767 ms / 1.1 s | 138 ms / 160 ms |
| + only what leaves the server waits | 11 | 378 ms / 651 ms | 69 ms / 84 ms |
| + a second PUT after 45 ms (Express: 9 ms) | 11 | 357 ms / 527 ms | 69 ms / 85 ms |
| or two of three Express zones | 11 |  | 67 ms / 78 ms |
| + activities that may run ahead | 1 | 28 ms / 91 ms | 6 ms / 12 ms |

- **Not waiting for "started".** If that is lost, the task is handed out again. For an activity with one attempt at most, that would break a promise. But with the next step it is stored before the activity leaves anyway.
- **Only the edge waits.** A crash undoes the last few steps, none of which anybody saw. This is the [output commit](https://www.cs.utexas.edu/~lorenzo/papers/SurveyFinal.pdf)† of the literature on recovery, and [Rethink the Sync](https://www.usenix.org/legacy/event/osdi06/tech/nightingale.html)† for file systems. It loses nothing that counts.
- **A second PUT.** If the first takes long, send the same again. Both create the same object if there is none, so only one is made. It cuts the tail, for about a quarter more requests.
- **Two of three Express zones** survive the loss of a zone, for three times the price. This needs a rule for a new owner that finds a write in only one zone. We have no prototype of it.
- **Running ahead** is the next section.

Fewer round trips help too, on any store. Local activities already do what we call running ahead: ten in a row are stored with one workflow task, and [a crash runs them all again](https://github.com/temporalio/documentation/blob/main/docs/encyclopedia/activities/local-activity.mdx).

### The danger, exactly

Let an activity start before its history is stored, and let the server die. The new server knows nothing of it. The workflow goes on from an earlier point, and may go elsewhere:

1. The workflow asks for a price, and gets 90. It pays 90. Then the server dies, before any of that is stored.
2. The new server has the workflow ask again. Now the price is 95, and it pays 95.
3. Both payments were made. History knows of one.

Temporal lets an activity run twice, but always with the same input, because the input was stored first. What is new here is an activity that ran with an input that never was.

- **Harmless:** the activity only reads, or it does the same whenever it runs. Asking for the price is such a one.
- **Harmful:** the activity acts on something that can differ the next time: an earlier result, the order of signals, the time.
- **An idempotency key doesn't help** if it is made from what was lost.

The rule that follows: whatever acts on the world waits until everything before it is stored. Asking for the price needn't wait. Paying does, and then the price is stored too.

**A late result can hit the wrong activity.** Temporal's token for an activity names the run, the event and the attempt. After a crash, another activity can have the same three. In our test, a price that was asked for in the lost history was then accepted as the receipt of a fee. Temporal's code [compares no more than that](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/activity_util.go#L58-L80) for activities. For workflow tasks it also compares when they started. We put the ID of the dispatch in each token, and refuse one that the run doesn't have.

### Who chooses

Safe by default, so that existing workflows keep what they were promised:

```blood
let price = Shop.execute_quote(item, run_ahead: true)?   // may run in vain
let receipt = Shop.execute_pay(price)?                   // waits, and price is stored with it
```

The reverse, for a workflow that only computes, would be a worker option and a call that waits:

```blood
let page = Crawl.execute_fetch(url)?     // everything runs ahead
temporal.Workflow.settle()?              // until all of that is stored
Mail.execute_send(page.summary)?
```

The second is easy to get wrong: a forgotten `settle` loses money only in a crash. This is a design. The SDK doesn't have it, and the prototype takes a list of activity types.

Others have such a choice. AWS's durable functions have [`AtLeastOnceAsync`](https://github.com/aws/aws-durable-execution-sdk-js) for a step, with the same warning in its documentation. Golem has persistence levels and a call that waits. Inngest has `checkpointing` with a number of steps and a time. Netherite starts activities before their cause is stored, unless told not to.

### Can the worker bring the history back?

The server could hand out an activity with the part of the history that isn't stored, and the worker would send that back with the result. A new server could then go on where the old one was.

- It works if the run has not changed since it was stored: the lost part fits exactly at its end.
- It fails if the workflow has gone elsewhere meanwhile, for example because a signal came first.
- It fails if server and worker die together, or if the worker answers late.

So it saves work, but no payment may rely on it. We didn't build it.

### What was measured

Our whole server on the modeled store, in real time. Workers answer at once. `cmd/object-store/chains.blood`:

| | Workflows at once | S3 Standard | S3 Express | PUTs for a workflow, Standard |
|---|---|---|---|---|
| Every write waits | 1 | 1.5 s | 0.29 s | 43 |
| **Waits at the edge** | 1 | **0.33 s** | **0.07 s** | 11 |
| | 40 | 1.4 s | 1.0 s | 1 |
| Runs ahead, written every 100 ms | 1 | 0.01 s | 0.006 s | 1 |
| | 40 | 0.5 s | 0.4 s | 0.5 |

- **One at a time**, it is what the math says. Those rows are one workflow each, so take them as rough. The one that runs ahead waited for a single quick PUT, where 30 ms is usual.
- **With 40**, about 0.4 s is our server's own work. It does one request at a time, behind one lock. The rest is that a write just misses the object that is being written, and waits for the next. Starting the next object before the last is done would halve that, at the cost of more PUTs. A reader then has to stop at the first gap.
- **A signal or an update** waits once: about 30 ms on Standard and 6 on Express.
- **What a crash loses:** at the edge, nothing that anyone saw. Running ahead, up to 100 ms of work.
- **Cost** at low load falls with the waits: 11 PUTs for 11 actions are $5 per million, instead of $20. At higher load objects are shared, and it is the $0.10 to $0.33 below.

### How it was tested

`tests/money_sim.blood` has one process, an object store, and workers. Each workflow asks for prices, which differ each time, and pays them, or pays a fee if another signal came. A ledger outside notes what was really done. Servers die, stop for a while and come back when another has taken over, and lose requests to the store. In the end:

- every payment in the ledger is in history, with the same amount,
- every result in history is one that this activity gave,
- every signal that was acknowledged is there once, and every result that a client was told is the final one,
- every workflow ends.

A payment that doesn't wait, and an answer that doesn't, are both found within 40 runs. The mix-up of tokens is so rare that 1,400 random runs didn't find it. It has a test of its own.

Matching and visibility have no store here. Their tasks stay in the log until they are of no more use, and whoever takes over gets them again. So this is one process and a bucket, and nothing else.

## Without shards

"One server process can do anything" is almost true on object storage. No data belongs to a server, there is no fixed number of shards, and no separate services. One thing stays: **each open workflow has one owner at a time.** The shared log needs that, or each workflow pays for its own PUTs. So do the memory, the timers and matching.

**A design.** Workflows are in groups, by a hash of their ID. The prototype's shards are such groups, with a fixed number.

- **Claiming.** A group has a manifest with an epoch. Taking it means sealing its last log and replacing the manifest, as the prototype does. No election, no clock.
- **Splitting.** One object lists the groups and their ranges of hashes. A split writes two new manifests that point to the old checkpoint and log, and then replaces that list. Each half reads only what is its own. Merging is the reverse.
- **How often.** A manifest changes when a group moves, splits or has a checkpoint: a few times a minute. The limit is about 15 a second† for one object on S3. GCS allows one.
- **Finding the owner.** The manifest names it. Every server keeps the list in memory, and forwards a call. A server that isn't the owner any more says so, and the caller reads again. A wrong idea costs time, never correctness.
- **Joining and leaving.** A new process takes groups from busy ones, which first write down what they have. If a process dies, others take its groups.
- **What the tests show of this.** One process and a bucket, that another takes over from while it is dead or only paused, with the whole server (`tests/money_sim.blood`). Several processes that take groups from each other, with the store alone (`tests/object_hosts.blood`). Two whole servers that share the work, and groups that split, are only a design.
- **Reading another's log.** Each object of a log can begin with an index of groups, so that a new owner reads only its part. The prototype reads everything since the last checkpoint.

**No owner at all** is the other end: one object for each workflow, replaced if unchanged, as [Resonate](https://github.com/resonatehq/resonate/blob/main/impl/server/core/crates/resonate-server-blob/README.md) does. Any process can do any step. But:

| | One log for each process | One object for each workflow |
|---|---|---|
| A wait on S3 Standard | 28 ms | about 60 ms† (compare-and-set) |
| PUTs when idle | one for each wait | one for each wait |
| PUTs under load | shared, 20 and more writes in one | one for each wait, $5 per million actions |
| Timers | in the owner's memory | an object for each, and somebody who lists them |
| Matching | in the owner's memory | polling, or a queue object that is contended |

The shared log is never dearer. So there is no load at which to start without owners: a single process with one log is the simplest form, and already the cheapest.

**What leans on shards in Temporal, and what replaces it:**

| | |
|---|---|
| Range ID, the fence of every write | the seal of the log and the group's epoch |
| Order and numbers of tasks | the number of the change in the group. It survives a split if each half goes on from there |
| Finding a repeated request | it is in the workflow's state, or by its ID. Nothing changes. An unanswered request that is lost is simply sent again |
| One open run for each workflow ID | an ID is always in one group |
| Vector clocks in task tokens | they compare numbers within a shard. After a split, the epoch has to be in them |
| Handing a namespace over to another cluster | still needed. Not studied |

**What gets better,** beyond the price: servers that keep nothing, so that another takes over in about half a second once it knows; as many groups as wanted; history and retention without limit; a copy or a branch of a namespace that is only a new manifest; and analytics that read the bucket without touching a server. A namespace, or a task queue, could also choose its log: Standard for the cheap ones and Express for the quick. The prototype would need a second log for each process for that.

## The napkin math

This is the cost of today's pattern, where every write waits, on each kind of store. [Running ahead](#running-ahead) says how to need fewer waits. `tools/object-storage-math.py` prints the tables. Its inputs are at the top of the file, with where each is from.

**What counts as a write.** One change to a workflow is one write to the store: the new events, the new state and the new tasks together. (On Cassandra today it is two requests, one after the other.) Counted in v1.33.0's code, with every task handed straight to a waiting worker:

| | Writes, one after another |
|---|---|
| Signal | 1 |
| Workflow task | 2: started, completed |
| Activity | 2: started, completed |
| Workflow with one signal | 6 |
| Workflow with 10 activities in a row | 1 + 11 × 2 + 10 × 2 = **43** |

A start and 10 activities are 11 actions, so an action is about 4 writes.

**What one write takes**, median / 99th percentile:

| | | From |
|---|---|---|
| S3 Standard, PUT | 28 / 137 ms | [SlateDB's raw benchmark](https://github.com/slatedb/slatedb-benchmark/blob/main/results/transfer-capacity/s3/github-44962702004/result.json) has 27.7 / 60.4 for 4 KB. The 137 is from a [slower measurement](https://topicpartition.pages.dev/misc/AWS-S3-PUT-latency-benchmark)† |
| S3 Express, PUT, one zone | 6 / 12 ms | [Turso](https://aws.amazon.com/blogs/storage/how-turso-built-a-transactional-database-using-amazon-s3-express-one-zone/)† has 6.4 on average for 4 KB, [a benchmark of catalogs](https://cdouglas.github.io/posts/2026/03/providercatalog)† 12 at p99 |
| Log on disks in three zones, two answer | 1.5 / 5 ms | ‡ Rivet publishes [0.7 / 1.1](https://github.com/rivet-dev/rivet/blob/main/docs/general/content/benchmarking.mdx) |
| Cassandra | 2 / 10, then 6 / 25 ms | ‡ an append, then a conditional batch |
| Postgres with a standby | 3 / 15 ms | ‡ |

**What a group commit takes.** While one request is in flight, new writes wait for the next. So a write waits for a random part of a cycle, then for its own request. A cycle is the batch window, or the request's own time if that is longer. For Standard with a 100 ms window, that is about 50 + 28 ms at the median.

**What it costs.** A PUT is $0.005 per thousand on Standard and $0.00113 on Express†, where each GB written costs another $0.0032†. One PUT for each write is then 4 × $5 = $20 per million actions. With group commit it is the number of logs divided by the cycle, whatever the load: a log on Standard with a 100 ms window makes 26 million PUTs a month, which is $130.

The columns on the right are dollars per million actions at 10 actions a second (3 hosts, 512 shards), 1000 (3 hosts, 512 shards) and 50,000 (100 hosts, 16,384 shards). They cover the store alone, not the servers, and leave out what stays stored.

| | signal | workflow task | 10 activities | $, low | $, medium | $, high |
|---|---|---|---|---|---|---|
| Cassandra today | 9 ms / 29 ms | 18 ms / 45 ms | 419 ms / 507 ms | $29 | $3.10 | $3.10 |
| Postgres today, two zones | 3 ms / 16 ms | 7 ms / 21 ms | 162 ms / 216 ms | $13 | $2.08 | $2.08 |
| (a) a PUT each, Standard | 28 ms / 133 ms | 62 ms / 197 ms | 1.5 s / 2.0 s | $20 | $20 | $20 |
| (a) a PUT each, Express, one zone | 6 ms / 12 ms | 12 ms / 20 ms | 269 ms / 301 ms | $4.47 | $4.47 | $4.47 |
| (b) a log for each shard, Standard, 100 ms | 84 ms / 204 ms | 167 ms / 333 ms | 3.7 s / 4.3 s | $19 | $11 | $8.91 |
| (b) a log for each host, Standard, no window | 45 ms / 170 ms | 98 ms / 262 ms | 2.3 s / 2.8 s | $12 | $0.33 | $0.22 |
| (b) a log for each host, Standard, 100 ms | 84 ms / 204 ms | 169 ms / 331 ms | 3.7 s / 4.3 s | $8.49 | $0.15 | $0.10 |
| (b) a log for each host, Standard, 250 ms | 160 ms / 323 ms | 323 ms / 551 ms | 6.9 s / 8.1 s | $4.59 | $0.06 | $0.04 |
| (b) a log for each host, Express, no window | 9 ms / 17 ms | 18 ms / 29 ms | 404 ms / 452 ms | $4.13 | $0.53 | $0.38 |
| (b) a log for each host, Express, 20 ms | 16 ms / 28 ms | 33 ms / 52 ms | 698 ms / 793 ms | $3.56 | $0.21 | $0.16 |
| (c) a quorum log, S3 behind it | 2 ms / 7 ms | 5 ms / 10 ms | 110 ms / 131 ms | $3.53 | $0.67 | $0.66 |

These are the times in the store alone. Calls between services add a few milliseconds each, and workers add their own time. For comparison, [Temporal Cloud measured](https://github.com/temporalio/documentation/blob/main/docs/cloud/slo.mdx) 19 / 91 ms for a signal in August 2026, all included, and promises 200 ms at p99.

How sure this is:

- The figures for Cassandra and Postgres are the weakest. Nobody publishes commit times for them in a form we can use, so their latencies are assumed. Their costs use rules of thumb from Temporal's forum: 60 writes a second for each Cassandra core†, and about 2000 a second for one Postgres†, both run at half of that.
- A write is taken as 4 KB‡. That only matters for Express and the quorum log.
- A machine that has to exist at all sets the cost at low load: three small Cassandra nodes are $740 a month, two small Postgres nodes $344.

**(d) Only history and closed workflows on object storage.** Every write still goes to the database, so latency and the cost of writes don't change. What changes is what stays stored. At 3 KB of history for an action‡, a million actions are 3 GB. Kept for a month, that is $0.07 on S3 Standard and about $0.72 on three copies of gp3 disks, before the free space that databases need. It pays with long retention.

**When a shard moves.** The new owner has to stop the old one and read what is newer than the last checkpoint.

| | |
|---|---|
| Cassandra, Postgres | one conditional write, then reads as needed: 10 to 50 ms‡ |
| S3 Standard | manifest, list, seal, then snapshot and log at once, manifest again: 5 steps, about 150 ms. The prototype takes [three times that](#compared-with-the-math) |
| S3 Express for the log | the same, about 60 ms |
| Quorum log | the same with a faster log, about 60 ms |

Finding out that a host is dead takes seconds in every case, and is the larger part.

### Whom each suits

| | Suits | Ruins |
|---|---|---|
| (a) a PUT each | a server that is nearly idle | cost at any real load |
| (b) Standard | nightly jobs, human approvals, long timers, pipelines whose activities take minutes | chains of short activities that a person waits for: 10 of them take 2 to 6 s instead of 0.4 |
| (b) Express | most workloads, if losing one zone may lose the last writes | short chains that Postgres serves well |
| (c) a quorum log | everything Cassandra does now | the wish to run no disks |
| (d) history only | long retention | nothing. It doesn't remove the database either |

## What Temporal needs of its store

From the code of [v1.33.0](https://github.com/temporalio/temporal/tree/v1.33.0). Our own store has the same split, in `pkg/temporal/server/persistence`.

- **One write for each change, and it has to be durable before the answer.** Every call above answers only after its write. Visibility, deleted tasks and the queues' positions can lag.
- **The request already carries events, state and tasks together.** The Cassandra store appends the events first and then runs a [batch with conditions](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/cassandra/execution_store.go#L111-L126). A new store could make both one write.
- **The fence is the shard's range ID.** That batch ends with [`UPDATE shard ... IF range_id = ?`](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/cassandra/mutable_state_store.go#L703-L713). Mutable state has a condition of its own, the version of its record. Appends to history and deletes of tasks have no fence.
- **An unclear answer needs a new range ID.** After a timeout the shard takes a new one, so that later reads ["either see that write, or know for certain that it failed"](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L1609-L1658). A store has to make that true.
- **A shard makes one write at a time.** A [semaphore](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L618-L661) is held for the whole write, with `history.shardIOConcurrency` at 1. Only the Cassandra store [insists on that](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/shard/context_impl.go#L2298-L2305). With 28 ms a write, a shard would do 35 a second. Group commit needs a higher limit.
- **Tasks are read back from the store**, after a signal in memory that there are some. With a slow store, the owner should serve them from memory. It wrote them all, so it can.
- **Matching** writes a task only if no worker waits for it. It already gathers up to 100 tasks into one write, so slow commits hurt it least.
- **Reads.** The mutable state of 128,000 workflows is cached on each host. A miss is one read. The start of a workflow task reads history: all of it, or for a sticky worker only what is new.
- **A reset** writes only a list of ancestors. No history is copied, which suits immutable objects.

### What exists already

- **Archival** copies the history of closed workflows to S3 or GCS. It is optional and experimental, and the writes before that stay as they are.
- **External storage** in the SDKs, in preview, puts payloads above 256 KB in S3 or GCS. It makes writes smaller, not fewer.
- **Temporal Cloud** has [three parts](https://github.com/temporalio/documentation/blob/main/docs/cloud/slo.mdx) of its own: several databases, a write-ahead log that gathers updates before they go to them, and closed histories in object storage. That is (c) and (d) together, with databases kept. What the log is stored on isn't public, as far as we found.
- **Custom stores** plug in with [`AbstractDataStoreFactory`](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/client/abstract_data_store_factory.go#L16), without a fork.
- **[waltz](https://github.com/aromanovich/waltz)** puts a write-ahead log in front of Temporal's stores, as a layer for server v1.29. It calls itself research and has only stores in memory. Its list of failures is worth reading. We found nothing that puts a whole server on object storage. A request for FoundationDB was closed in 2026 because the team has [no capacity for another store](https://github.com/temporalio/temporal/issues/10818).

## What others do

All of them write immutable data first and then commit something small. They differ in where that small thing is, and in whether anyone waits for S3. What we say of WarpStream, turbopuffer and GitHub rests on search summaries of their pages. Husky's articles, a copy of Cursor's, and the repositories of walgit, SlateDB, Restate, Neon, Rivet, Netherite, Resonate, Delta and Iceberg, were read.

| | Who orders the writes | Someone waits for | Latency, p50 / p99 |
|---|---|---|---|
| WarpStream | its hosted metadata store | S3, or two of three Express zones | 250 / 500 ms†, Express 105 / 169†, 33 / 50† without order |
| turbopuffer | compare-and-set on a manifest | S3 | 165 ms† for 500 KB, one commit a second for each namespace |
| Datadog Husky | FoundationDB | S3, then FoundationDB | not published |
| SlateDB | one writer, numbered log objects | S3 | [108 / 184 ms](https://github.com/slatedb/slatedb-benchmark/tree/main/results/sha-8264dbeb743d/github-52644902120/workload) with 100 ms windows |
| AutoMQ | one leader for each partition | S3, or a disk | 170 / 346 ms†, disk 15 to 31† at p99 |
| Bufstream | etcd, Postgres or Spanner | S3 | 260 / 500 ms† end to end |
| S2 | not published in detail | S3 or Express in three zones | within 400 or 40 ms† |
| Restate | one sequencer for each log | a quorum of its nodes | 31 / 93 ms for a [workflow of 9 steps](https://github.com/restatedev/docs-restate/blob/main/docs/changelog/server.mdx) |
| Neon | a leader that a quorum chose | safekeepers' disks | not published |
| Aurora DSQL | adjudicators, one for a key | a journal | 7.4 ms† at p99 |
| Rivet | an epoch for each client | two of three disks | [0.7 / 1.1 ms](https://github.com/rivet-dev/rivet/blob/main/docs/general/content/benchmarking.mdx) |
| Resonate | compare-and-set on one object for each workflow | S3 | not published |

**WarpStream.** Kafka without disks. Any agent gathers records of all partitions into one file for up to [250 ms or 8 MB](https://docs.warpstream.com/warpstream/overview/architecture/write-path)†, uploads it, and then commits its metadata, which decides the order. Agents compact the files later and share a cache. One file for everything on a host is the idea that makes S3 affordable. Their fastest mode answers before the order is known, and [gives up idempotence and transactions](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/low-latency-clusters/lightning-topics)† for it. Temporal's conditional writes can't do that. On Express, they write to three zones and wait for two.

**turbopuffer.** A search engine with S3 as its only store. A write is an object in the namespace's log, committed by [compare-and-set](https://turbopuffer.com/docs/architecture)†. Memory and local disks only cache. Their [queue in a single object](https://turbopuffer.com/blog/object-storage-queue)† is the closest published thing to a shard's owner: a broker gathers requests while a write is in flight, answers after it lands, and steps down when its compare-and-set fails.

**Husky.** Datadog's store for events. Stateless writers upload files, then commit them in [FoundationDB](https://www.datadoghq.com/blog/engineering/introducing-husky/). Each event has an ID that decides its shard, and the IDs seen are [committed in the same transaction](https://www.datadoghq.com/blog/engineering/husky-deep-dive/) as the file. A writer whose version is old is refused, throws its cache away and starts again from what is committed. That is Temporal's range ID. Compaction swaps old files for new in one transaction.

**SlateDB.** A key-value store in a library, on nothing but object storage. It is the best model for our case, and its [design notes](https://github.com/slatedb/slatedb/blob/main/rfcs/0001-manifest.md) are precise. A new writer raises an epoch in the manifest by compare-and-set and then writes an empty object at the next number of the log. The old writer's next PUT finds that number taken. The epoch alone doesn't stop it. They also describe [a hole](https://github.com/slatedb/slatedb/blob/main/rfcs/0026-garbage-collector-boundary.md): if the log is cleaned up while an old writer is paused, its number is free again.

**Restate, Neon, Rivet.** All three keep a small log on the disks of several machines, answer from there, and write to object storage later. Neon says why: ["we do not want to wait for [S3] before committing"](https://github.com/neondatabase/neon/blob/main/docs/walservice.md). Restate competes with Temporal and is the clearest evidence for (c). To move a log, it seals the old segment and then changes the metadata.

**Netherite** is the closest to running ahead. It is a backend for Durable Functions with a log for each partition. The next step of a workflow and messages within the partition don't wait for the log, and messages to other partitions and answers do. Its paper also lets those go ahead, and takes them back after a crash†. Activities don't wait by default. The gain in throughput was only about 10%†, but latency is what we are after.

**Resonate** runs durable functions with one S3 object for each workflow and no owner at all. It is simple, but each workflow pays for its own PUTs.

**Delta and Iceberg** commit a table by creating the [next numbered file](https://github.com/delta-io/delta/blob/master/PROTOCOL.md), or by [swapping a pointer](https://github.com/apache/iceberg/blob/main/format/spec.md). Each allows one commit at a time for a table.

### Git on object storage

Git hosts had our problem: small updates, in order, that someone waits for. There are two camps.

| | walgit, Cursor's Continuity, Netlify | GitHub's new storage |
|---|---|---|
| Truth | the bucket alone | Azure Blob for packs, a replicated log for references |
| A push | write the pack, then compare-and-set a manifest | write the pack, then one transaction in the log |
| Limit | round trips on one object: [120 pushes a second](https://github.com/tobi/walgit/blob/main/docs/reference/cursor-git-at-any-scale.md) at Cursor on S3 Standard, over 300 on Express. About 1 a second on GCS, times up to 64 in a batch | [tens of thousands of references a second](https://github.blog/engineering/architecture-optimization/inside-githubs-new-git-storage-architecture/)† |
| To run | nothing | a quorum |

- **[walgit](https://github.com/tobi/walgit)** is one binary with a bucket. A push checks the manifest, writes pack, index and log object at once, and replaces the manifest if it is unchanged. A batch gathers for 5 ms, and a lone push doesn't wait. After a lost answer it reads the manifest to see whether its push is in, and if that can't be told, it says so. Reads ask the bucket each time whether the manifest is still the same, in 15 to 18 ms. We think that a retry inside the AWS library could make it take its own success for a refusal. We read the code and didn't run it.
- **GitHub** tried a single log object in the bucket first, and got to some hundreds of pushes a second†. That is why they have a quorum.

**What it means for us.** Packs are to references what history and payloads are to the state of a run. But a Git repository has many writers, and a group of workflows has one owner. So the compare-and-set is only for changing owners, and writes need no manifest: a numbered object is enough. That is one round trip where walgit has three. The limit that drove GitHub to a quorum doesn't apply to an owner, who puts any number of changes in one object.

**The smallest set that must be quick** is then small: for each wait, the events since the last one. That is one write for an action, of about 1 KB‡. State, tasks and visibility all follow from the events, and the prototype writes them, 4 KB each time, only to be simple. At 1000 actions a second that is 1 MB a second. A quorum of disks would hold minutes of it, and everything else is on S3 either way.

### Object stores today

| | S3 Standard | S3 Express One Zone |
|---|---|---|
| Zones | three or more | one. [Losing it can lose the data](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-class-intro.html)† |
| PUT, per thousand | $0.005 | $0.00113†, and $0.0032† a GB |
| GET, per thousand | $0.0004 | $0.00003†, and $0.0006† a GB |
| Stored, GB and month | $0.023 | $0.11† |
| Requests a second | [3500 writes, 5500 reads](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)† for each prefix | [100,000 writes, 200,000 reads](https://aws.amazon.com/s3/faqs/)† for a bucket |
| Compare-and-set on one object | [about 15 a second](https://cdouglas.github.io/posts/2026/01/conditional)† | about 70† |
| Append | no | yes, up to [10,000 times](https://raw.githubusercontent.com/aws/aws-sdk-go-v2/main/service/s3/types/errors.go) for an object |

- **Conditions.** `If-None-Match: *` creates an object only if there is none, and `If-Match` replaces it only if it is unchanged. Both classes have them. 412 means that the condition was false. [409](https://raw.githubusercontent.com/aws/aws-sdk-go-v2/main/service/s3/api_op_PutObject.go) means that another write was in progress: try again.
- **A lost answer.** After a timeout, trying again can give 412 because the first try worked. The writer has to read the object to know.
- **GCS** has conditions on a generation number. It allows [one write a second to one object](https://docs.cloud.google.com/storage/quotas)†, so a manifest can't be written often. Its zonal buckets take appends in [2 to 3 ms](https://www.warpstream.com/blog/one-weird-trick-to-make-rapid-storage-40x-faster)†, faster than S3 Express.
- **Azure** has ETags too, appends, and leases on an object, which are a fence of its own.

## The prototype

[`Executions.Objects`](../../pkg/server/persistence/executions/object_store.blood) is a third store for history, beside memory and SQLite. It uses [`Objects`](../../pkg/server/persistence/objects/objects.blood), a service with what S3, GCS and Azure have in common. Nothing else in the server knows about it.

```
log/3.7-0/000000000041         one object of a host's log: changes of any of its shards
shard/000000000003/manifest    range ID, checkpoint, which logs come after it
shard/000000000003/snapshot/…  the shard without its history
shard/000000000003/history/…   batches of history, many runs in one object
```

- **A write** is checked and made in memory, and queued. Whoever comes when nobody is writing takes the whole queue and creates the log's next object with `If-None-Match: *`. The rest wait for that. All of a change, its events, state and tasks, is in one object.
- **Taking a shard.** The new owner reads the manifest, and seals the log that it names, by creating that log's next object. It reads the log up to the seal, and replaces the manifest with `If-Match`: a higher range ID, and its own log. The former owner's next write finds its number taken.
- **No clocks.** A log has one writer for its whole life, and its last object is never deleted. So a seal is always at the writer's next number, however long the writer was paused. This is where a log whose numbers can be free again, as SlateDB's could, needs more.
- **A stolen shard and its neighbors.** The seal also stops the other shards of that log. Their host goes on in a new log, and puts it in the manifest of each shard when that next writes. The manifest refuses it for the stolen one.
- **A lost answer.** The same request is sent again. If its number is taken, the object there says by whom. If the store doesn't answer at all, the host seals its own log: then the write is either before the seal or was never made.
- **A checkpoint** writes history and snapshot first, and then names them in the manifest. Before that, nobody sees them, so a crash between them does nothing. Changes are numbered, so one that is in both the checkpoint and the log counts once.

What it leaves out: matching's tasks and visibility stay in memory. A snapshot is the whole shard, closed workflows included, where a real store would write only what changed. A host's old logs and orphans of failed checkpoints are never cleaned up. Reads don't check that the host still has the shard, so a host that lost it can answer a read from old state until its next write. Temporal's cache has the same gap, and some of its reads [check](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/consistency_checker.go#L220).

### How it is tested

- **The whole server on it.** `tests/object_store_tests.blood` runs the server's simulation in memory and on objects from the same choices, with shards moving between hosts. Histories, states and tasks have to be the same bytes.
- **The whole server on a failing store.** The same simulation, where 3 or 10% of the calls get no answer, conflict, lose their answer, or are made after their sender gave up. All its invariants have to hold.
- **Hosts with nothing in common but the store.** Three hosts fight over two shards (`tests/object_hosts.blood`). They pause for up to two seconds and die at any call. Afterwards, every acknowledged write is there once, every refused one isn't, and one in doubt is there at most once, whole.
- **Planted mistakes.** `ObjectStoreBug` has six: no seal, a log or a manifest written without its condition, a write in doubt reported as done or made again elsewhere, and a checkpoint that claims too much. The checks above find each of them.

Tests found these before we did:

- A host that had lost a shard refused a start with "already exists", from its old memory. Now it proves by a write that it still has the shard before it refuses anything.
- One stolen shard made its former host lose all others. That is why hosts now go on in a new log.
- With a lock around the writing, writers that were done still waited for the next object. Only the measurement with real threads showed that: on MinIO a write by one of 40 clients took 13 ms, and 5 ms without it.

### Compared with the math

`blood run temporal.server.object_store.main` runs workflows of 43 writes in real time, each write about 3 KB, on the modeled store with the latencies above. Times are p50 / p99.

| | Workflows at once | A write | By the math | 43 writes | By the math |
|---|---|---|---|---|---|
| Standard | 1 | 30 / 78 ms | 28 / 133 | 1.6 s | 1.5 s |
| Standard | 40 | 63 / 236 ms | 45 / 170 | 3.0 s | 2.3 s |
| Standard, 100 ms window | 40 | 131 / 181 ms | 84 / 204 | 5.9 s | 3.7 s |
| Express | 1 | 6 / 10 ms | 6 / 12 | 0.29 s | 0.27 s |
| Express | 40 | 15 / 24 ms | 9 / 17 | 0.66 s | 0.40 s |
| Express, 20 ms window | 40 | 28 / 36 ms | 16 / 28 | 1.2 s | 0.70 s |
| Quorum log | 1 | 1.6 / 3.4 ms | 1.5 / 5 | 0.09 s | 0.06 s |
| Quorum log | 40 | 5 / 10 ms | 2 / 7 | 0.22 s | 0.11 s |
| MinIO on this machine | 1 | 1.6 / 2.4 ms | | 0.07 s | |
| MinIO on this machine | 40 | 5 / 8 ms | | 0.24 s | |

- **Alone, a workflow takes what the math says.** Together they take up to twice that. The math has writes come at random times, half a cycle before the next object. But everyone who waits is answered at once, and then writes again just after the next object has started. So each waits for nearly a whole cycle. The math is right for signals from outside, and the measurement for workflows that go on by themselves.
- **The window comes on top.** The prototype waits for the window and then writes. The math has both at the same time.
- **40 workflows share an object about 20 at a time**, so there is one PUT for 20 writes. At one workflow it is one for one, which is the $20 per million again.
- **Taking a shard takes 430 to 550 ms** on Standard, and 120 to 190 with a faster log. The math says 150. The prototype makes about 11 calls one after another, not 5: our server first asks for the shard's range ID, which already reads everything once. It also waits for the slowest of all the log's objects.

### Run it

```sh
blood test tests -k "object store"
blood test tests -k "one owner" --seeds 0:100      # more of the hosts
blood test tests/money_tests.blood                # the hunt for lost money
blood run --release temporal.server.object_store.main         # the table above
python3 tools/object-storage-math.py                          # the napkin math
```

With a server that speaks S3, such as MinIO:

```sh
go install github.com/minio/minio@latest
MINIO_ROOT_USER=test MINIO_ROOT_PASSWORD=testtest minio server build/minio --address 127.0.0.1:9100
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=testtest blood run --release temporal.server.object_store.main -- 127.0.0.1:9100
```

## Verdict

**Could it work?** Yes, on object storage alone. The fence holds with two conditional writes and no other service.

**At what latency and cost?** Storage time, one workflow at a time. The cost is at medium load.

| | A signal | 10 activities, every write waits | 10 activities, waits at the edge | Per million actions | Loses data if |
|---|---|---|---|---|---|
| S3 Standard | 30 ms | 1.5 s | 0.33 s | about $0.30 | a region is lost |
| S3 Express, one zone | 6 ms | 0.29 s | 0.07 s | about $0.50 | a zone is lost |
| Quorum log and S3 | 2 ms | 0.09 s | about 0.02 s | about $0.70, and disks to run | two of three machines are lost at once |
| Cassandra today | about 9 ms | about 0.4 s | | about $3 | two of three machines are lost at once |

**What would have to change in Temporal?**

1. A custom data store that makes history and state one write, and shares one log between all shards of a process. This much needs no fork, but `history.shardIOConcurrency` has to be above 1.
2. To run ahead: a write that returns before it is stored, and a gate in front of every answer and every activity. That is a change to the server. Reads need the gate too, because they come from memory.
3. The ID of the dispatch in an activity's token, and a check of it.
4. New tasks read from the owner's memory, and matching rebuilt from them.
5. An option on activities, only for those who want to go further.

**What is the smallest useful step for us?** Waiting at the edge. Our server could then let others go on while a write is on its way, which helps SQLite as well. `serve_grpc` needs the gate for that: hold each answer until its mark is stored. It already parks polls that find nothing and answers them later, so answers can be parked in the same way, while another thread writes the log. We guess at a few hundred lines with tests. Requests would still be handled one at a time, but none would wait for the store. The prototype has everything below that.

**What are we unsure of?**

- S3's tail under steady load. The model draws each request by itself. Real stores have bad minutes, and one slow PUT holds up the whole host. SlateDB measures [108 ms](https://github.com/slatedb/slatedb-benchmark/tree/main/results/sha-8264dbeb743d/github-52644902120/workload) at the median with 100 ms windows, where our math says 84 and our measurement 131.
- Express: whether creating an object with a condition is as fast as without. One benchmark has 22 ms† for a compare-and-set.
- The latencies of Cassandra and Postgres, which are assumed.
- Sizes. We assume 4 KB for a write. Large payloads change the cost of Express and of the quorum log.
- Which workflow tasks run local activities. The server isn't told today. The worker would have to say so when it polls, or wait itself.
- Running ahead was tested with activities and signals. Children, updates and calls to other servers have the same rule, but no test yet.
- What Temporal Cloud's own log is stored on. If it is object storage, this has been answered at scale.

## What we couldn't read

This machine's network blocks most sites. The pages of AWS, WarpStream, turbopuffer, Temporal, S2, AutoMQ, Google, Microsoft, GitHub's blog, Netlify and Neon's blog, and the papers, Netherite's too, were only seen as search summaries. A second try with another tool was refused as well. Of Temporal's documentation we read the sources on GitHub, but not its [article on Cloud's storage](https://temporal.io/blog/higher-throughput-and-lower-latency-temporal-clouds-custom-persistence-layer), its forum or its talks. Before anyone decides on money, check the prices at AWS.
