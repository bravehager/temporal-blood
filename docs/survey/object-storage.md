# Object storage under a Temporal server

Could Temporal keep its state in S3 instead of Cassandra or Postgres? A study from December 2026, against server v1.33.0. No one has to act on it.

Marks on numbers: † was only seen in a search result's summary, not on the page itself. ‡ is from memory, or assumed. The rest was read at the link.

## Summary

**It works, but every write waits for the object store.** On S3 Standard a write takes 30 to 60 ms, and a workflow of 10 short activities in a row takes 2 to 3 seconds in the store alone. On Cassandra that is about 0.4. This suits approvals, nightly jobs and activities that take minutes. It ruins chains of quick steps that a person waits for.

**It is cheap only if all shards of a host share one log.** One request for each write costs $20 per million actions, more than Cassandra. One log for each shard costs $9 to $19. One log for each host costs $0.10 to $0.33 at medium and high load.

**A small quorum log in front is the better design for general use.** A write counts once two of three machines have it on disk, and S3 gets everything later. That is as fast as today's databases and keeps the bulk on S3. Neon, Restate and Rivet do it, and Temporal Cloud has a log in front of its databases. S3 Express sits between the two: 6 to 15 ms for a write, but in one zone, whose loss can lose data.

**The prototype is right in every test we have.** It is a layer behind our `Executions` service, with one log for each host, on nothing but object storage. Shards are fenced by conditional writes alone, without clocks or leases. The simulation of our whole server ends byte for byte as it does in memory. Hosts that steal shards, pause and die, on a store that loses answers and makes writes late, never lost or doubled an acknowledged write in 200 simulated runs. Its conditional writes also hold on MinIO, a real S3 server.

**In Temporal, this needs no fork, but it needs settings and care.** The store plugs in as a custom data store. A shard has to be allowed several writes at once, and new tasks have to come from memory. To make workflows fast again, fewer writes should be waited for.

**The smallest useful step for us is not a new store.** Our server answers one request at a time, so on S3 it would do about 30 writes a second, and sharing objects between writes would never happen. First let it go on with other requests while a write is on its way. That helps SQLite too. Then the prototype could become an option for quiet servers without a disk.

**Least sure of:** the real latency tails of S3 and S3 Express under steady load, and what Cassandra and Postgres really take. We measured neither.

## The napkin math

`tools/object-storage-math.py` prints this table. Its inputs are at the top of the file, with where each is from.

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

From the code of [v1.33.0](https://github.com/temporalio/temporal/tree/v1.33.0). Our own store has the same split, in `pkg/server/persistence`.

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
- We found no issue or project that puts a Temporal server on object storage. A request for FoundationDB was closed in 2026 because the team has [no capacity for another store](https://github.com/temporalio/temporal/issues/10818).

## What others do

All of them write immutable data first and then commit something small. They differ in where that small thing is, and in whether anyone waits for S3. What we say of WarpStream and turbopuffer rests on search summaries of their pages. Husky's articles, and the repositories of SlateDB, Restate, Neon, Rivet, Resonate, Delta and Iceberg, were read.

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

**Resonate** runs durable functions with one S3 object for each workflow and no owner at all. It is simple, but each workflow pays for its own PUTs.

**Delta and Iceberg** commit a table by creating the [next numbered file](https://github.com/delta-io/delta/blob/master/PROTOCOL.md), or by [swapping a pointer](https://github.com/apache/iceberg/blob/main/format/spec.md). Each allows one commit at a time for a table.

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

**Could it work?** Yes. The fence, which was the open question, holds with two conditional writes and no other service.

**At what latency and cost?**

| | A write | 10 activities in a row | Per million actions, medium load | Loses data if |
|---|---|---|---|---|
| S3 Standard | 30 to 60 ms | 2 to 3 s | about $0.30 | a region is lost |
| S3 Express, one zone | 6 to 15 ms | 0.3 to 0.7 s | about $0.50 | a zone is lost |
| Quorum log and S3 | 2 to 5 ms | 0.1 to 0.2 s | about $0.70, and disks to run | two of three machines are lost at once |
| Cassandra today | about 9 ms | about 0.4 s | about $3 | two of three machines are lost at once |

Express in three zones would close its gap at three times the price. It then needs a protocol for a majority of buckets, which this prototype doesn't have.

**What would have to change in Temporal?**

1. A custom data store that makes history and state one write, and shares one log between all shards of a process.
2. `history.shardIOConcurrency` above 1. We didn't check every place that may count on 1.
3. New tasks read from the owner's memory.
4. Fewer writes that someone waits for. The start of a workflow task needn't be durable before the worker gets it, as with speculative tasks: if it is lost, the task is given out again. With that and [eager activities](https://github.com/temporalio/temporal/blob/v1.33.0/service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go), 43 writes in a row become about 22. That halves the time on any store.
5. The same for matching's tasks. It gathers them already.

**What is the smallest useful step for us?** Split a write in two, "make it" and "wait until it is stored", and let the server answer others in between. If (d) is wanted before that, history can move to objects in the background without slowing anything.

**What are we unsure of?**

- S3's tail under steady load. The model draws each request by itself. Real stores have bad minutes, and one slow PUT holds up the whole host. SlateDB measures [108 ms](https://github.com/slatedb/slatedb-benchmark/tree/main/results/sha-8264dbeb743d/github-52644902120/workload) at the median with 100 ms windows, where our math says 84 and our measurement 131.
- Express: whether creating an object with a condition is as fast as without. One benchmark has 22 ms† for a compare-and-set.
- The latencies of Cassandra and Postgres, which are assumed.
- Sizes. We assume 4 KB for a write. Large payloads change the cost of Express and of the quorum log.
- What Temporal Cloud's own log is stored on. If it is object storage, this has been answered at scale.

## What we couldn't read

This machine's network blocks most sites. The pages of AWS, WarpStream, turbopuffer, Temporal, S2, AutoMQ, Google and Microsoft, and the papers, were only seen as search summaries. Of Temporal's documentation we read the sources on GitHub, but not its [article on Cloud's storage](https://temporal.io/blog/higher-throughput-and-lower-latency-temporal-clouds-custom-persistence-layer), its forum or its talks. Before anyone decides on money, check the prices at AWS.
