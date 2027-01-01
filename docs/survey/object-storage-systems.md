# Systems on object storage, by idea

What others have learned who keep logs, databases, tables, indexes and workflows in a bucket, and what Temporal's workload could use of it. It is the research behind [the design](../OBJECT_STORAGE.md). What Temporal needs is in [its model](temporal-model.md).

Read on 2027-01-01, in source code, specifications, papers and posts of the authors. Marks: *reported* is what we only saw in the summary of a search, or second hand. *Ours* is our conclusion or arithmetic. *Measured* is what we ran ourselves. All else was read at the link. Prices are those of us-east-1, and a month is 30 days.

## The short version

1. **Few acknowledge from a bucket.** Most systems with transactions write to a quorum of disks first and to the bucket later. Who does write to it directly uses S3 Express, or batches.
2. **Share the log, not the tree.** A mixed object for many owners makes cost follow servers. A tree of sorted files for each small part makes moving and splitting cheap.
3. **Files don't change, so names can do all the rest.** Splitting, moving and copying is a change of lists. Only the part of the log that isn't written out yet stands in the way.
4. **Whoever decides before the write needs one durable step, and whoever decides after it needs two.**
5. **Put metadata where it is small and rarely changes, and decide hard things there.** A single object with compare-and-set is enough for that, and too slow for anything else.
6. **Index what doesn't change any more.** Updates and deletes are what make indexes dear.
7. **The layout decides, not the format.** The same rows in the same format cost one reader 0.5 MB or 350 MB.

## When is a write safe, and how long does that take?

| | Acknowledged when | Time |
|---|---|---|
| [turbopuffer](https://turbopuffer.com/docs/architecture) | its log file is in the bucket, one a second for a namespace | 165 ms in the middle for 500 KB |
| [WarpStream](https://www.warpstream.com/blog/the-art-of-being-lazy-log-lower-latency-and-higher-availability-with-delayed-sequencing) | two of three Express zones have the file, *and* its control plane has ordered it | 30 ms of batching, 20 of writing, 50 of ordering |
| the same, Lightning topics | the first two alone. Order comes later | 33 ms, 50 at the 99th percentile |
| [SlateDB](https://github.com/slatedb/slatedb-benchmark/tree/901a7d2c72f41c2d11a2cdc9341cb195a3a1953c/results/0.19.0/github-52799876456) | its log object is in S3 Standard, each 100 ms | 108 and 178 ms |
| [Milliscale](https://arxiv.org/abs/2603.02108) | an append to S3 Express, one zone | 8 ms for up to 512 KB |
| [workerd's cluster mode](https://github.com/cloudflare/workerd/blob/8163594ee5ed57aa893f56ef5609473600e993f0/src/workerd/server/cluster/leader.rs#L530-L554) | a PUT, and then a GET that says it still leads | some half a second on R2 |
| [Netherite](https://www.vldb.org/pvldb/vol15/p1591-burckhardt.pdf) | its log blob, then a small one under a lease | |
| [Chorus](https://github.com/rockwotj/chorus/blob/96ec8ac7aaa5c4d306ebf31f400c6b4246c8e303/README.md) | two of three zonal buckets of Google's Rapid Storage | 1.7 and 2.7 ms, the author's figure |
| [Aurora DSQL](https://arxiv.org/abs/2607.13276) | its Journal, in two zones or more. S3 later | 7.4 ms at the 99th |
| [TiDB X](https://github.com/pingcap/docs/blob/61011770e8e2282833d7f520a515ececf3230ee5/tidb-cloud/tidb-x-architecture.md), [Neon](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/docs/walservice.md), [Restate](https://github.com/restatedev/docs-restate/blob/bcbabdde266f8e33ede244b3c3de36c86460c167/docs/references/architecture.mdx?plain=1#L108-L123), [Rivet](https://github.com/rivet-dev/rivet/blob/3219bd678fab99e168a11b2f6545e85161a8f7b1/docs/general/content/architecture.mdx), [BtrLog](https://arxiv.org/abs/2606.27051) | a quorum of disks. The bucket later | 1 ms and less for the fastest |
| [Hummock](https://github.com/risingwavelabs/risingwave/blob/412bd795f57d1afd97772698b1473954c575a2d5/docs/dev/src/design/checkpoint.md) | never for a single write. Its sources can play them again | a second |

**For us.** Clients of Temporal can't play anything again, so Hummock's way is out. A quorum of our own disks would be the fastest, and would end what makes a bucket attractive: servers that anyone can throw away. What is left is the bucket itself. Three Express zones make it nearly as fast as a database, if two things are right: [the price](#the-stores-themselves) and [the fence](#who-may-write).

**Separate the log's place from the files'.** [Socrates](https://www.microsoft.com/en-us/research/wp-content/uploads/2019/05/socrates.pdf) says why: durability doesn't need copies in fast storage, and availability doesn't need a fixed number of copies. Changing only where its log goes took its commits from 3.3 to 0.8 ms. SlateDB ([RFC 9](https://github.com/slatedb/slatedb/blob/6097b74ba36d2579313d4a3ba83890244a7b6cd4/rfcs/0009-separate-wal.md)) and Turso *(reported)* do the same.

## Who puts writes in order?

Two families. **One owner decides, then writes**: SlateDB, AutoMQ, S2, Neon, Netherite. **Anyone writes, then a coordinator decides**: WarpStream, Bufstream *(reported)*, Kafka's diskless topics. DSQL is between: whoever runs the transaction doesn't matter, but for each key one *adjudicator* says yes or no, and then the whole transaction goes to one journal.

Could a coordinator check "only if the run is still at version N"? Yes. Aiven's Inkless already does it for Kafka: its [commit](https://github.com/aiven/inkless/blob/4caf4ca8f137e80c7414bc6f24a61ad20d5fd466/storage/inkless/src/main/resources/db/migration/V14__Commit_file_coalescing.sql#L85-L310) locks a partition's row, compares each batch with the last one of its producer, and gives each its own verdict. But:

- The conflict shows after the batch, the PUT and the commit.
- The coordinator needs a store. Every one we read about has a database or a log of its own. With a bucket alone, that is a second PUT after the first *(ours)*.
- WarpStream [advises](https://docs.warpstream.com/warpstream/kafka/reference/control-plane-utilization) reducing batches from 400,000 a second on. 10,000 workflows a second with 10 commits each are 100,000 *(ours)*.
- Delayed order, the trick behind 33 ms, excludes conditions: Lightning topics refuse producers that are idempotent or transactional. A commit that can still be refused can't be acknowledged.
- A workflow's commit isn't blind, as an append is. Somebody reads the state, decides, and has to keep it at hand for the next step. That is an owner.

**For us: an owner for each workflow.** It compares in memory, before the write, and can go on from what isn't saved yet. What to take from the other family is the mixed object.

## One object for many owners

AutoMQ puts [all streams of a broker into one log](https://github.com/AutoMQ/automq/blob/1d16e88a679830e445c6f23a8a8963b0e3433191/s3stream/src/main/java/com/automq/stream/s3/wal/impl/object/DefaultWriter.java), DSQL all keys of a transaction, Elasticsearch [all shards of a node](https://github.com/elastic/elasticsearch/blob/6a50456de07daf466596f602662e880cb24341e1/x-pack/plugin/stateless/src/main/java/org/elasticsearch/xpack/stateless/engine/translog/TranslogReplicator.java) each 200 ms, and Hummock's nodes upload one file for many trees. WarpStream added 1,024 partitions and [its requests didn't change](https://www.warpstream.com/blog/minimizing-s3-api-costs-with-distributed-mmap).

Who doesn't share pays for it. workerd and [Resonate](https://github.com/resonatehq/resonate/blob/5b1a3701ab736179f8ae8387b5668b3f4fb36f8f/impl/server/core/crates/resonate-server-blob/README.md) write each object or workflow by itself. At 100 workflows a second that would be some 14 times our requests *(ours)*.

**How does one part leave a shared log?** AutoMQ: [the old owner writes that stream out](https://github.com/AutoMQ/automq/blob/1d16e88a679830e445c6f23a8a8963b0e3433191/s3stream/src/main/java/com/automq/stream/s3/S3Stream.java#L423-L510) and closes it, and the next one reads nothing of the log. If the owner is dead, one node ends the whole log and [replays it once](https://github.com/AutoMQ/automq/blob/1d16e88a679830e445c6f23a8a8963b0e3433191/s3stream/src/main/java/com/automq/stream/s3/failover/Failover.java). FoundationDB [replaces its whole write path](https://github.com/apple/foundationdb/blob/189ad2c863800f7e79d7a73c18b9fa3170b9e016/documentation/sphinx/source/kv-architecture.rst) if any part fails, and repairs none.

**For us.** This is the answer to what [our study of records](object-storage-records.md) left open. 20 medium groups at 100 workflows a second cost some $10,500 a month with a log each, and $1,900 with one for each of three servers *(ours)*. The price: a server is fenced as a whole.

## Who may write?

| | The fence | Extra requests |
|---|---|---|
| SlateDB, Lance's [MemWAL](https://github.com/lance-format/lance/blob/7cd612fd073fec5d6058bb2d8a83eaae5247565f/docs/src/format/table/mem_wal.md), ours | the next number is taken: created only if absent | none |
| AutoMQ, workerd | after each write, a look whether one still is the owner | one for each write |
| [Marlin](https://arxiv.org/abs/2508.01931) | an append says where it expects the end to be. To take a dead node's range, another appends to *its* log | none |
| Google's Rapid Storage, Azure's append blobs | a new opening, or a lease, shuts out the old writer | none |
| Neon | the generation is in every object's name, so an old owner writes where nobody reads | |

Three traps:

- **A number that was deleted is free again.** A writer that slept through the cleaning creates it and believes that it is still the owner. SlateDB had to add [a boundary](https://github.com/slatedb/slatedb/blob/6097b74ba36d2579313d4a3ba83890244a7b6cd4/rfcs/0026-garbage-collector-boundary.md#L41). Our simulations found the same twice.
- **Two of three buckets aren't one bucket.** With one away, the old owner can have its entry in one and the new owner its seal in the other. [PACE](https://arxiv.org/abs/2612.23372) runs a small consensus for it: one round for the owner, two for who takes over. Chorus keeps one object in a regional bucket that decides. Ours does that too, and needs one round: [fence_sim.py](../../harness/bucket/fence_sim.py).
- **S3's ETag is a hash of the content**, so two writers with equal bytes both think that they replaced it. Restate [adds a random number](https://github.com/restatedev/restate/blob/04914aede5427db099ccb8adbad7601b5c077e5c/crates/metadata-providers/src/objstore/optimistic_store.rs#L165-L171) to each.

**A refusal needs the fence as much as a yes.** S2 [holds back a "no"](https://github.com/s2-streamstore/s2/blob/cc107ea21944c2b1156f6393aa5687dd31b677f1/lite/src/backend/append.rs#L299-L322) that rests on an append which isn't durable. workerd's [list of what waits](https://github.com/cloudflare/workerd/blob/8163594ee5ed57aa893f56ef5609473600e993f0/site/docs-site/content/docs/guarantees.md) has reads, errors and each piece of a stream.

## Going on from what isn't saved

Netherite starts a workflow's next step before the last one is durable, and holds back what leaves the partition. That made its workflows of 3 steps 7.3 times faster in the middle. Two things to know. It runs activities in the same way, and accepts that a crash repeats several. And it [tried the same across partitions and gave it up](https://www.vldb.org/pvldb/vol15/p1591-burckhardt.pdf) (§5.3): one crash made others roll back.

Milliscale waits only for what a transaction depends on and not for all before it, and uses fewer logs. Together that cut its 99.9th percentile by 52 to 62%.

**For us.** Our server does the first. So nothing unsaved may go to another owner. Temporal's own speculative workflow tasks show that a worker can live with a task that disappears.

## Files and lists

All three trees that we read split without a copy. SlateDB gives each half [the same files and a range](https://github.com/slatedb/slatedb/blob/6097b74ba36d2579313d4a3ba83890244a7b6cd4/rfcs/0004-checkpoints.md#L685), Hummock [cuts the list at a key](https://github.com/risingwavelabs/risingwave/blob/412bd795f57d1afd97772698b1473954c575a2d5/src/storage/hummock_sdk/src/compaction_group/mod.rs#L132-L196), and Neon's children [start with the parent's list](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/docs/rfcs/032-shard-splitting.md#L125). Rivet does it by itself at a load ([split.rs](https://github.com/rivet-dev/rivet/blob/3219bd678fab99e168a11b2f6545e85161a8f7b1/engine/packages/depot-worker/src/tablet_maintainer_machine/state/split.rs)). SlateDB can also join, if the ranges don't overlap. Hummock splits above 16 MB/s and joins below 4, and looks longer before it joins, so that nothing goes back and forth.

- **The log stands in the way.** SlateDB [refuses](https://github.com/slatedb/slatedb/blob/6097b74ba36d2579313d4a3ba83890244a7b6cd4/slatedb/src/clone.rs#L184) to split while its log has data. Neon doesn't split the log at all: all shards read the same one.
- **Put a hash behind the tenant in the key from the first day.** Later it means rewriting everything. Who fixed the number of parts instead regrets it: Netherite, Restate, and Temporal.
- **One shared tree isn't the alternative.** Hummock's is many trees behind a node with a SQL database, commits once a second, and has given up its one clock for all. One manifest for 10,000 workflows a second would have to change 15 times a second and more, and be 1.6 MB each time *(ours)*.

**How many files does a read look at?** SlateDB: 8 new ones over any key, then memory waits. Hummock: up to 128 levels before writes stop. ClickHouse: slower from 1,000 parts, refused from 3,000. For a cold read SlateDB measured 23 and 48 ms with 0.94 GETs, as filters leave one file. A scan of 10 records took 71 and 135 ms with 6.7 GETs: filters by key don't help there. So a question should be one range in few files.

**Deletes without marks.** Hummock has a [watermark](https://github.com/risingwavelabs/risingwave/blob/412bd795f57d1afd97772698b1473954c575a2d5/src/storage/hummock_sdk/src/table_watermark.rs) for each part: everything before it is gone. That is our record of how far a queue is done, and it fits retention as well.

## Garbage

| | How it knows that nobody needs a file |
|---|---|
| CockroachDB's Pebble | each user puts an empty marker beside it, and who leaves [lists the others](https://github.com/cockroachdb/pebble/blob/cc74a0dc6fc2cc5f6009e608d2debcc4f0c1ae8d/objstorage/objstorageprovider/remote.go#L384) |
| WarpStream | it lists the bucket and deletes, after a delay, [what metadata doesn't know](https://www.warpstream.com/blog/taking-out-the-trash-garbage-collection-of-object-storage-at-massive-scale) |
| Neon | the control plane has to confirm that nobody newer exists |
| Ours today | the store that wrote it looks into the manifests of those who borrowed it |

The danger is always the same: a file that is uploaded and not named yet. Delays hide it, and clocks go wrong. SlateDB found one such case [by simulation](https://github.com/slatedb/slatedb/blob/6097b74ba36d2579313d4a3ba83890244a7b6cd4/rfcs/0029-gc-safe-sst-ulid-timestamps.md#L125).

**For us.** To look is simpler than to count, if each writer says up to which number its files are named or given up, and if the sweep starts over when ownership changed meanwhile. Modeled in [fence_sim.py](../../harness/bucket/fence_sim.py).

## Metadata: what does a catalog give?

Iceberg's commit is [one pointer, swapped if unchanged](https://github.com/apache/iceberg/blob/f7ea01160a741f49f429ecc1e3a88f702d302562/format/spec.md). Delta's is [the next number, created if absent](https://github.com/delta-io/delta/blob/4546d99a54fc2f868d316f65c26d4e29ce2720bc/PROTOCOL.md), which is our log. DuckLake's is a row in a SQL database. A catalog adds what others need to find a table: names, credentials, commits over several tables, requests that can be repeated. With one owner it adds nothing to correctness *(ours)*.

**How often?** Iceberg with Polaris 0.9 a second, DuckLake 80 to 92 with small changes kept in its database ([DuckLake's own benchmark](https://github.com/duckdb/ducklake-web/blob/c7339cd52ef7eca14e217673fb80f74e8fc06944/_posts/2026-04-02-data-inlining-in-ducklake.md), so a rival's). One object can be replaced some 35 times a second on S3 *(ours, from 28 ms)*, and once on R2 and Google *(the latter reported)*. Iceberg's version 4, not adopted yet, puts small commits into one file.

**For us.** No table format can be the log. Each that gets faster puts a log in front: Delta's catalog keeps small commits inline, DuckLake keeps rows in SQL, Lance has its MemWAL. A table is something to publish from what is merged anyway.

## Histories that anyone can read

*Measured* on 1 million closed runs, built from Temporal's own protobufs: 10 activities, 65 events and 11.3 KB each, in Parquet with zstd on a local disk, and requests counted. The payloads were made up from a small vocabulary. Encrypted ones hardly get smaller.

- **One row for each event**, sorted by run, with the event's protobuf as one column beside time, type and a few names. 3.9 KB a run, 7% more than the histories alone.
- **All columns' pages end at the same row, about every 16 runs.** Then the server reads a run's history with one GET of 58 KB, and after unpacking and framing it was byte for byte the `History` that the API returns, 1,000 times of 1,000.
- DuckDB counts 1.3 million events by type from 0.24 MB. One history costs it 0.53 MB. With the same rows as DuckDB writes them by default it is 350 MB.
- **An index of our own goes into the same file, before the footer.** 1.75 bytes a run, against 16 to 23 for Parquet's. For a billion runs 1.75 MB of it have to be in memory for two GETs. DuckDB and pyarrow don't mind it.
- **No `VARIANT` yet.** In the one query that we tried it was 55 times slower than JSON, and larger.

Publishing as Iceberg is 4 PUTs for a table. Version 2, as Athena doesn't read version 3 *(reported)*. We didn't read these files through an Iceberg reader in DuckDB or Athena, since DuckDB's extension couldn't be fetched here.

**Temporal's own ways.** Its cloud [exports](https://github.com/temporalio/documentation/blob/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/cloud/export.mdx) protobufs each hour, at least once, up to 24 hours late, without an index. Its example for Parquet has a row for each event too, and drops all payloads. Self-hosted archival writes an object or more for each run, $5,000 in requests for a billion.

**Deleting.** Marks for deleted rows [hide and don't erase](https://github.com/apache/iceberg/blob/f7ea01160a741f49f429ecc1e3a88f702d302562/format/spec.md). Files by day of closing go as a whole when retention ends. One person's data means rewriting a file, for cents.

## Search

*Measured*, a Tantivy index of 1 million made-up closed runs in the order of their close:

| | Values | Postings, bytes a run | Column, bytes a run |
|---|---|---|---|
| Status | 6 | 0.21 | 0.37 |
| Workflow type | 50 | 0.94 | 0.75 |
| A list of tags, 2 a run | 30 | 1.76 | 1.41 |
| Customer | 100,000 | 2.83 | 2.13 |
| Workflow ID | all | 2.98, and 6.2 for the IDs | |
| Run ID as text | all | 2.98, and 19.6 for the IDs | |
| Text of 8 words | 20,000 | 12.5 | |

Seven ordinary attributes are 7.6 bytes. All columns, and an index without run IDs and texts, are 33 bytes a run, or 33 GB for a billion. IDs cost the most, and ordinary attributes next to nothing.

- **The unit is a block of some 256 postings.** turbopuffer had blocks that followed something else, with 1.5 postings in most. Blocks of 256 took the same index [from 51.6 to 5.22 GiB](https://turbopuffer.com/blog/fts-v2-postings).
- **Nobody keeps old versions in postings.** Replaced rows are masked beside them. But with a mask the cheap count is gone: Tantivy [walks all postings](https://github.com/quickwit-oss/tantivy/blob/757207b0dd169741c081e50e376c0efc62a85874/src/query/term_query/term_weight.rs#L58-L67) as soon as a file has one deletion, and ClickHouse reads the rows.
- **What isn't indexed yet** is searched in the same way, in memory. [Chroma](https://github.com/chroma-core/chroma/blob/de23e66316caa9edbc571427c9d9e617a8abf458/rust/worker/src/execution/operators/filter.rs) builds the same index from its log, and takes everything that the log touched out of the older one *before* it combines conditions. Done after, a run is found by the status that it used to have.
- **Cold, it takes 3 to 4 trips that wait for each other**: [turbopuffer](https://turbopuffer.com/docs/architecture), [Quickwit](https://github.com/quickwit-oss/quickwit/blob/fa65761370c61d5a5ebb51a6f6d0641ef03e644c/docs/overview/architecture.md). One footer kept in memory, a dictionary in blocks and short lists inside it make it 2 or 3.
- **Filters by block don't last.** Loki had them for free text, then for fewer things, and [gives them up](https://github.com/grafana/loki/blob/49cc52b0b7befa0cfe660dafc47edb05f843e831/docs/sources/setup/upgrade/_index.md). Its documentation says that they pay from 75 TB a month. It doesn't say why they go.
- **Columns alone go far.** [Husky](https://www.datadoghq.com/blog/engineering/husky-query-architecture/) has no postings for structured fields. Of 1,000 of its queries to a file, 34 read data. turbopuffer's grouped counts went from 26 s to 0.5 when they came from a column.
- **Freshness needs no requests of its own.** Elasticsearch writes its log each 200 ms and its index files at 15 MB or 5 minutes, and searches ask the writer for the rest.

**For us.** Open and closed runs are two different problems. A closed one never changes its attributes, so it is indexed once, in the order in which people list it. Then the newest 100 need no sort, retention cuts off the end, and counts are in the dictionary. An open one changes 3 to 20 times and needs masks. None of the workflow engines that we read answers a search from an index in a bucket.

## Caches, and the tail

- **Cold caches are the tail, not commits.** In OceanBase's [Bacchus](https://www.vldb.org/pvldb/vol19/p4089-xu.pdf), a tenth of queries that missed took the 99th percentile from 10 to 94 ms. After a cold start it was hours until all was warm.
- **About one request in 8,000 stalls for seconds**, and the same one sent again answers at once ([workerd](https://github.com/cloudflare/workerd/blob/8163594ee5ed57aa893f56ef5609473600e993f0/src/workerd/server/cluster/logic/lease.rs#L21-L50)). At 66 objects a second that is one each two minutes, and in a log all behind it wait *(ours)*. WarpStream sends second tries for 2% at most, as more made overload worse. A second try of "create if absent" can lose against the first, so each object needs its writer's mark.
- **In a zone, each page is fetched once**: WarpStream has [a ring of agents](https://www.warpstream.com/blog/minimizing-s3-api-costs-with-distributed-mmap) by file.

## Too much work

WarpStream [counts what piles up](https://www.warpstream.com/blog/dealing-with-rejection-in-distributed-systems), files and bytes that aren't flushed, and not rates, and then stops reading from connections. turbopuffer refuses at 2 GB that isn't indexed. Restate lets 500 commands be unfinished and keeps a fifth of them for new requests. Neon learned from one tenant with 99% of a server's traffic that [limits belong to tenants](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/docs/rfcs/029-getpage-throttling.md#L46). SlateDB found that many small databases multiply polling and merging, and prefers parts of one.

## Sleeping things

Netherite has all timers and all IDs in memory. Orleans [groups timers by their hour](https://github.com/dotnet/orleans/blob/5fed23ed36a16202a5f38f476499f9e3effb80de/src/Orleans.Durable/DurableJobs/README.md) and loads an hour 10 minutes ahead. s2-lite has a task for each stream that goes to sleep after a minute. workerd keeps an index of alarms that may be early and never late: it is told of an earlier alarm *before* the commit, and of a later one after it.

**For us.** A timer is in the same commit as its run, so it can't be late. It should be read some minutes ahead, and the states of its runs with it.

## The stores themselves

Prices from [AWS's price file](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json) of 2026-12-14, and [Google's](https://cloud.google.com/storage/pricing):

| | 1,000 writes | 1,000 reads | A GB in, out | A GB-month |
|---|---|---|---|---|
| S3 Standard | $0.005 | $0.0004 | | $0.023 |
| S3 Express, one zone | $0.00113 | $0.00003 | $0.0032, $0.0006 | $0.11 |
| Google, one region | $0.005 | $0.0004 | | $0.020 |
| Google Rapid, one zone, to an open object | $0.000625 | $0.00002 | $0.0032, $0.0006 | $0.11 |
| R2 | $0.0045 | $0.00036 | | $0.0185 for new accounts |

- **Three Express PUTs cost less than one of Standard** up to 168 KB *(ours)*. There is no charge for another zone: two users say so ([WarpStream](https://docs.warpstream.com/warpstream/kafka/advanced-agent-deployment-options/low-latency-clusters/s3-express), [Vanlightly](https://jack-vanlightly.com/blog/2024/6/10/a-cost-analysis-of-replication-vs-s3-express-one-zone-in-transactional-data-systems)), AWS's post too *(reported)*, and the price file has none.
- **A small PUT takes** 28 and 60 ms on Standard ([SlateDB](https://github.com/slatedb/slatedb-benchmark/blob/901a7d2c72f41c2d11a2cdc9341cb195a3a1953c/results/transfer-capacity/s3/github-44962702004/result.json)), and others found 137 at the 99th *(reported)*. On Express some 6 ms in the same zone. To another zone nobody publishes it. The network alone adds [0.3 to 0.5 ms](https://arxiv.org/abs/2606.27051).
- **Appending to Express saves nothing**: each append is a PUT, and an object takes [10,000](https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-buckets-objects-append.html). Its LIST [isn't in order](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-differences.html).
- **Google's Rapid Storage is fast only with objects that stay open.** A new object for each record takes [80 to 100 ms](https://www.warpstream.com/blog/one-weird-trick-to-make-rapid-storage-40x-faster), as in a regional bucket.
- **412 means that there is one, and 409 means try again** ([conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)). A try whose answer was lost finds itself.
- **For those who host it themselves:** MinIO is [no longer maintained](https://github.com/minio/minio/blob/master/README.md). Garage [can't create only if absent](https://github.com/deuxfleurs-org/garage/blob/main-v2/doc/book/reference-manual/known-issues.md). Ceph has the code, and we didn't test it. Our tests use MinIO.

## Ideas that we leave

| | Why |
|---|---|
| Writes without an owner | two durable steps, and conflicts after the work |
| A database or a service for metadata | the only dependency is the bucket |
| One tree, or one clock, for all | nobody has kept it |
| A table format as the log | once to a hundred times a second |
| A quorum of our own disks | the fastest, and the end of servers without state. The log should be small enough to allow it later |
| Filters in place of an index | they can't count, and grow with everything |
| Leases by clock for correctness | a pause is enough to break them. For noticing they are fine |

## What we couldn't read

Blocked here: temporal.io and its forum, Kafka's wiki, and the sites of S2, Aiven, Buf, AutoMQ, Cloudflare's blog, Restate, Rivet, Neon, Turso, ClickHouse, Elastic, Quickwit, Snowflake, PingCAP, and aws.amazon.com. We used their repositories where there are any. Of Kafka's proposals we know only what others say: KIP-1150, which says that Kafka wants such topics, was accepted in March 2026, and the two with the design were still discussed in November *(reported)*. We found no code of it in Kafka's main branch. How Temporal's own cloud stores things is known to us [from its documentation](https://github.com/temporalio/documentation/blob/97e95f8ad64a376fe170a08a38f7f3ebab699354/docs/cloud/slo.mdx): several databases, a log in front that batches updates, and cheaper storage for closed histories. Nothing here ran against S3 itself.
