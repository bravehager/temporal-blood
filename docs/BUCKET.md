# A server on a bucket

Our server can keep everything in a bucket of an object store and nothing anywhere else. The machine that it runs on can be lost at any time. Another one starts from the bucket and goes on.

```sh
export AWS_REGION=us-east-1 AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
build/temporal-blood-server 7243 --bucket my-bucket/temporal
build/temporal-blood-server 7243 --bucket my-bucket/temporal --endpoint http://127.0.0.1:9000   # MinIO
```

What follows the slash comes before every key, so several servers can share a bucket. The bucket has to exist. Any store works that speaks S3 and has its conditional writes (`If-None-Match` and `If-Match` on `PutObject`).

## What is where

A client never sees a difference between a server that was replaced and one that wasn't, except for a lost connection and the last three rows of the second table. These are lost in Temporal's server too when it restarts.

In the bucket, as rows of the tables of Temporal's SQL persistence, in one SQLite file:

| State | Tables | If it were lost |
|---|---|---|
| Runs: state, timers, activities, children, signals and cancellations on their way | `executions` and eight tables beside it | Workflows would be gone or go wrong |
| Which run a workflow ID has | `current_executions` | Two runs could be open for one ID, and ID policies wouldn't hold |
| Request IDs | in `executions` | A repeated start, signal or update would count twice |
| Buffered events | `buffered_events` | Signals would be gone |
| History, with branches of resets | `history_node`, `history_tree` | Workflows couldn't be replayed |
| Tasks for timers and timeouts, for matching, for visibility | `timer_tasks`, `transfer_tasks`, `visibility_tasks` | Workflows would stop, or not be found |
| Matching's tasks | `tasks` | Workflows would stop until a timeout |
| What task queues know of worker deployments | `task_queue_user_data` | Tasks would go to the wrong version |
| Schedules and worker deployments | `chasm_node_maps` | They would be gone |
| Visibility, with search attributes and memos | `executions_visibility` | Lists and counts would be wrong |
| Namespaces, with what they define as search attributes | `namespaces`, `cluster_metadata_info` | Attributes would lose their names |
| Shards and who has them | `shards` | A task could get the ID of an older one |

Only in the server's memory, whatever the stores are:

| State | Why it can be lost |
|---|---|
| Runs and pages of the file, as last read | They are read again |
| Tasks that wait in matching's partitions | They come from the tables |
| What is being sent to the bucket | Nobody was told of it. See below |
| Waiting polls, and clients that wait for a result | The connection ends, and they ask again |
| Queries | The same |
| Speculative workflow tasks, and updates that no worker has accepted yet | The client gets `Unavailable` and sends the update again with the same ID |

## When an answer goes out

An object store takes tens of milliseconds for a write. The server doesn't stop meanwhile. It goes on from what isn't saved yet, and several writes are on their way at once. Only what leaves the server waits: each answer goes out once everything that the server knew when it made it is in the bucket. That holds for a task that a worker gets, and for reads. So nobody is ever told of something that a crash can undo, and there is no option to turn that off.

It is as if everything took a little longer. A crash loses what was on its way, with everything that came after it, and all of that only the server had seen.

A read waits too, although it writes nothing. A server that was paused for a while may have been replaced without knowing. If it could still answer, it would tell of the past. So it first has to write something, which it can't any more once it has been replaced. An empty answer to a poll says nothing about the past, and doesn't wait.

## How it is stored

`temporal.server.persistence.bucket` gives SQLite a disk that is in the bucket. SQLite's journal stays in memory. The disk's own log makes a commit whole.

```
manifest                the epoch, the last checkpoint, the logs since
log/<epoch>/<number>    changed pages, or a seal
pages/<epoch>.<number>  pages of the file, and leaves that say where pages are
root/<epoch>.<number>   where the leaves are, and how much of each object is in use
```

- **The log.** The pages that a pass changed go into one object. It is created only if there is none by its number. A pass is saved once its object is there and all before it are. While as many writes are on their way as may be, passes share the next object.
- **Checkpoints.** After 16 MB of changes, the changed pages go to an object of pages and the manifest is replaced. Then what nobody needs is deleted. If less than half of an object of pages is in use, the rest of it moves to a new one. The disk itself needs only the manifest, the root and up to about 32 MB of log to start. How much there is in the database makes no difference: 0.2 to 0.3 seconds at 46 MB, 115 MB and 1 GB, with a bucket on the same machine. After a crash under load a start takes longer, some 10 seconds, since the new server first does the tasks again that were done in the last half minute and not deleted yet.
- **Taking over.** A server that starts first ends the log of the one before it: it creates the next objects of that log itself, as seals. The log ends at its first seal. The former server can't save anything beyond, since it would need that number, and so it can't answer anyone. Then the new server replaces the manifest, if nobody else has. A server that finds a seal in its log stops.
- **No clocks.** Nothing above depends on what time it is or on how long something takes. A server can be paused for a week between any two of its instructions.
- **What stays forever.** The first seal of each log, some 40 bytes for each time that a server has started. A former server that was paused could still create an object by that number.

What we need the object store to promise is listed at the top of `pkg/server/persistence/objects/objects.blood`, with where AWS says so.

## What to know before using it

- **One server at a time.** Starting a second one on the same bucket and prefix replaces the first, whose program ends. Clients have to find the new one, for instance through a load balancer.
- **Memory for the pages in use.** A page that isn't in memory is read from the bucket, and the whole server waits for it. It keeps 256 MB of them (`cache_bytes`). With a database of 1 GB that wasn't enough, and it did a fifth of the work.
- **More polls.** Every task that a worker gets waits for a write to the bucket. A worker with five polls for workflow tasks, the default of several SDKs, then gets few new workflows a second. Raise the number of polls, or let the SDK scale it.
- **When the bucket doesn't answer,** nothing leaves the server. After 30 seconds it drops all connections and starts again from the bucket, and it keeps trying. It goes on unless another server has taken the bucket since.
- **Time comes from the machine.** As with Temporal's servers, a timer is due by the clock of whichever machine runs the server.
