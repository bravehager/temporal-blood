# Measuring speed and memory

`perf.blood` runs the SDK and the server in one process, without a network, so its times vary little:

```sh
blood build temporal.perf.main -o build/temporal-perf
build/temporal-perf replay signals 200 20
build/temporal-perf closed 1000 5
```

| | |
|---|---|
| `replay steps N R` | one workflow with N activities in turn. How long all its tasks took, then R replays of its history |
| `replay signals N R`, `replay updates N R` | the same for N signals or updates, each with a handler |
| `replay waiting N R` | the same for N signals whose handlers all still wait |
| `file KIND R PATH` | R replays of a history in a file, as binary protobuf, and how long reading it takes |
| `closed N B` | B batches of N workflows that run to their end: the time per batch, and the memory in use |
| `open N B` | the same for workflows that stay open |

To see where time goes, build with `--symbols` and use `perf record -e cpu-clock -g`. Callgrind counts each byte that is filled or copied by one instruction, so it makes those look far too slow.

## Over the network

For a worker, a client and a server in processes of their own, use [omes](../omes/README.md), with a new server and worker for every run:

```sh
omes run-scenario --run-id try1 --scenario workflow_with_single_noop_activity --duration 5s --max-concurrent 20
omes run-scenario --run-id try1 --scenario workflow_with_many_actions --iterations 8 --max-concurrent 1
omes run-scenario --run-id try1 --scenario throughput_stress --iterations 10 --max-concurrent 5 --option nexus-enabled=false --option sleep-time=10ms --option visibility-count-timeout=1s
omes run-scenario --run-id try1 --scenario out_of_order_signals --iterations 1 --max-concurrent 1 --option signals-per-workflow=300
```

omes prints no times of single workflows. For the median and the 99th percentile, log how long each iteration took, in `loadgen/generic_executor.go`. Take CPU time from `/proc/<pid>/stat` and memory from `VmHWM` in `/proc/<pid>/status`.

Two fifths of the CPU that our worker uses for `throughput_stress` goes to reading omes' messages as JSON, which is this harness and not the SDK.

## Beside the Rust SDK

`compare.py` runs our worker (`worker.blood`) and a Rust one (`rust/`) with the same workflows, server and client. Its first lines say what to build. Both use their default settings. Rust's keep up to 1000 workflows between their tasks, and ours the histories of 1000. Ours also runs with `max_cached_workflows: 0`, which keeps none.

Measured on December 30, 2026 with Rust SDK 1.4.0, on 4 cores of a 2.3 GHz Xeon, with the worker on a core of its own and our server in memory. The least and the most of three runs. That was before keeping histories became the default, with `max_cached_workflows: 1000`.

| Median time of a workflow | Ours, no histories kept | Ours, histories kept | Rust |
|---|---|---|---|
| 1 activity, 20 at once | 6.0 to 6.4 ms | 6.5 to 7.0 ms | 19 to 21 ms |
| 10 activities in turn, 20 at once | 43 to 60 ms | 35 to 44 ms | 95 to 100 ms |
| 2 signals, 1000 at once | 265 to 311 ms | 264 to 283 ms | 502 to 551 ms |
| 100 signals, 5 at once | 40 to 43 ms | 39 to 55 ms | 44 to 56 ms |
| 50 updates, 5 at once | 119 to 125 ms | 73 to 80 ms | 96 to 116 ms |
| 5 activities with 100 KB each, 10 at once | 71 to 74 ms | 52 to 63 ms | 57 to 59 ms |
| 500 activities in turn, alone | 3.0 to 3.3 s | 0.59 to 0.60 s | 0.32 to 0.39 s |

| Worker's CPU for one, and its peak memory | Ours, no histories kept | Ours, histories kept | Rust |
|---|---|---|---|
| 1 activity, 20 at once | 0.27 to 0.30 ms, 17 MB | 0.24 to 0.26 ms, 15 MB | 1.0 ms, 19 MB |
| 10 activities in turn, 20 at once | 2.3 to 2.9 ms, 29 MB | 1.8 to 2.1 ms, 31 MB | 4.7 to 5.1 ms, 21 MB |
| 2 signals, 1000 at once | 0.19 to 0.23 ms, 31 MB | 0.18 to 0.19 ms, 49 MB | 0.41 to 0.46 ms, 21 MB |
| 100 signals, 5 at once | 8.4 to 9.1 ms, 20 MB | 8.2 to 10 ms, 34 MB | 9.1 to 11 ms, 19 MB |
| 50 updates, 5 at once | 25 ms, 34 MB | 15 to 16 ms, 31 MB | 17 to 19 ms, 19 MB |
| 5 activities with 100 KB each, 10 at once | 7.1 to 7.5 ms, 67 MB | 5.2 to 6.6 ms, 42 MB | 5.7 to 5.8 ms, 36 MB |
| 500 activities in turn, alone | 1.9 to 2.1 s, 33 MB | 0.57 to 0.60 s, 40 MB | 0.31 to 0.35 s, 19 MB |

| One replay of the same history | Ours | Rust |
|---|---|---|
| 400 activities, 2405 events | 1.2 to 1.3 ms | 39 to 40 ms |
| 200 signals, 562 events | 0.35 ms | 10.6 to 10.8 ms |
| 200 updates, 1005 events | 1.3 ms | 20 ms |

- **Where ours is faster**, workflows are short, or most of the time goes to the engine. Rust's core and its SDK pass each other protobuf messages, and it runs a state machine per timer and activity.
- **Where Rust is faster**, a workflow has hundreds of tasks. Rust keeps the workflow itself between them. Ours runs its code from the start for each, even with its history kept.

Where the worker's CPU goes with 500 activities, from one profile of each:

| | Without histories | Kept |
|---|---|---|
| Decoding the history | 23% | 1% |
| Reading the decoded history into the engine | 9% | 25% |
| Running the code from its start | 11% | 37% |
| The rest of the engine | 2% | 7% |
| Everything else: gRPC, the network, answers, activities, threads, freeing memory | 55% | 30% |

So with histories kept, some 70% of the time is still spent on going through the workflow from its start: 0.4 of the 0.6 s.

## Beside Temporal's dev server

`compare.py --server` says where the server keeps its data. With `ours` it is in memory, as in the tables above. With `ours-file` and `temporal-file` it is in a new SQLite file with a write-ahead log.

Both servers with a file, our worker (histories kept) and the Rust client. The least and the most of three runs of four seconds, on December 30, 2026, with Temporal CLI's server 1.33.0. Peak memory is from one run.

| | Workflows a second, our server | Temporal's | Median time of one, ours | Temporal's | Server's CPU for one, ours | Temporal's | Server's peak memory, ours | Temporal's |
|---|---|---|---|---|---|---|---|---|
| 1 activity, 20 at once | 280 to 306 | 57 to 68 | 65 to 71 ms | 230 to 271 ms | 2.6 to 2.8 ms | 20 to 24 ms | 31 MB | 201 MB |
| 10 activities, 20 at once | 88 to 109 | 20 to 24 | 184 to 227 ms | 787 to 951 ms | 7.3 to 9.3 ms | 62 to 77 ms | 32 MB | 198 MB |
| 100 signals, 5 at once | 15 to 20 | 4.2 to 5.1 | 243 to 335 ms | 1.0 to 1.2 s | 38 to 52 ms | 300 to 379 ms | 34 MB | 182 MB |
| 50 updates, 5 at once | 17 to 22 | 9.3 to 12 | 225 to 298 ms | 423 to 535 ms | 31 to 42 ms | 154 to 191 ms | 33 MB | 215 MB |
| 5 x 100 KB, 10 at once | 34 to 46 | 18 to 22 | 219 to 294 ms | 427 to 545 ms | 16 to 22 ms | 63 to 84 ms | 38 MB | 344 MB |

- **Waits for the disk.** For a workflow with one activity Temporal has 16 to 17, counted with `strace`. Ours has 0.6 with 20 clients and 6 with one, as it commits all that came in together at once ([DESIGN.md](../../docs/DESIGN.md#storage)).
- **What is left for ours.** By profile, some 70% of the server's CPU goes to SQLite itself, and 16% of all to reading the same SQL again for every call.
- In memory, our server does some 3000 a second of the first.
