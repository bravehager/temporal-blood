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

`compare.py` runs our worker (`worker.blood`) and a Rust one (`rust/`) with the same workflows, server and client. Its first lines say what to build. Both use their default settings.

Measured on December 30, 2026 with Rust SDK 1.4.0, on 4 cores of a 2.3 GHz Xeon, with the worker on a core of its own and our server in memory. The least and the most of two runs.

| | Median time of a workflow, ours | Rust | Worker's CPU for one, ours | Rust | Worker's peak memory, ours | Rust |
|---|---|---|---|---|---|---|
| 1 activity, 20 at once | 5.5 ms | 17 ms | 0.22 to 0.23 ms | 0.84 ms | 17 MB | 19 MB |
| 10 activities in turn, 20 at once | 45 to 47 ms | 79 to 80 ms | 2.3 to 2.4 ms | 4.0 ms | 32 MB | 21 MB |
| 2 signals, 1000 at once | 254 to 294 ms | 544 to 614 ms | 0.19 to 0.21 ms | 0.43 to 0.50 ms | 29 MB | 21 MB |
| 100 signals, 5 at once | 39 ms | 40 ms | 8.4 to 8.6 ms | 8.0 ms | 23 MB | 18 MB |
| 50 updates, 5 at once | 155 to 232 ms | 86 to 93 ms | 36 to 42 ms | 15 to 16 ms | 55 MB | 19 MB |
| 5 activities with 100 KB each, 10 at once | 92 to 113 ms | 63 ms | 10 to 11 ms | 6.3 ms | 98 MB | 34 MB |
| 500 activities in turn, alone | 2.8 to 2.9 s | 0.3 s | 1.8 to 1.9 s | 0.27 to 0.30 s | 31 MB | 19 MB |

| One replay of the same history | Ours | Rust |
|---|---|---|
| 400 activities, 2405 events | 1.2 to 1.3 ms | 39 to 40 ms |
| 200 signals, 562 events | 0.35 ms | 10.6 to 10.8 ms |
| 200 updates, 1005 events | 1.3 ms | 20 ms |

- **Where ours is faster**, workflows are short, or all the time goes to the engine. Rust's core and its SDK pass each other protobuf messages, and it runs a state machine per timer and activity.
- **Where Rust is faster**, a workflow has many tasks, or large payloads. Rust keeps a workflow between its tasks and gets only the new events, now that our server has sticky queues. Our worker reads and replays all of the history for every task.

## Beside Temporal's dev server

Both keep their data in a new SQLite file (`compare.py --server ours-file` and `temporal-file`), with our worker. Two runs of each, with Temporal CLI's server 1.33.0.

| | Workflows a second, our server | Temporal's | Server's CPU for one, ours | Temporal's | Server's peak memory, ours | Temporal's |
|---|---|---|---|---|---|---|
| 1 activity, 20 at once | 39 | 33 | 13 ms | 27 ms | 32 MB | 190 MB |
| 10 activities, 20 at once | 8.5 to 8.7 | 9.7 to 10.5 | 62 ms | 90 to 98 ms | 32 MB | 189 MB |
| 100 signals, 5 at once | 2.6 to 2.8 | 3.3 to 4.0 | 209 to 221 ms | 280 to 330 ms | 33 MB | 178 MB |
| 50 updates, 5 at once | 3.3 | 2.6 | 194 ms | 327 to 353 ms | 33 MB | 182 MB |
| 5 x 100 KB, 10 at once | 9.4 to 10.2 | 12.4 to 13.6 | 66 to 70 ms | 88 to 100 ms | 45 MB | 321 MB |

Ours uses less CPU and memory in all of them, but gets less done in three of the five. In memory, the same server does 3500 a second of the first.
