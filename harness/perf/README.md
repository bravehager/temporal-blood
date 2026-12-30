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

What isn't comparable:

- Our server keeps everything in memory, and has no frontend, history and matching apart. Temporal's dev server writes to SQLite.
- Two fifths of the CPU that our worker uses for `throughput_stress` goes to reading omes' messages as JSON, which is this harness and not the SDK.

## Beside the Rust SDK

`compare.py` runs our worker (`worker.blood`) and a Rust one (`rust/`) with the same workflows, server and client. Its first lines say what to build. Both use their default settings.

Measured in December 2026 with Rust SDK 1.4.0, on 4 cores of a 2.3 GHz Xeon, with the worker on a core of its own. The least and the most of two or three runs. "Fixed" is our worker once [the slow reader of events](../../docs/BLOOD_BUGS.md#4-a-match-clears-room-for-every-arm) is.

| Half of the workflows take at most | Ours | Ours, fixed | Rust |
|---|---|---|---|
| 1 activity, 20 at once | 7.0 to 7.5 ms | 6.0 to 6.2 ms | 25 to 27 ms |
| 10 activities in turn, 20 at once | 93 to 118 ms | 65 to 71 ms | 153 to 163 ms |
| 500 activities in turn | 6.3 to 6.6 s | 3.3 s | 4.7 to 5.0 s |
| 100 signals, 5 at once | 45 to 49 ms | 41 to 51 ms | 45 to 50 ms |
| 50 updates, 5 at once | 372 to 674 ms | 184 to 208 ms | 153 to 154 ms |
| 2 signals, 1000 at once | 339 to 364 ms | not measured | 573 to 642 ms |
| 5 activities with 100 KB each, 10 at once | 123 to 127 ms | 116 to 119 ms | 86 to 92 ms |

| CPU of the worker per workflow, and its peak memory | Ours | Ours, fixed | Rust |
|---|---|---|---|
| 1 activity | 0.37 to 0.38 ms, 18 MB | 0.28 to 0.30 ms, 17 MB | 1.2 to 1.3 ms, 19 MB |
| 10 activities | 4.8 to 5.9 ms, 31 MB | 3.4 to 3.7 ms, 32 MB | 7.4 to 7.8 ms, 23 MB |
| 500 activities | 5.2 to 5.4 s, 33 MB | 2.2 s, 31 MB | 3.5 to 3.7 s, 56 MB |
| 100 signals | 9.5 to 10.2 ms, 25 MB | 8.9 to 10.2 ms, 23 MB | 9.3 to 10.0 ms, 23 MB |
| 50 updates | 76 to 125 ms, 46 MB | 38 to 42 ms, 57 MB | 27 ms, 24 MB |
| 1000 at once | 0.28 to 0.35 ms, 79 MB | not measured | 0.52 to 0.54 ms, 21 MB |
| 5 x 100 KB | 12.4 to 12.6 ms, 96 MB | 11.5 to 11.9 ms, 90 MB | 8.0 to 8.6 ms, 37 MB |

| One replay of the same history | Ours | Ours, with reading it | The same, fixed | Rust |
|---|---|---|---|---|
| 400 activities, 2405 events | 1.2 to 1.3 ms | 14 ms | 3.6 ms | 39 to 40 ms |
| 200 signals, 562 events | 0.35 ms | 2.9 ms | 0.7 ms | 10.6 to 10.8 ms |
| 200 updates, 1005 events | 1.3 ms | 6.7 to 7.1 ms | 2.3 to 2.5 ms | 20 ms |

The Rust replayer gets its histories already read, so the first column is the fair one.

- **Where ours wins**, workflows are short, or the time is spent in the engine. Rust's core and its SDK pass each other protobuf messages, and it runs a state machine per timer and activity.
- **Where Rust wins**, the history is long or its payloads are large, and there are many tasks. Rust keeps a workflow between its tasks and gets only the new events. Ours reads and replays all of it for every task.
