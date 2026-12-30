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
- Our worker keeps no workflows between tasks. It reads and replays the whole history each time, where the Go and Rust workers have a cache.
- Two fifths of the CPU that our worker uses for `throughput_stress` goes to reading omes' messages as JSON, which is this harness and not the SDK.
