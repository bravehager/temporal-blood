# How many random tests of one workflow finish in a minute?

A property test runs a workflow again and again with random input and random failures, and checks what must hold each time. The more cases it tries, the more it finds.

## The method

1. **One workflow, the same in each language.** An order reserves stock, charges, waits an hour and ships. It undoes its steps if it fails or the customer cancels. Each case has a random order, activities that fail up to three times or for good, and in half of the cases a cancellation at a random minute. The test checks that no order is left half done.
2. **Each language uses its own SDK, its usual library for random tests, and Temporal's dev server with time skipping.** The libraries are Hypothesis, rapid and proptest. temporal-blood uses `temporal.testing.check` and its own server, which is in the test's process.
3. **Everything is compiled first. Then the whole test command is timed,** start-up included, for a number of cases that takes about a minute. The result is the cases divided by the time.
4. **Three rounds on each of three GitHub machines with 4 cores.** In each round, every setup has its turn, in random order, and the median counts. GitHub hands out different processors. We quote the machine where temporal-blood's lead over Python is the middle one, and show all three.
5. **Each setup has the settings that were fastest for it.** They are in its folder, in [run.py](run.py) and in [dev-server.sh](dev-server.sh): one dev server for each core, with 40 to 80 orders at once on each. The dev server fires timers sooner than by default and collects garbage less often, which makes it faster.

The code: [Python](python), [Go](go), [Rust](rust), [Blood](blood). The versions: [versions.json](versions.json) and [Cargo.lock](rust/Cargo.lock).

## The result

[TESTING.md](../../docs/TESTING.md#random-tests) has the numbers that we quote. All three machines, in tests a minute:

| Processor | Python | Go | Rust | temporal-blood |
|---|---|---|---|---|
| AMD EPYC 7763 | 1,700 | 2,300 | 2,300 | 160,000 |
| **AMD EPYC 9V74** | **2,100** | **2,900** | **3,100** | **220,000** |
| AMD EPYC 9V45 | 2,100 | 3,200 | 3,300 | 350,000 |

GitHub measures it every week and shows the table in the summary of [each run](https://github.com/bravehager/temporal-blood/actions/workflows/benchmark.yml).

## What it doesn't show

- **It compares whole test setups, not servers.** Language, library, SDK and server all take their part. With the dev server, most of the time is the server's.
- **Our server isn't Temporal's.** It is written to behave the same, and [tests compare the two](../../docs/TESTING.md#conformance).
- **`check` only tests workflows written in Blood,** and its number is with `--release`. The default build is about a quarter as fast.
- **Not every case is exactly the same work.** Hypothesis and rapid prefer small values, so their orders have about a tenth fewer attempts of activities. That favors them.
- **Rust's SDK has no option for time skipping yet.** The test sets it in requests of its own.

## Run it

```sh
benchmarks/testing/run.py
```

It takes about 20 minutes, most of it with all cores busy. You need Python, Go, Rust and Blood in the versions named above. The report goes to `build/benchmark/report.md`. `--rounds 1 --seconds 10` is a quick try.
