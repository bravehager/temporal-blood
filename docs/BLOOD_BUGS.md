# Bugs found in Blood

Bugs in Blood 0.0.30 that we ran into, as reports ready to file at [anomalyco/blood](https://github.com/anomalyco/blood/issues). None is filed yet. When one is, link it here, and remove it once the version we use has the fix. Each example was run again with 0.0.30, and its numbers are from then. Those of our own code ("in our case") are from 0.0.28. The links to Blood's source are to 0.0.26, where we found the first two.

| Bug | What it means for us |
|---|---|
| [Values in a `Mutex` are never freed](#1-values-in-a-mutex-are-never-freed) | Tests on `--engine vm` run out of memory sooner |
| [Memory for fibers is never given back](#2-memory-for-fibers-is-never-given-back) | The same, for tests with many short forks |
| [A closure is refused in a layer](#3-a-closure-is-refused-in-a-layer) | `temporal.all` has to go in a function of its own, as [DEFINITIONS.md](DEFINITIONS.md) says |
| [A `match` clears room for every arm](#4-a-match-clears-room-for-every-arm) | `tools/split_oneof_readers.py` has to change what bproto writes. Without that, reading a history takes five times as long |
| [Nothing says whether forks run at the same time](#5-nothing-says-whether-forks-run-at-the-same-time) | `has_threads` in `pkg/temporal/workflow_tasks.blood` compares a limit with 64, a number inside Blood |
| [bsqlite plans the same SQL again on each call](#6-bsqlite-plans-the-same-sql-again-on-each-call) | A sixth of the server's CPU with a file. Statements could be kept by hand, but they are linear, so the stores would be harder to read |
| [bsqlite refuses everything after a full disk](#7-bsqlite-refuses-everything-after-a-full-disk) | After a commit that fails, the server has to open its file again. It does (`Commits` in `pkg/temporal/server/sqlite/persistence.blood`), since its memory is then ahead of the file anyway |
| [bproto makes a message as large as the largest part of its `oneof`](#8-bproto-makes-a-message-as-large-as-the-largest-part-of-its-oneof) | `tools/box_large_events.py` has to put the four largest kinds of `HistoryEvent` in a box. Without that, each event takes 3.4 KB instead of 1.2, and a simulation a fifth longer |
| [`..` in a layer leaves out `priv` operations](#9--in-a-layer-leaves-out-priv-operations) | `Activity.OnMachine` in `pkg/temporal/machine.blood` and `Activity.WithRunners` in `pkg/temporal/code_runners.blood` have to name each one. A new one that is forgotten there does nothing in programs with `temporal.Host` |
| [`--seeds` starts a process for each seed](#10---seeds-starts-a-process-for-each-seed) | Not a bug but a wish. 500 seeds of `simulate` use one core, and spend half of the time starting processes |
| [An edit in a layer has everything checked again](#11-an-edit-in-a-layer-has-everything-checked-again) | After an edit in an activity or a workflow with handlers, a test takes 14 s in a project of 11 activities, or 5 if `blood check` has run there before. After one in a plain function it takes 1.6 |
| [Small blocks that another thread frees aren't used again](#12-small-blocks-that-another-thread-frees-arent-used-again) | Found in an experiment with a server that keeps its records in a bucket. It grew by 20 KB for each closed workflow, until the thread that made the records freed them too |
| [An `assert` or a trap in a property isn't made smaller](#13-an-assert-or-a-trap-in-a-property-isnt-made-smaller) | A wish. `temporal.testing.check` runs the cases in a second process, and each try for a smaller one in a process of its own (`pkg/temporal/testing/property.blood`) |
| [`verify.property` uses one core](#14-verifyproperty-uses-one-core) | A wish. It is why a property is a function with `@derive(temporal.testing.Property)` and not a closure: a type can go to another thread |
| [A derive can't write a test](#15-a-derive-cant-write-a-test) | A wish. A property that is a function with a derive needs a `test` beside it that only calls it |
| [Two pieces of code can't take turns on one thread](#16-two-pieces-of-code-cant-take-turns-on-one-thread) | A wish. The client of a simulated workflow has a thread of its own, though it never runs at the same time as the simulation. A case with one takes about 40% longer on four cores |

## 1. Values in a `Mutex` are never freed

Title: [compiler] On `--engine vm`, a value held in a `Mutex` is never reclaimed once the lock is used, so tests are refused at the 64 MiB cap

Labels: `bug`, `compiler`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
Both tests allocate the same 20,000 short-lived 8 KiB vectors, one at a time. Only the second puts each one in a `Mutex`.

`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main" }
```

`main.blood`:

```blood
namespace repro

pub fn main() -> u8 { 0 }

test "vec" (seed: u64, mut t: std.Tape) {
    for i in 0..20_000 {
        let v = Vec.filled(1024, i)
        assert v.len() == 1024
    }
}

test "vec in a mutex" (seed: u64, mut t: std.Tape) {
    for i in 0..20_000 {
        let m = std.sync.Mutex.new(Vec.filled(1024, i))
        assert m.with { v => v.len() } == 1024
        let _ = std.sync.Mutex.into_inner(move m)
    }
}
```

**Command**
```sh
blood test --engine vm
```

**Expected vs actual**
- Expected: both tests pass. At most one vector is live at a time, and #4883 made the VM reclaim dropped values.
- Actual: `vec` passes and `vec in a mutex` is refused (exit 2):

```
query-v2 test scope=workspace
repro.vec (depth 0, Direct) vm
  pass cases=8
repro.vec in a mutex (depth 0, Direct) vm
  gap cases=0: VM byte cap spent (67108864)
refused repro.vec in a mutex: VM byte cap spent (67108864)
listed=0 picked=2 executed=1 passed=1 failed=0 skipped=0 refused=1
```

The Mutex test passes at 7,875 iterations and is refused at 8,000, which is about 8.4 KB kept per 8 KiB vector.

Variations, all on `--engine vm`:
- Without the `m.with` call, 20,000 iterations pass.
- If `m.with` takes the vector out (`std.mem.replace(mut v, [])`) before `into_inner`, 128,000 iterations pass. This works as a workaround.
- With a `u64` in the Mutex instead of a vector, about 300 bytes are still kept per Mutex.
- A Mutex in a layer's `let`, with the layer provided anew on each iteration, is refused too. The same layer with a plain `Vec` passes.

Native runs are not affected: peak RSS stays at about 2.7 MB over 400,000 iterations.

**Cause**
Locking takes the addresses of the Mutex's cells. `AtomicAddr` [calls `heap_expose_cell`](https://github.com/anomalyco/blood/blob/5e39bf1df33b6f948a10ad29dc8060682bf0233d/compiler/eval/interp.blood#L3548-L3553), which [sets `h.exposed[k]`](https://github.com/anomalyco/blood/blob/5e39bf1df33b6f948a10ad29dc8060682bf0233d/compiler/eval/value.blood#L495-L502). The collector then [pins and marks every exposed cell as a root](https://github.com/anomalyco/blood/blob/5e39bf1df33b6f948a10ad29dc8060682bf0233d/compiler/eval/value/gc.blood#L1020-L1026). Apart from truncating the table, nothing clears the flag, so the cell and what it refers to stay live after `into_inner` or the end of the Mutex's scope. These two files and the `AtomicAddr` arm are the same on `dev` at 047ca00e8c (read, not run).

Related: #4050 (closed by #4883), #9310.

**Kind**
- Rejected code that should be accepted

## 2. Memory for fibers is never given back

Title: [compiler] On `--engine vm`, the 1,024 bytes reserved for each fiber are never given back, so tests with many short forks are refused at the 64 MiB cap

Labels: `bug`, `compiler`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main" }
```

`main.blood`:

```blood
namespace repro

pub fn main() -> u8 { 0 }

test "yield" (seed: u64, mut t: std.Tape) {
    for _ in 0..100_000 { std.tasks.fiber_yield() }
}

test "spawn and join" (seed: u64, mut t: std.Tape) {
    for _ in 0..100_000 {
        let id = std.tasks.fiber_spawn({ => () })
        std.tasks.fiber_join(id)
    }
}

test "fork and join" (seed: u64, mut t: std.Tape) {
    provide { std.tasks.SimClock, std.tasks.Tasks.Deterministic } {
        for i in 0..20_000 {
            scope {
                let a = fork { i }
                let _ = a.join_ok()
            }
        }
    }
}
```

**Command**
```sh
blood test --engine vm
```

**Expected vs actual**
- Expected: all three tests pass. Each child is joined before the next one starts, so at most two fibers are live.
- Actual: `yield` passes and the other two are refused (exit 2):

```
query-v2 test scope=workspace
repro.fork and join (depth 0, Direct) vm
  gap cases=0: VM byte cap spent (67108864)
repro.spawn and join (depth 0, Direct) vm
  gap cases=0: VM byte cap spent (67108864)
repro.yield (depth 0, Direct) vm
  pass cases=8
refused repro.fork and join: VM byte cap spent (67108864)
refused repro.spawn and join: VM byte cap spent (67108864)
listed=0 picked=3 executed=1 passed=1 failed=0 skipped=0 refused=2
```

The bare spawn and join passes at 65,000 iterations and is refused at 66,000, which is about 1,024 bytes each. A `scope` with one `fork` keeps about 4,550 bytes, so it is refused between 14,500 and 14,750 iterations.

**Cause**
`fiber_entry` [reserves `FIBER_SPAWN_BYTES`](https://github.com/anomalyco/blood/blob/5e39bf1df33b6f948a10ad29dc8060682bf0233d/compiler/eval/vm_fibers.blood#L433) for each spawn, and nothing refunds it when the fiber ends, although the fiber's slot is reused. #4883 lists this as a known limit. It accounts for 1,024 of the 4,550 bytes per scope and fork; I have not traced the rest.

Related: #4050 (closed by #4883), #11131 (timer fibers that outlive their wait).

**Kind**
- Rejected code that should be accepted

## 3. A closure is refused in a layer

Title: [compiler] A closure passed straight to a call is refused as "unsupported closure" in a layer operation that returns `str`

Labels: `bug`, `compiler`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
The same call works in a function, and in a layer operation that returns `u64`. In one that returns `str` it is refused.

`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main" }
```

`main.blood`:

```blood
namespace repro

pub fn main() -> u8 { 0 }

fn each<T, U>(xs: [T], f: T -> U) -> Vec<U> {
    let out: Vec<U> = []
    for x in xs { out.push(f(x)) }
    out
}

fn joined() -> str { std.text.join(each(["a", "b"]) { x => "$x!" }, " ") }

test "in a function" { assert joined() == "a! b!" }

service Names { fn count() -> u64; fn joined() -> str; }

layer Names.Live: Names {
    fn count() -> u64 { (each(["a", "b"]) { x => "$x!" }).len() }
    fn joined() -> str { "" }
}

test "in a layer, returning u64" { provide { Names.Live } { assert Names.count() == 2 } }

layer Names.Refused: Names {
    fn count() -> u64 { 0 }
    fn joined() -> str { std.text.join(each(["a", "b"]) { x => "$x!" }, " ") }
}

test "in a layer, returning str" { provide { Names.Refused } { assert Names.joined() == "a! b!" } }
```

**Command**
```sh
blood test
```

**Expected vs actual**
- Expected: all three tests pass. The closure captures nothing and goes straight into a parameter written `f: T -> U`, as the message asks.
- Actual: the first two pass, and the last one is refused:

```
query-v2 test scope=workspace
repro.in a layer, returning str (depth 0, Direct) unprepared
refused repro.in a layer, returning str: [access] unsupported closure: a closure or function can be stored or returned only as a `fn(T) -> R`, and only if it captures nothing: `let f: fn(u64) -> u64 = { x => x + 1 }`. A closure that captures goes straight into a call whose parameter is written `f: T -> R`, without `move` or `mut`. If it moves a captured value, let it move a `.clone()`, or move the value outside the closure. Wrap a generic function: `{ x => my_fn(x) }` (repro:repro.Names.Refused) at main.blood:26:64 (expr 16)
  --> main.blood:26:64
   |
26 |     fn joined() -> str { std.text.join(each(["a", "b"]) { x => "$x!" }, " ") }
listed=0 picked=3 executed=2 passed=2 failed=0 skipped=0 refused=1
```

Putting the call in a function of its own, as `joined` does here, works around it. I have not looked for the cause.

**Kind**
- Rejected code that should be accepted

## 4. A `match` clears room for every arm

Title: [compiler] A function clears a temporary for every `match` arm that moves a payload out of a field, whichever arm runs

Labels: `bug`, `compiler`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
`python3 gen.py 60 > repro.blood` writes a function with 60 arms. Each takes the old payload out of the same field, changes it and puts it back. That is what bproto writes for a `oneof`.

`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main", caps: [.Stdio] }
```

`gen.py`:

```python
import sys
arms = int(sys.argv[1])
print("namespace repro\n")
print("struct Part { " + ", ".join(f's{i}: str = ""' for i in range(60)) + " }")
print("enum Any { " + ", ".join(f"P{i}(Part)" for i in range(arms)) + " }")
print("""struct Event { any: Option<Any> = .None }
enum Bad { Bad }
fn merge(move was: Part, n: u64) -> Part fails { Bad } {
    let out = was
    if n > 1_000_000 { fail .Bad }
    out.s0 = "x"
    out
}
@inline(never)
fn read(move was: Event, n: u64) -> Event fails { Bad } {
    let out = was
    match n % ARMS {""".replace("ARMS", str(arms)))
for i in range(arms):
    print(f"""        {i} => match out.any {{
            .Some(.P{i}(base)) => {{ let got = merge(move base, n)?; out.any = .Some(.P{i}(got)) }},
            _ => {{ let got = merge(Part {{}}, n)?; out.any = .Some(.P{i}(got)) }},
        }},""")
print("""        _ => {},
    }
    out
}
pub fn main() needs { std.sys.Stdio } fails { Bad } {
    let from = std.perf.now_ns()
    let some = 0u64
    for i in 0..200_000u64 { if read(Event {}, i)?.any.is_some().black_box() { some += 1 } }
    std.sys.Stdio.eprintln("$some calls, ${(std.perf.now_ns() - from) / 200_000} ns each")
}""")
```

**Expected vs actual**
- Expected: one arm runs per call, so a call takes about as long with 60 arms as with one.
- Actual, with `blood build repro.main`, two runs each:

| Arms | Time per call | Calls of `memset` in `read` |
|---|---|---|
| 1 | 268 and 272 ns | 2 |
| 4 | 335 and 338 ns | 12 |
| 15 | 631 and 658 ns | 45 |
| 60 | 3150 and 3162 ns | 181 |

With each arm's work in an `@inline(never)` function of its own, a function with 60 arms takes about 290 ns.

In our case it is the reader of `HistoryEvent`, which bproto wrote for a `oneof` of 60 messages. A history of 2400 events, with 26 bytes each, takes 15 ms to read. With each arm in its own function it takes 2.8 ms. With what bproto of 0.0.26 wrote, gdb counted 62 calls of `memset` with 2,936 bytes for each event. Two fixes are possible: clear a temporary only in the arm that uses it, or have bproto write a function per arm.

**Cause**
Seen in the machine code: the function begins with a row of `memset` calls, one per temporary, each as large as the field. Not traced in the compiler.

**Kind**
- Slow code

## 5. Nothing says whether forks run at the same time

Title: [std] A program can't tell threads on one CPU from forks that take turns

Labels: `enhancement`, `std`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main", caps: [.Stdio, .Scheduler] }
```

`repro.blood`:

```blood
namespace repro

priv fn show(name: str) needs { std.tasks.Tasks, std.sys.Stdio } {
    std.sys.Stdio.eprintln("$name: width ${std.tasks.Tasks.width()}, carrier_limit ${std.tasks.Tasks.carrier_limit()}")
}

pub fn main() needs { std.sys.Stdio } {
    provide { std.tasks.PoolTasks } { show("PoolTasks") }
    provide { std.tasks.Tasks.Deterministic } { show("Deterministic") }
}
```

`blood build repro.main -o repro`, then `taskset -c 0 ./repro`.

**Expected vs actual**
- Expected: some operation of `std.tasks.Tasks` tells the two apart. A fork that waits for another one that was forked later is fine on `PoolTasks`, and never ends on `Tasks.Deterministic`.
- Actual: `width` is 1 for both. It says how many tasks run at once, which is a different question. Only `carrier_limit` differs, 254 and 64, and its documentation gives the 64 as a fact about two schedulers, not as a sign of anything.

```
PoolTasks: width 1, carrier_limit 254
Deterministic: width 1, carrier_limit 64
```

In our case a worker asked for `width() > 1`, and so turned off what needs threads in every container with one CPU.

**Cause**
None. An operation such as `Tasks.can_block() -> bool` would do: whether a fork can wait for one that comes after it.

**Kind**
- Missing in `std`

## 6. bsqlite plans the same SQL again on each call

Title: [bsqlite] `exec_params` and `query_params` parse and plan the same SQL on every call

Labels: `bug`, `performance`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
`package.blood`:

```blood
Package {
    name: "repro", version: "0.1.0", entry: "repro.main", caps: [.Clock, .Fs, .Random, .Stdio]
    deps: [Dep { name: "bsqlite", source: .Blood, caps: [.Clock, .Fs, .Random, .Stdio] }]
}
```

`repro.blood`:

```blood
namespace repro

const N: u64 = 20_000
const SQL: str = "UPDATE t SET next = ?, data = ?, state = ?, version = ? WHERE shard = ? AND namespace = ? AND workflow = ? AND run = ? AND version = ?"

priv fn params() -> Vec<bsqlite.OwnedVal> {
    [bsqlite.OwnedVal.Int(5), bsqlite.OwnedVal.text("data"), bsqlite.OwnedVal.text("state"), bsqlite.OwnedVal.Int(1), bsqlite.OwnedVal.Int(1), bsqlite.OwnedVal.text("default"), bsqlite.OwnedVal.text("w"), bsqlite.OwnedVal.text("r"), bsqlite.OwnedVal.Int(1)]
}

priv fn end(move st: bsqlite.Statement, mut d: bsqlite.Database) needs { std.sys.Fs } {
    match bsqlite.Statement.finish(move st, mut d) {
        .WrongOwner(other) => end(move other, mut d),
        .Closed | .Failed(_) => {},
    }
}

priv fn times(mut d: bsqlite.Database) -> (u64, u64) needs { std.sys.Fs } fails { bsqlite.Error } {
    let _ = d.exec("CREATE TABLE t (shard INTEGER NOT NULL, namespace TEXT NOT NULL, workflow TEXT NOT NULL, run TEXT NOT NULL, next INTEGER, data TEXT, state TEXT, version INTEGER, PRIMARY KEY (shard, namespace, workflow, run))")?
    let _ = d.exec("INSERT INTO t VALUES (1, 'default', 'w', 'r', 1, '', '', 1)")?
    let _ = d.exec("BEGIN")?
    let values = params()
    let from = std.perf.now_ns()
    for _ in 0..N { let _ = d.exec_params(SQL, values.view_of())? }
    let each = std.perf.now_ns() - from
    let st = d.prepare(SQL)?
    from = std.perf.now_ns()
    let done = try {
        for _ in 0..N {
            for i in 0..values.len() { st.bind((i + 1).to_u32(), values[i])? }
            let _ = st.step(mut d)?
            st.reset(mut d)?
        }
    }
    let once = std.perf.now_ns() - from
    end(move st, mut d)
    done?
    let _ = d.exec("COMMIT")?
    (each / N, once / N)
}

pub fn main() needs { std.sys.Stdio } fails { bsqlite.Error } {
    provide { std.sys.MemFs } {
        let d = bsqlite.Database.open_rw("/t.db")?
        let got = try times(mut d)
        bsqlite.Database.close(move d)
        let (each, once) = got?
        std.sys.Stdio.eprintln("exec_params: $each ns a call. Prepared once: $once ns a call.")
    }
}
```

`blood pkg lock`, `blood build repro.main -o repro` and `./repro`.

**Expected vs actual**
- Expected: the second call with the same SQL takes about as long as a statement that is prepared once, because the connection keeps the last few plans. Many SQLite drivers do that.
- Actual, three runs: 14.4 to 15.3 us a call with `exec_params`, and 6.5 to 6.7 us with one `Statement`.

In our case the stores make a few dozen different calls, over and over. By profile, 16% of the server's CPU goes to parsing and planning them. A `Statement` for each would avoid that. But it is linear, needs the connection for `step`, `reset` and `finish`, and has to be ended on every path.

**Cause**
`exec_params` calls `prepare` and ends the statement again. `query_params` parses the text in `statement_with_key`. Neither looks for a plan it has made before.

**Kind**
- Slow code

## 7. bsqlite refuses everything after a full disk

Title: [bsqlite] After one `Error.Full`, a connection answers `Error.Io` for good

Labels: `bug`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
`package.blood`:

```blood
Package {
    name: "repro", version: "0.1.0", caps: [.Clock, .Fs, .Random, .Stdio]
    deps: [Dep { name: "bsqlite", source: .Blood, caps: [.Clock, .Fs, .Random, .Stdio] }]
}
```

`repro.blood`:

```blood
namespace repro

priv fn said(r: Result<i64, bsqlite.Error>) -> str { match r { .Ok(_) => "ok", .Err(e) => "$e" } }

test "a full disk that has room again" {
    provide { std.sim.SimTapeStore, std.sim.SimDisk, std.sys.SimFs } {
        let d = bsqlite.Database.open_rw("/t.db")?
        let all: Vec<str> = []
        for sql in ["CREATE TABLE t (a BLOB)", "INSERT INTO t VALUES (zeroblob(1000000))"] {
            all.push(said(try d.exec_params(sql, [])))
            std.sim.Env.disk_faults(std.sim.SimFsFaults { eio_at: 0, space: 40_000 })
        }
        std.sim.Env.disk_faults(std.sim.SimFsFaults { eio_at: 0, space: 0 })
        all.push(said(try d.exec_params("INSERT INTO t VALUES (zeroblob(10))", [])))
        bsqlite.Database.close(move d)
        let e = bsqlite.Database.open_rw("/t.db")?
        all.push(said(try e.exec_params("INSERT INTO t VALUES (zeroblob(10))", [])))
        bsqlite.Database.close(move e)
        std.test.fail_msg("$all")
    }
}
```

`blood pkg lock` and `blood test repro`.

**Expected vs actual**
- Expected: `[ok, Error.Full, ok, ok]`. SQLite undoes the transaction that didn't fit, and the connection goes on.
- Actual: `[ok, Error.Full, Error.Io, ok]`. The connection refuses the insert that would fit, and every other call. One that is opened again takes it. It is the same with a write-ahead log.

A server that once had a full disk then answers with an error until it is restarted, even when there is room again.

**Cause**
Not traced. It may be on purpose, as with a failed `fsync`, after which nobody knows what is on the disk. But a write that found no room is not in doubt.

**Kind**
- Wrong result

## 8. bproto makes a message as large as the largest part of its `oneof`

Title: [bproto] A message with a `oneof` is as large as the largest message in it, and nothing can box that one

Labels: `enhancement`, `performance`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
A `oneof` of a small message and a rare large one:

```proto
message Common { int64 n = 1; }
message Rare { string s0 = 1; string s1 = 2; /* and so on */ string s59 = 60; }
message Event { oneof any { Common common = 1; Rare rare = 2; } }
```

`repro.blood` has the types for it, written by hand in the shape that bproto gives `HistoryEvent.attributes`, and the same with the rare one in a box. `package.blood` is `Package { name: "repro", version: "0.1.0", entry: "repro.main", caps: [.Stdio] }`.

```blood
namespace repro

struct Rare { s0: str = "", s1: str = "", /* and so on */ s59: str = "" }
struct Common { n: i64 = 0 }

/// As bproto writes `message Event { oneof any { Common common = 1; Rare rare = 2; } }`.
enum Any { Common(Common), Rare(Rare) }
struct Event { any: Option<Any> = .None }

/// With the rare one in a box.
enum BoxedAny { Common(Common), Rare(Box<Rare>) }
struct BoxedEvent { any: Option<BoxedAny> = .None }

pub fn main() needs { std.sys.Stdio } {
    std.sys.Stdio.eprintln("Event: ${std.mem.size_of<Event>()} bytes. BoxedEvent: ${std.mem.size_of<BoxedEvent>()} bytes.")
}
```

**Expected vs actual**
- Expected: an option of bproto, or a rule of its own, puts large messages of a `oneof` in a `Box`. It already does that for messages that contain themselves. `BoxedEvent` takes 24 bytes.
- Actual: `Event` takes 1456 bytes, whatever is in it.

In our case it is `temporal.api.history.v1.HistoryEvent`, with a `oneof` of 60 messages. One of them, for the start of a workflow, takes 2,920 bytes, and a history has it once. The common ones take 184 to 744. Every event took 3,416. We now change bproto's code to put the four largest in a box. An event takes 1,240 bytes since, and a simulated workflow with its worker and server a sixth less CPU.

**Cause**
A Blood enum has room for its largest case, and bproto puts each message into its case directly.

**Kind**
- Slow code

## 9. `..` in a layer leaves out `priv` operations

Title: [compiler] A layer with `..` doesn't forward the service's `priv` operations, and nothing says so

Labels: `bug`, `compiler`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64

**Minimal reproduction**
`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main" }
```

`main.blood`:

```blood
namespace repro

shareable service Store {
    fn size() -> u64 { 0 }
    priv fn limit() -> u64 { 0 }
    fn name() -> str { "" }
}

layer Store.Live: Store {
    fn size() -> u64 { 7 }
    fn limit() -> u64 { 7 }
}

layer Store.Named: Store needs { Store } {
    fn name() -> str { "named" }
    ..
}

test "what the layer below says comes through" {
    provide { Store.Live, Store.Named } {
        assert Store.size() == 7
        assert Store.limit() == 7
    }
}

pub fn main() -> u8 { 0 }
```

`blood check`, `blood lint` and `blood test .`.

**Expected vs actual**
- Expected: `Store.limit()` is 7, as `Store.size()` is. `Store.Named` only changes `name`. If `..` isn't meant for `priv` operations, `blood check` refuses the layer or `blood lint` warns, since it is in the namespace that may name them.
- Actual: `Store.limit()` is 0, the default in the service. `check` and `lint` find nothing.

**Cause**
Not traced.

**Kind**
- Wrong result

## 10. `--seeds` starts a process for each seed

Title: [test] Run the seeds of `--seeds` on all cores, or several in one process, when the test can reach state such as a `Mutex`

Labels: `enhancement`, `performance`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64, 4 cores

**Minimal reproduction**
Both tests do a tenth of a millisecond of work for each seed. Only the second has a `Mutex`.

`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main" }
```

`main.blood`:

```blood
namespace repro

pub fn main() -> u8 { 0 }

fn work(seed: u64) -> u64 {
    let x = seed + 1
    for _ in 0..50_000 { x = x ^ x.wrapping_mul(6364136223846793005u64) >> 7 }
    x
}

test "plain" (seed: u64, mut t: std.Tape) { assert work(seed) != 1 }

test "with a mutex" (seed: u64, mut t: std.Tape) {
    let m = std.sync.Mutex.new(seed)
    assert work(m.with { x => x }) != 1
    let _ = std.sync.Mutex.into_inner(move m)
}
```

**Command**
```sh
export BLOOD_NO_VERDICT_CACHE=1
blood test --release --seeds 1000 -k "plain" --self-profile
blood test --release --seeds 1000 -k "with a mutex" --self-profile
```

**Expected vs actual**
- Wish: a sweep over many seeds takes about as long as its work, divided by the cores. Either several processes run at a time, or one takes many seeds, as for `plain`.
- Actual: `test_run` takes 107 ms for `plain` and 1,300 ms for `with a mutex`. The first runs all seeds in one process. The second starts 1,000, one after the other (`strace -f -e trace=execve`), and uses one core.

It is the same if the test's code can reach a `Cell`, `Atomic`, `Semaphore`, `Channel`, `WaitFlag` or `Shared`, real stdio, `dbg` or `std.perf.now_ns`, even if it never runs. `std.sys.Clock.Test` and `std.sim.SimTapeStore` count too, so no test that simulates something on a tape gets around it. A layer has no other place for state that changes.

Sharing a process loses nothing here. When seed 57 of 200 traps, both kinds of test stop there, name the seed and print the same command to run it again.

In our case 500 seeds of a simulated workflow take 2.3 s with `--release`, and 1.0 s in a loop inside one test. On four cores, with `std.tasks.par_map_dynamic`, it is 0.3 s, but then Blood doesn't shrink a failure, a trap doesn't say which seed it was, and `--seed` can't repeat it. Four `blood test` commands at once, each with a quarter of the seeds, take longer than one, as they wait for each other.

**Cause**
Not traced.

**Kind**
- Slow code

## 11. An edit in a layer has everything checked again

Title: [compiler] After an edit in the body of a layer's operation, `blood test` checks all that the test uses again, unless `blood check` has run before

Labels: `bug`, `compiler`, `performance`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64, 4 cores

**Minimal reproduction**
A test uses a layer, and 1,000 functions that have nothing to do with it.

`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main" }
```

`main.blood`:

```blood
namespace repro

pub fn main() -> u8 { 0 }

service Work { fn thick() -> str; fn thin() -> str; }

layer Work.Live: Work {
    fn thick() -> str { "in the layer 0" }
    fn thin() -> str { behind() }
}

fn behind() -> str { "behind the layer 0" }

test "works" {
    provide { Work.Live } { assert Work.thick() != Work.thin() }
    assert all() > 0
}
```

`repro.sh`, which writes the 1,000 functions and makes the edits:

```sh
{
  echo 'namespace repro'
  for i in $(seq 1000); do echo "fn f$i(xs: [u64]) -> str { std.text.join([\"\${x + $i}\" for x in xs], \",\") }"; done
  echo 'fn all() -> u64 { let xs: Vec<u64> = [1, 2]; let n: u64 = 0'
  for i in $(seq 1000); do echo "n += f$i(xs).len()"; done
  echo 'n }'
} > many.blood
export BLOOD_NO_VERDICT_CACHE=1
run() { blood test --self-profile 2>&1 | grep -E 'profile: wall|query wave'; }
run > /dev/null
echo "no change"; run
sed -i 's/behind the layer 0/behind the layer 1/' main.blood; echo "a function that the layer calls"; run
sed -i 's/in the layer 0/in the layer 1/' main.blood; echo "the layer"; run
blood check
sed -i 's/in the layer 1/in the layer 2/' main.blood; echo "the layer, after a check"; run
```

**Command**
```sh
sh repro.sh
```

**Expected vs actual**
- Expected: an edit in the body of `thick` costs about as much as one in `behind`. Neither changes a signature.
- Actual:

| Edit | Time | Checks |
|---|---|---|
| None | 0.1 s | 0 |
| In `behind`, which the layer calls | 0.2 s | 1 |
| In `thick`, in the layer | 4.2 s | 1,005, with "1 rebuilds" |
| The same, after `blood check` | 0.3 s | 1 |

Start with an empty cache (`XDG_CACHE_HOME`), or the last result is there from the beginning: once `blood check` has run, each later edit in the layer is quick, too.

It happens for each layer of a service that the test's code uses, also if the test doesn't provide that layer.

There is a second cost, which `blood check` doesn't take away. After an edit in any layer, `stage` and `emit` take much longer. In our case the test uses 6,350 functions, and they take 4 s more, though nothing or one thing is checked.

In our case the test uses a workflow, an activity and a server in memory:

| Edit | Time |
|---|---|
| None | 0.6 s |
| In a function | 1.6 s |
| In a layer | 14 s |
| In a layer, after a `blood check` at any time before | 5.3 s |
| In a layer, with `blood check` between the edit and the test | 2.4 s and 1.5 s |

Go takes about a second. Activities are operations of a service for us, so this is the edit that people make most.

**Cause**
Not traced. `--self-profile` says `asks: 0 hit, 1 fresh, 0 stale` after the edit in the layer, and `1 stale` after the one in the function. So it seems that the stored result of a test can't be used in part after such an edit, and that of a check can.

**Kind**
- Slow compile

## 12. Small blocks that another thread frees aren't used again

Title: [runtime] A slab with one block in use never reuses the blocks that other threads freed, so memory grows with every survivor

Labels: `bug`, `runtime`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`, and 0.0.26 as well

**Platform**
Linux x86_64

**Minimal reproduction**
`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main", caps: [.Env, .Fs, .Stdio, .Scheduler, .Process] }
```

`main.blood`:

```blood
namespace repro

priv fn rss() -> str needs { std.sys.Fs } {
    let status = std.sys.Fs.read_text("/proc/self/status") catch { _ => return "?" }
    for line in status.lines() { if line.starts_with("VmRSS:") { return line.clone() } }
    "?"
}

/// Each round makes 1,000 vectors of 48 bytes and keeps one of them. The others
/// are freed here, or by a task that runs on another thread.
priv fn rounds(elsewhere: bool) needs { std.tasks.Tasks, std.sys.Fs, std.sys.Stdio } {
    let ch = std.sync.Channel.new<Vec<Vec<u8>>>(4)
    let kept: Vec<Vec<u8>> = []
    scope {
        let t = fork { let n: u64 = 0; while (try ch.recv()) is .Ok(all) { n += all.len() }; n }
        for round in 0..20_000u64 {
            let all: Vec<Vec<u8>> = []
            for i in 0..1_000u64 { all.push(Vec.filled(48, 1u8)) }
            kept.push(all.pop() ?? [])
            if elsewhere { ch.send(move all) }
            if round % 5_000 == 4_999 { std.sys.Stdio.eprintln("elsewhere=$elsewhere round ${round + 1}: kept ${kept.len()} of 48 bytes, ${rss()}") }
        }
        ch.close()
        let _ = t.join_ok()
    }
    std.sync.Channel.release(move ch)
}

pub fn main() -> u8 {
    provide { std.sys.Host, std.tasks.PoolTasks } { rounds(false); rounds(true) }
    0
}
```

**Command**
```sh
blood build repro.main --release -o repro && ./repro
BLOOD_RT_NOCACHE=1 ./repro
```

**Expected vs actual**
- Expected: about 5 MB both ways. 20,000 vectors of 48 bytes are kept, which is 1 MB.
- Actual: when another thread frees the rest, each vector that is kept takes 22 KB:

| Rounds | Freed by the same thread | Freed by another | By another, `BLOOD_RT_NOCACHE=1` |
|---|---|---|---|
| 5,000 | 3 MB | 113 MB | 4 MB |
| 10,000 | 4 MB | 224 MB | 4 MB |
| 20,000 | 4 MB | 445 MB | 5 MB |

**Cause**
From the comments in `std/rt/slab.blood`. Blocks of 16, 32 and 64 bytes come from slabs of 16 KB that belong to a thread. A block that the owner frees goes on the slab's free list. One that another thread frees is only counted (`SLAB_REMOTE`), and the slab is used again once every block has come back (`slab_find_empty`). So one block that stays in use keeps its slab, and with it the hundreds that were freed. A program in which one thread makes records and another writes and frees them has that all the time.

The owner could take such blocks back when it runs out: `SLAB_RFREED` has a bit for each.

**Kind**
- Memory grows without a bound

## 13. An `assert` or a trap in a property isn't made smaller

Title: [verify] Treat a failed `assert` or a trap in the body of `verify.property` as a failed case: shrink it, and print its replay token

Labels: `enhancement`, `verify`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64, 4 cores

**Minimal reproduction**
`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main", test_deps: [Dep { name: "verify", source: .Blood }] }
```

`main.blood`:

```blood
namespace repro

pub fn main() -> u8 { 0 }

fn small(n: u64) -> bool { n < 700 }

test "says whether it held" { verify.property(trials: 100) { mut t => small(t.pick(1_000)) } }

test "asserts" { verify.property(trials: 100) { mut t => assert small(t.pick(1_000)); true } }

test "traps" {
    verify.property(trials: 100) { mut t =>
        let xs = [0u8; 700]
        xs[t.pick(1_000)] == 0
    }
}
```

**Command**
```sh
blood test
```

**Expected vs actual**
- Wish: each test names the smallest case, 700, and prints a token for it.
- Actual: only the first does. `asserts` prints the line of the `assert`, and `traps` prints `index 748 out of bounds for len 700`. Neither says which case it was or gives a token.

`assert` is what one writes first in a test, and it says what it compared. A `bool` doesn't. A trap ends the process, so to shrink one, each smaller case needs a process of its own. We do that with `std.sys.Process.self_path`. It relies on a test program doing the same test again when it gets the same arguments, which isn't documented.

**Cause**
Not traced.

**Kind**
- Missing feature

## 14. `verify.property` uses one core

Title: [verify] Run the trials of `verify.property` on all cores

Labels: `enhancement`, `performance`, `verify`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64, 4 cores

**Minimal reproduction**
With the `package.blood` of [the one above](#13-an-assert-or-a-trap-in-a-property-isnt-made-smaller), and in `main.blood`:

```blood
namespace repro

pub fn main() -> u8 { 0 }

fn work(n: u64) -> u64 {
    let x = n + 1
    for _ in 0..1_000_000 { x = x ^ x.wrapping_mul(6364136223846793005u64) >> 7 }
    x
}

test "slow cases" { verify.property(trials: 2_000) { mut t => work(t.pick_any() >> 1) != 1 } }
```

**Command**
```sh
BLOOD_NO_VERDICT_CACHE=1 blood test --release --self-profile
```

**Expected vs actual**
- Wish: `test_run` takes the time of the work, divided by the cores.
- Actual: 4.2 s, on one core.

Each trial has a seed of its own, so they don't depend on each other. A caller can't spread them either: the body is a closure, and one that is a parameter can't go to `std.tasks.par_map_dynamic`. A named function can.

**Cause**
`verify.check` runs its trials in a loop.

**Kind**
- Slow code

## 15. A derive can't write a test

Title: [compiler] Let a derive write a `test`

Labels: `enhancement`, `compiler`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64, 4 cores

**Minimal reproduction**
None: `std.meta.Item` has `Layer`, `Fn`, `Type`, `Struct`, `Impl` and `Const`, and nothing for a test.

**Command**
```sh
blood show std.meta.Item
```

**Expected vs actual**
- Wish: `@derive(Property) fn mailed_once(mut t: std.Tape) { ... }` is a test by itself, with the function's name.
- Actual: one has to write `test "mailed once" { ... check(mailed_once_property) }` beside it. A derived function can't do that part either, as only `main` and a `test` may provide layers such as `std.tasks.PoolTasks`.

**Kind**
- Missing feature

## 16. Two pieces of code can't take turns on one thread

Title: [runtime] Let native code pause and go on later on the same thread, as fibers do on `--engine vm`

Labels: `enhancement`, `runtime`

**Version**
`blood 0.0.30 (#b47e811c, store vintage #0a10e4f8)`

**Platform**
Linux x86_64, 4 cores

**Minimal reproduction**
Two pieces of code that take strict turns. Nothing here runs at the same time as anything else.

`package.blood`:

```blood
Package { name: "repro", version: "0.1.0", entry: "repro.main" }
```

`main.blood`:

```blood
namespace repro

fn turns(n: u64) -> u64 needs { std.tasks.Tasks } {
    let there: std.sync.Channel<u64> = std.sync.Channel.new(1)
    let back: std.sync.Channel<u64> = std.sync.Channel.new(1)
    let sum: u64 = 0
    scope {
        let other = fork { for _ in 0..n { let _ = back.send((there.recv() ?? 0) + 1) } }
        for i in 0..n { let _ = there.send(i); sum += back.recv() ?? 0 }
        let _ = other.join_ok()
    }
    std.sync.Channel.release(move there)
    std.sync.Channel.release(move back)
    sum
}

pub fn main() -> u8 {
    provide { std.sys.Host, std.tasks.PoolTasks } {
        let begun = std.sys.Clock.now()
        let sum = turns(100_000)
        std.sys.Stdio.eprintln("${(std.sys.Clock.now() - begun) / 200_000} ns for each change of turn, sum $sum")
    }
    0
}
```

**Command**
```sh
blood build repro.main --release -o repro && ./repro
```

**Expected vs actual**
- Wish: a change of turn costs about as much as a call, and stays on its core. Ruby's fibers and Python's coroutines do that.
- Actual: each is a wait for another thread. It takes 0.45 to 0.63 µs here, over nine runs.

That is the cheapest case, with little in the caches and nothing else to run. In our tests a client and a simulated workflow take turns like this, about five times in a run, while all cores have such runs to do. Per run, the median on 4 cores is 205 µs with a client that only waits for the result, and 147 without one.

With this, workflow code could also wait in the middle of a function, as in Temporal's other SDKs ([survey](survey/concurrency.md)).

**Kind**
- Missing feature
