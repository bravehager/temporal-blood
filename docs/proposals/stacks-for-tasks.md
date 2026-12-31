# A proposal for Blood: stacks for tasks

For the owner of this repository, to judge and perhaps to pass on to Blood's maintainers. Nothing has been filed. It is about Blood 0.0.26.

## In short

Sticky workflows work in Blood as it is ([sticky-workflows.md](sticky-workflows.md)). **The language needs no new concept for them**: no async functions, no generators, no continuations. What is missing is smaller, and there are three parts. Each helps without the next:

1. **A setting** for how many threads `PoolTasks` may have. With it, 1,000 kept workflows are possible instead of about 100.
2. **A layer of `Tasks` whose tasks have stacks of their own instead of threads.** No new syntax and no new types. It would make 10,000 possible, and give native programs the deterministic scheduler that only the interpreter has now.
3. **A callback's failures may leave a `fork`.** One rule that is relaxed. With it, `temporal.all` could run its branches as tasks, so that a workflow that waits in one can be kept.

If only one thing is asked for, ask for the first. If one is proposed as a feature, it is the second.

## The problem

A workflow is code that waits for days. Our worker keeps it in memory as a task that is blocked on a channel:

```blood
fork { internal.keep(w, move start) }        // the workflow's code

// In that task, where the workflow waits:
answers.try_send(.Waits { done, next: feeds.sink() })
let next = try feeds.recv()                  // hours may pass here
```

This is good Blood. The scope owns the task. `next` is a linear value: whoever has it resumes the workflow once, or lets go of it, and then `recv` fails and the workflow's code unwinds through `?` and its `defer`s. The signature of a workflow stays as it was.

The trouble is what a blocked task costs. `PoolTasks` lends its slot to another task while it is blocked, but not its thread:

- A process has 254 threads for tasks on up to 16 cores, and fewer where the system or the container allows fewer (`Tasks.carrier_limit`). `BLOOD_THREADS` sets how many run at once, and doesn't raise that. When all are taken, a fork waits in a queue, whatever the blocked ones wait for.
- A thread that sleeps has 18 KiB in memory and 8 MiB reserved. Containers often limit threads too.
- Handing over between two threads that have slept takes about 100 µs, most of what a workflow task then costs.

The same holds for any program with many things that wait: a server with a connection for each client, an agent for each user, a simulation with thousands of actors.

There is also `Tasks.Deterministic`. On the interpreter it has fibers, and a test explores orders with them. In a native program its forks run to their end at once. So our simulation of the worker's loops takes a fifth of a second for a run, and the large one can't use it at all.

## 1. A setting

```blood
provide { std.tasks.Tasks.Pool(carriers: 2_000) } { .. }
```

or a variable `BLOOD_CARRIERS`, up to the `std.rt.POOL_MAX_SLOTS` of 4,096 that exists. "Carrier" is what `Tasks.carrier_limit` calls such a thread. By our measurements 2,000 sleeping threads take about 36 MB.

It is hardly a feature, and it is enough for the cache size that the Rust SDK has by default. It doesn't help with the time to hand over, with simulations, or with limits on threads.

## 2. Tasks with stacks of their own

```blood
provide { std.tasks.Tasks.Fibers(stack_bytes: 65_536) } { .. }      // in place of PoolTasks
```

A layer of the service `std.tasks.Tasks`, as `PoolTasks` is, and named like `Tasks.Deterministic`. Blood calls such tasks fibers on the interpreter already. A fork gets a stack, and a thread only while it runs. Where a task of `PoolTasks` lends its slot today, because it waits for a channel, a lock, a join, a sleep or most of `std.sys`, this one gives up its thread as well, and another task goes on there.

And `Tasks.Deterministic` would do in a native program what it does on the interpreter: one task at a time, in an order that the seed gives, in virtual time.

### Before and after

A workflow is the same before and after, and so is the worker but for one word:

```blood
@derive(temporal.WorkflowFunction)
pub fn order(o: Order) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure, temporal.Canceled } {
    let paid = Payments.execute_charge(o, options())?
    temporal.Workflow.sleep(std.time.hours(24))?        // on a stack, not on a thread
    Mail.execute_thank(o.customer, paid, options())?
}
```

### What it means for the rest of the language

- **Signatures.** Nothing changes. A function that forks says `needs { Tasks }` already. One that waits for a channel doesn't say so today, and wouldn't then. There is no second kind of function.
- **Services.** A task keeps what it was given when it was forked, through each wait, because its scope lies inside the `provide`. That is so for a task of `PoolTasks` today: one that waits for a channel and then calls a service of its own works. The interpreter's bare `std.tasks.fiber_spawn` can't take a callback that uses services: the type of its parameter, `|| -> ()`, has no `needs`. So the layer should be for `fork` in a scope, and not make `fiber_spawn` native. A workflow needs one service, `temporal.Workflow`, and provides it inside the task.
- **Borrows held over a wait.** They stay valid. The stack doesn't move, and the scope that lends outlives the task, as now. What a task may take from outside, `Portable` and `Shareable`, is what it is for threads, since a task may go on on another thread.
- **`defer`, `errdefer` and linear values.** A task still runs to its end, by returning or by a failure. So each `defer` runs, except after a trap, as everywhere, and each linear value is consumed, by the rules there are. Nothing can drop a stack that is waiting.
- **Cancellation.** As now: a canceled scope wakes the wait, and the code leaves.
- **Allocation.** One more place allocates: `fork`, which starts a thread today. The size is in the layer.

### How it could work

- `fork` reserves a stack with a guard page below. The system gives it memory as it is used.
- To switch is to save the registers that the C calling convention keeps, and change the stack pointer: tens of instructions, on each processor that Blood supports. WebAssembly has no such thing, and would go on running tasks in turn.
- The places that call `enter_blocking` now are where a task gives up its thread.
- The hard part is what the runtime keeps for each thread: the scope that a task is in, the lock checks, the allocator's caches. What belongs to a task has to move with it. And compiled code must not keep the address of something of a thread over a switch.
- A blocking call into C holds the thread, as it holds the slot now.
- A stack that is too small ends in the guard page. 64 KiB would do for a workflow. Growing stacks, as Go has them, would need the compiler to know every pointer into a stack, so they aren't proposed.

As a trial, 10,000 functions compiled by Blood ran on stacks that a small C file switched, on one thread. Each allocated strings, waited three calls deep, went on 40 times, and left with a failure that was caught. They took 6 KiB each while they waited, and 1.5 µs to go in and out, with a C function that also makes a system call. The trial had no `scope`, no locks held over a wait, and no second thread, so it shows that compiled code can do this, not that the runtime is ready.

## 3. A callback's failures leave a `fork`

`temporal.all` is declared like this, so that the branches can raise what they like:

```blood
pub fn all<T, R>(xs: [T], f: T -> R fails E) -> Vec<R> needs { Workflow } fails { E, Suspend }
```

It can't give each branch a task. Blood says for `fork { f(x)? }`:

> a callback's failures cannot leave a concurrent arm: handle them inside it

and for `try f(x)`:

> an open callback failure row (`fails E`) cannot be caught here: forward it with `?`, or have the callback return `Result<T, F>` to handle the error as a value

So today a branch that waits has to unwind, and all branches run again from their start. With the change, the failures go along with the task, and come out where it is joined:

```blood
scope {
    let branches = [fork { f(x)? } for x in xs]
    [b.join()? for b in move branches]
}
```

`join` gives a `Result<T, E>` already. What is new is only that `E` may be a row that the caller of `all` fills in. Nobody can look into it: it can be passed on by `?`, and nothing else.

The callback would have to be one that other threads may run. That can't be asked of a callback with failures today either: `par_map` and the like take `f: |T| -> R from {}`, which has none.

## What else would gain

- **Servers.** A task for each connection, each request and each stream in `grpc` and `http`. Now our server has one task for all of them and answers polls that wait by going through them again and again.
- **`grpc`.** One connection could carry many calls that wait. Ours takes a connection for each.
- **Tests.** `Tasks.Deterministic` in native programs: the same explored orders, at the speed of compiled code.
- **Generators.** An iterator that is code of its own, with a channel of size 0. A library could give it a nicer form.

## What was weighed and not chosen

**A linear value for a suspended call.** A handler of a service gets the rest of the caller as a value, to resume once or to drop:

```blood
layer Workflow.Kept: Workflow {
    fn sleep(d: Duration) suspends k { Runs.park(move k) }      // k: linear Suspended<()>
}
```

This is the most general, and fits well at first sight: services are effects, the compiler knows them from the signature, and linear values make "once, or dropped" a rule that is checked. OCaml checks it when the program runs. But it is much more language:

- Dropping `k` has to unwind the caller, whose signature then needs a failure for it. For us that is `Suspend`, which is there. In general every operation of every service could suspend, and its callers would have to say so.
- A borrow that the caller holds now lives in a value that can be stored. A scope no longer bounds it. The checker would have to put the origins of everything on that stack into the type of `k`.
- It needs the stacks of part 2 anyway.

A task that is blocked on a channel, whose sink is linear, already is such a value, and the scope bounds it. That is what the prototype has.

**Async functions,** as in Rust and Swift. The compiler makes a state machine of the function. That is the smallest in memory and needs no stacks. But each function that waits becomes another kind, up to `main`, and libraries come twice. Values that borrow from the same function need a rule of their own, `Pin` in Rust. Blood has none of this, and its `needs` and `fails` pass through ordinary functions.

**Generators** are the same with less: they can only wait in the outermost function. A workflow waits deep in its helpers.

**Continuations that can be resumed many times,** as in Koka. They can't work with linear values, which would be used twice.

## What others do

| | |
|---|---|
| Go | Every goroutine has a stack that starts at a few KiB and grows. No second kind of function. Nothing owns a goroutine and nothing can end it from outside. Temporal's Go SDK runs each workflow on them |
| Java 21 | Virtual threads: the same interface as threads, a stack on the heap while they wait. Old code works as it is. The closest to part 2. Temporal's Java SDK has a thread for each kept workflow, 600 by default, and can use virtual ones |
| Zig | Had async functions without a second kind of function, and took them out. Its new `Io` is a value that a program passes in, and it decides if tasks are threads or have stacks. That is what a Blood service does |
| OCaml 5 | Effect handlers, with a continuation that can be resumed once. Fibers with small stacks on the heap. Whether it is resumed twice is found when the program runs, and one that is forgotten never unwinds |
| Koka | Effects in types, as Blood's `needs` and `fails`, and handlers that can resume any number of times. The compiler finds most that resume at once, and keeps those cheap |
| Rust | Async functions as state machines. To drop one is to cancel it. No stacks, no allocation, and a second kind of function. Generators are still experimental in 1.100 |
| Kotlin | `suspend` functions, rewritten by the compiler. Structured scopes like Blood's, and cancellation is an exception out of the wait, like our `Suspend` |
| Swift | `async` functions and structured tasks. Cancellation is a flag that code has to look at |

## Is less enough?

- **Nothing at all.** For up to about 100 workflows in memory it is, and the rest keep their history, which already takes away about nine tenths of the time of a task after 1,000 steps. This is a fair answer if Blood's maintainers want nothing new.
- **Only the setting.** For workers of the usual size it is.
- **Threads outside the pool.** There is a layer for them, `std.rt.OffPoolTasks`, which is only for Blood's own packages: a program can't name it. A layer of our own for `Tasks` needs foreign code and `std.Unsafe`. So does calling `pthread_create`, and the C entry point can't be generic, while the workflow's code is. We didn't build on either.
- **Only stacks from C, in our package.** No. The runtime would not know of them, and every program that uses the SDK would have to allow foreign code.
- **Parts 1 and 2 without 3.** A workflow that waits in `temporal.all` still runs from its start, from the history that the worker keeps.
