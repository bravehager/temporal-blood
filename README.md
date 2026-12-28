# temporal-blood

A [Temporal](https://temporal.io) SDK in pure [Blood](https://github.com/anomalyco/blood),
modeled on Temporal's Rust SDK, plus an in-process Temporal server for
deterministic simulation testing (DST).

- **SDK.** Workflows are plain Blood functions over a `temporal.Context`:
  timers, activities (with retries), signals, and waiting on any of several
  handles. The replay engine re-executes the workflow from the start on every
  workflow task, so replay is the normal path, not a special one.
- **Real server.** `Frontend.Grpc` talks to a Temporal server through a gRPC
  client generated from Temporal's own protos. `run_worker` polls for
  workflow and activity tasks.
- **In-process server.** The same RPCs implemented over a pluggable `Store`
  (`Store.Memory` or `Store.Sqlite`), with time as a parameter, so a test
  controls the clock.
- **Our server over gRPC.** `serve_grpc` puts the in-process server behind a
  real gRPC front, so any Temporal client, the `temporal` CLI included, can
  use it.
- **Simulation.** Seeded runs of many workflows under RPC, persistence and
  worker faults, checked against 15 invariants. A failure shrinks to a
  minimal replay token. Ten planted server bugs must each be caught, which
  shows the checks have teeth.

Status: early. What the server models, feature by feature, is in
[docs/SUPPORT.md](docs/SUPPORT.md); the design and the roadmap are in
[docs/DESIGN.md](docs/DESIGN.md).

## Example

```blood
impl temporal.WorkflowSet for App {
    fn handles(w: App, workflow_type: str) -> bool { workflow_type == "Greet" }
    fn run(w: App, mut ctx: temporal.Context, workflow_type: str, args: Vec<temporal.Payload>) -> temporal.Payload fails { temporal.Suspend, temporal.Failure } {
        greet(mut ctx, temporal.arg(args, 0)?.text()?)?
    }
}

fn greet(mut ctx: temporal.Context, name: str) -> temporal.Payload fails { temporal.Suspend, temporal.Failure } {
    ctx.sleep(std.time.seconds(60))?
    let a = ctx.start_activity("compose", [temporal.text(name)], temporal.ActivityOptions {})?
    let b = ctx.start_activity("lookup", [temporal.text(name)], temporal.ActivityOptions {})?
    let msg = ctx.wait(a)?          // suspends if not resolved yet
    let _ = ctx.wait(b)?
    msg
}
```

Workflow inputs can also be a typed enum with `@derive(temporal.WorkflowInput)`;
see DESIGN.md §4.2.

## Running it

Requires Blood 0.0.25 (pinned in `workspace.blood`).

```sh
blood check temporal
blood test temporal --skip-tag live     # SDK, in-process server, simulation, stores
```

The DST sweep takes a seed range: `--seeds 0:250` is 2000 simulated runs,
about 20 seconds.

```sh
blood test temporal -k 'seeded runs' --seeds 0:250
```

The live tests run the demo workflows on a real server. `tools/dev-server.sh`
downloads the pinned Temporal CLI (v1.11.0, server v1.33.0), checks its
checksum, and serves on `127.0.0.1:7233`. The tests skip if nothing is
listening.

```sh
tools/dev-server.sh &
blood test temporal --tag live
```

## Layout

| Path | What |
|---|---|
| `temporal/` | The SDK, the in-process server, the stores and the simulator |
| `server/` | `temporal-blood-server`: the in-process server over gRPC, for any Temporal client |
| `api/` | Generated Blood types and gRPC client for `temporalio/api` v1.64.3; never hand-edited |
| `proto/`, `schema/` | Vendored Temporal protos, and our own persistence record |
| `tools/` | `gen-protos.sh` (regenerates `api/`), `dev-server.sh` |
| `docs/` | `DESIGN.md`, `SUPPORT.md` |

## License

MIT; see [LICENSE](LICENSE). The vendored protos in `proto/` keep their own licenses (Temporal's: [proto/LICENSE-temporalio-api](proto/LICENSE-temporalio-api)).
