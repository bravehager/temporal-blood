# temporal-blood

A [Temporal](https://temporal.io) SDK in pure [Blood](https://github.com/anomalyco/blood),
modeled on Temporal's Rust SDK, plus an in-process Temporal server for
deterministic simulation testing (DST).

- **SDK.** Workflows are plain Blood functions that need `temporal.Workflow`:
  timers, typed activity calls (with retries), signals, and waiting on any of
  several handles. The replay engine re-executes the workflow from the start on every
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

Go's helloworld sample, ported (`samples/hello_world/`, beside the Go original):

```blood
@derive(temporal.ActivityDefinitions)
pub service Greetings {
    fn greet(name: str) -> str;
}

pub layer Greetings.Live: Greetings {
    fn greet(name: str) -> str { "Hello $name!" }
}

@derive(temporal.WorkflowDefinition)
pub fn hello_world(name: str) -> str needs { temporal.Workflow } fails { temporal.Suspend, temporal.Failure } {
    Greetings.execute_greet(name, temporal.ActivityOptions { start_to_close_timeout: std.time.seconds(10) })?
}
```

The activity is a service implemented by a layer, so a test swaps in a fake
by providing a different one, and runs the workflow in process:

```blood
test "the workflow returns its activity's result" {
    provide { Greetings.Fake, Greetings.Worker } {
        assert temporal.testing.execute_locally(hello_world_workflow, "Temporal")? == "Hello Temporal!"
    }
}
```

docs/DEFINITIONS.md is the plan for how workflows and activities are
declared; each sample's README compares the port with the original.

## Running it

Requires Blood 0.0.26 (pinned in `workspace.blood`).

```sh
blood check
blood test --skip-tag live --skip-tag slow   # SDK, server, simulation, stores, samples, conformance: about 6s
```

The DST sweep takes a seed range: `--seeds 0:250` is 2000 simulated runs,
about 20 seconds.

```sh
blood test pkg/testing -k 'seeded runs' --seeds 0:250
```

Conformance tests compare our server's histories with Temporal's, field by
field: every run replays histories recorded from the real server
(`pkg/testing/fixtures/conformance`), and the live tests compare against a
running one (docs/DESIGN.md §7).

The live tests run the demo workflows on a real server. `tools/dev-server.sh`
downloads the pinned Temporal CLI (v1.11.0, server v1.33.0), checks its
checksum, and serves on `127.0.0.1:7233`. The tests skip if nothing is
listening.

```sh
tools/dev-server.sh &
blood test --tag live
blood test pkg/testing --tag record     # re-record the conformance fixtures
```

## Layout

| Path | What |
|---|---|
| `pkg/temporal/` | The SDK (`temporal`): workflows, activities, worker, client |
| `pkg/server/` | Our server (`temporal.server`): RPC handlers over a pluggable `Store`, and the same over gRPC |
| `pkg/testing/` | Testing (`temporal.testing`): `execute_locally`, the simulator, fault injection |
| `pkg/api/` | Generated Blood types and gRPC client for `temporalio/api` v1.64.3; never hand-edited |
| `cmd/server/` | `temporal-blood-server`: our server over gRPC, for any Temporal client |
| `samples/` | Official Temporal samples ported, each with its tests |
| `proto/`, `schema/` | Vendored Temporal protos, and our own persistence record |
| `tools/` | `gen-protos.sh` (regenerates `pkg/api/`), `dev-server.sh` |
| `docs/` | `DESIGN.md`, `DEFINITIONS.md`, `SUPPORT.md`, and `survey/` (how the official SDKs define and test workflows) |

## License

MIT; see [LICENSE](LICENSE). The vendored protos in `proto/` keep their own licenses (Temporal's: [proto/LICENSE-temporalio-api](proto/LICENSE-temporalio-api)).
