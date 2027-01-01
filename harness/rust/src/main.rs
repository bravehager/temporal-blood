//! Runs the conformance scenarios with Temporal's Rust SDK against a server
//! and writes each run's final history as an encoded
//! `temporal.api.history.v1.History`, with the RPCs that made it.
//! tools/rust-harness.sh runs this; see docs/TESTING.md.
//!
//! usage: temporal-blood-harness <server url> <suffix> <output dir> <scenario>...
//!        temporal-blood-harness replay <dir> <name>...
//!        temporal-blood-harness nexus <server url> <suffix> <output dir>
//!
//! The second form replays each history `<dir>/<name>.pb` with the workflow
//! it names, and prints `<name>: replays` or what went wrong. The third runs
//! the scenarios of nexus.rs, and writes only the histories.

mod nexus;
mod wire;
mod workflows;

use futures::{FutureExt, future::BoxFuture};
use prost::Message;
use std::{
    error::Error,
    fs::{self, File},
    path::Path,
    str::FromStr,
    sync::{Arc, OnceLock},
    time::Duration,
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, NamespacedClient,
    UntypedWorkflow, Url, WorkflowExecuteUpdateOptions, WorkflowFetchHistoryOptions,
    WorkflowSignalOptions, WorkflowStartOptions, errors::WorkflowUpdateError,
    grpc::WorkflowService,
};
use temporalio_common::{
    data_converters::MultiArgs2,
    protos::temporal::api::{
        common::v1::WorkflowExecution,
        history::v1::{History, HistoryEvent},
        workflowservice::v1::TerminateWorkflowExecutionRequest,
    },
    worker::WorkerDeploymentOptions,
};
use temporalio_sdk::{
    Runtime, Worker, WorkerOptions,
    runtime::{PollerBehavior, RuntimeOptions, worker_tuner::{FixedSizeSlotSupplier, TunerHolder}},
    workflow_replayer::{WorkflowReplayError, WorkflowReplayer, WorkflowReplayerOptions},
};
use tonic::transport::Endpoint;
use wire::{Observer, Progress, Wire};
use workflows::*;

type Failed = Box<dyn Error + Send + Sync>;

/// The worker identity `conformance_identity` in
/// tests/conformance.blood gives our SDK. Set explicitly, because the
/// SDK's default names the machine.
const IDENTITY: &str = "conformance-worker";

/// How long one scenario may take.
const LIMIT: Duration = Duration::from_secs(60);

/// The run under test, seen from outside the recorded connection.
struct Outside {
    client: Client,
    recorded: OnceLock<Client>,
    scenario: String,
    workflow_id: String,
}

impl Observer for Outside {
    fn history(&self) -> BoxFuture<'_, Vec<HistoryEvent>> {
        async move {
            let handle = self.client.get_workflow_handle::<UntypedWorkflow>(&self.workflow_id);
            let history = handle.fetch_history(WorkflowFetchHistoryOptions::default());
            history.into_events().await.expect("can't read the history")
        }
        .boxed()
    }

    fn while_task_held(&self) -> BoxFuture<'_, ()> {
        async move {
            if self.scenario == "terminated" {
                let client = self.recorded.get().expect("the worker polled before it was started");
                terminate(client, &self.scenario, &self.workflow_id)
                    .await
                    .expect("can't terminate the workflow");
            }
        }
        .boxed()
    }
}

/// Sends a signal, which the server buffers, and terminates the run.
async fn terminate(client: &Client, scenario: &str, workflow_id: &str) -> Result<(), Failed> {
    let handle = client.get_workflow_handle::<UntypedWorkflow>(workflow_id);
    let add = temporalio_client::UntypedSignal::new("add");
    let value = temporalio_common::data_converters::RawValue::from_value(
        &format!("{scenario}-1"),
        &temporalio_common::data_converters::PayloadConverter::default(),
    );
    handle.signal(add, value, WorkflowSignalOptions::default()).await?;
    let request = TerminateWorkflowExecutionRequest {
        namespace: client.namespace(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: workflow_id.to_owned(),
            run_id: String::new(),
        }),
        reason: "conformance".to_owned(),
        identity: IDENTITY.to_owned(),
        ..Default::default()
    };
    client.clone().terminate_workflow_execution(tonic::Request::new(request)).await?;
    Ok(())
}

/// Starts `scenario` and sends the signals it waits for.
async fn start(client: &Client, scenario: &str, workflow_id: &str, queue: &str) -> Result<(), Failed> {
    let options = WorkflowStartOptions::new(queue, workflow_id).build();
    let input = scenario.to_owned();
    macro_rules! start {
        ($workflow:ident, $input:expr) => {{
            client.start_workflow($workflow::run, $input, options).await?;
        }};
    }
    match scenario {
        "hello" => start!(Hello, input),
        "timer" => start!(Timer, input),
        "parallel" => start!(Parallel, input),
        "signals" => start!(Signals, input),
        "retry" => start!(Retry, input),
        "race" => start!(Race, input),
        "repeat" => start!(Repeat, MultiArgs2(input, 2u64)),
        "exhausted" => start!(Exhausted, input),
        "terminated" => start!(Terminated, input),
        "task_failure" => start!(TaskFailure, input),
        "bad_command" => start!(BadCommand, input),
        "long" => start!(Long, input),
        "long_interval" => start!(LongInterval, input),
        "activity_timeouts" => start!(ActivityTimeouts, input),
        "patches" => start!(Patches, input),
        "locals" => start!(Locals, input),
        "TallyWorkflow" => start!(Tally, input),
        _ => return Err(format!("no scenario named {scenario}").into()),
    }
    match scenario {
        "signals" => {
            let handle = client.get_workflow_handle::<Signals>(workflow_id);
            for i in 1..=3 {
                handle.signal(Signals::add, format!("{scenario}-{i}"), Default::default()).await?;
            }
        }
        "long" => {
            let handle = client.get_workflow_handle::<Long>(workflow_id);
            for i in 1..=LONG_SIGNALS {
                handle.signal(Long::add, format!("{scenario}-{i}"), Default::default()).await?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// `$options` with every workflow registered.
macro_rules! with_workflows {
    ($options:expr) => {
        $options
            .register_workflow::<Hello>()?
            .register_workflow::<Timer>()?
            .register_workflow::<Parallel>()?
            .register_workflow::<Signals>()?
            .register_workflow::<Retry>()?
            .register_workflow::<Race>()?
            .register_workflow::<Repeat>()?
            .register_workflow::<Exhausted>()?
            .register_workflow::<Terminated>()?
            .register_workflow::<TaskFailure>()?
            .register_workflow::<BadCommand>()?
            .register_workflow::<Long>()?
            .register_workflow::<LongInterval>()?
            .register_workflow::<ActivityTimeouts>()?
            .register_workflow::<Patches>()?
            .register_workflow::<Locals>()?
            .register_workflow::<Tally>()?
    };
}

/// Sends the updates `scenario` needs, one after another, once its first
/// workflow task is done. The worker is running by then.
async fn update(client: &Client, outside: &Outside) -> Result<(), Failed> {
    if outside.scenario != "TallyWorkflow" {
        return Ok(());
    }
    while !Progress::of(&outside.history().await).began {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let handle = client.get_workflow_handle::<Tally>(&outside.workflow_id);
    let named = |id: &str| WorkflowExecuteUpdateOptions::builder().update_id(id.to_owned()).build();
    let scenario = &outside.scenario;
    for (id, who, wanted) in [
        ("one", format!("{scenario}-1"), Some(format!("hello, {scenario}-1"))),
        ("bad", format!("{scenario}-bad"), None),
        ("two", format!("{scenario}-2"), Some(format!("hello, {scenario}-2"))),
        // Asked again: the answer it already has.
        ("one", format!("{scenario}-1"), Some(format!("hello, {scenario}-1"))),
    ] {
        let got = handle.execute_update(Tally::add, who, named(id)).await;
        match (got, wanted) {
            (Ok(got), Some(wanted)) if got == wanted => {}
            (Err(WorkflowUpdateError::Failed(_)), None) => {}
            (got, _) => return Err(format!("update {id}: {got:?}").into()),
        }
    }
    Ok(())
}

/// One task of each kind at a time, no sticky queue, no eager activities.
fn worker_options(queue: &str) -> Result<WorkerOptions, Failed> {
    let one = || FixedSizeSlotSupplier::new(1);
    let options = WorkerOptions::new(queue)
        .client_identity_override(IDENTITY)
        .deployment_options(WorkerDeploymentOptions::from_build_id("conformance".to_owned()))
        .max_cached_workflows(0usize)
        .max_eager_activity_reservations_per_workflow_task(0usize)
        .workflow_task_poller_behavior(PollerBehavior::SimpleMaximum(1))
        .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(1))
        .tuner(
            TunerHolder::builder()
                .workflow_task_slot_supplier(one())
                .activity_task_slot_supplier(one())
                .local_activity_task_slot_supplier(one())
                .nexus_task_slot_supplier(one())
                .build(),
        )
        .register_activities(Demo);
    Ok(with_workflows!(options).build())
}

/// Runs `scenario` to its close and returns its history.
async fn run(
    runtime: &Runtime,
    server: &str,
    suffix: &str,
    out: &Path,
    scenario: &str,
) -> Result<Vec<HistoryEvent>, Failed> {
    let workflow_id = format!("{scenario}-{suffix}");
    let queue = format!("conformance-{workflow_id}");
    let url = Url::from_str(server)?;
    let namespace = || ClientOptions::new("default").build();

    let direct = Connection::connect(ConnectionOptions::new(url.clone()).build()).await?;
    let outside = Arc::new(Outside {
        client: Client::new(direct, namespace())?,
        recorded: OnceLock::new(),
        scenario: scenario.to_owned(),
        workflow_id: workflow_id.clone(),
    });
    let channel = Endpoint::from_shared(server.to_owned())?.connect().await?;
    let record = File::create(out.join(format!("{scenario}.rpcs")))?;
    let wire = Wire::new(channel, record, outside.clone());
    let options = ConnectionOptions::new(url)
        .service_override(wire.clone().service())
        .dns_load_balancing(None)
        .build();
    let client = Client::new(Connection::connect(options).await?, namespace())?;
    let _ = outside.recorded.set(client.clone());

    start(&client, scenario, &workflow_id, &queue).await?;
    let mut worker = Worker::new(runtime, client.clone(), worker_options(&queue)?)?;
    let shutdown = worker.shutdown_handle();
    let closed = async {
        while !Progress::of(&outside.history().await).closed {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let watch = async {
        let used = async { tokio::join!(update(&client, &outside), closed).0 };
        let closed = tokio::time::timeout(LIMIT, used).await;
        wire.stop();
        shutdown();
        closed
    };
    let (ran, closed) = tokio::join!(worker.run(), watch);
    let history = outside.history().await;
    fs::write(
        out.join(format!("{scenario}.pb")),
        History { events: history.clone() }.encode_to_vec(),
    )?;
    ran?;
    if let Ok(updated) = closed {
        updated?;
    } else {
        let _ = terminate(&outside.client, scenario, &workflow_id).await;
        return Err(format!("{workflow_id} is still open after {} seconds", LIMIT.as_secs()).into());
    }
    Ok(history)
}

/// Replays the history in `dir` of each of `names`.
async fn replay(dir: &Path, names: &[String]) -> Result<(), Failed> {
    let options = with_workflows!(WorkflowReplayerOptions::new()).build();
    let replayer = WorkflowReplayer::new(options)?;
    for name in names {
        let history = History::decode(&*fs::read(dir.join(format!("{name}.pb")))?)?;
        match replayer.replay_workflow(history.into()).await {
            Ok(()) => println!("{name}: replays"),
            Err(WorkflowReplayError::Replay(why)) => println!("{name}: {}", why.to_string().replace('\n', " ")),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Runs the scenarios of nexus.rs at once, and writes their histories.
async fn run_nexus(server: &str, suffix: &str, out: &Path) -> Result<(), Failed> {
    fs::create_dir_all(out)?;
    let runtime = Runtime::from_current_tokio(RuntimeOptions::builder().heartbeat_interval(None).build()?)?;
    let connection = Connection::connect(ConnectionOptions::new(Url::from_str(server)?).build()).await?;
    let client = Client::new(connection, ClientOptions::new("default").build())?;
    let queue = "harness-nexus";
    nexus::create_endpoint(&client, queue).await?;
    let options = WorkerOptions::new(queue)
        .client_identity_override(IDENTITY)
        .register_nexus_service(nexus::Handlers)?
        .register_workflow::<nexus::ChargeWorkflow>()?
        .register_workflow::<nexus::Checkout>()?
        .build();
    let mut worker = Worker::new(&runtime, client.clone(), options)?;
    let shutdown = worker.shutdown_handle();
    let all = async {
        let runs = nexus::KINDS.map(|kind| {
            let client = client.clone();
            async move {
                let id = format!("{kind}-{suffix}");
                let said = nexus::run(&client, kind, &id, queue).await?;
                let history = client.get_workflow_handle::<UntypedWorkflow>(&id).fetch_history(WorkflowFetchHistoryOptions::default());
                let history = History { events: history.into_events().await? };
                fs::write(out.join(format!("{kind}.pb")), history.encode_to_vec())?;
                println!("{kind}: {said}");
                Ok::<(), Failed>(())
            }
        });
        let ended = futures::future::try_join_all(runs).await;
        shutdown();
        ended
    };
    let (ran, ended) = tokio::join!(worker.run(), all);
    ran?;
    ended?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Failed> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let [mode, dir, names @ ..] = &args[..] && mode == "replay" {
        return replay(Path::new(dir), names).await;
    }
    if let [mode, server, suffix, out] = &args[..] && mode == "nexus" {
        return run_nexus(server, suffix, Path::new(out)).await;
    }
    let [server, suffix, out, scenarios @ ..] = &args[..] else {
        return Err("usage: temporal-blood-harness <server url> <suffix> <output dir> <scenario>...".into());
    };
    let out = Path::new(out);
    fs::create_dir_all(out)?;
    let options = RuntimeOptions::builder().heartbeat_interval(None).build()?;
    let runtime = Runtime::from_current_tokio(options)?;
    for scenario in scenarios {
        let history = run(&runtime, server, suffix, out, scenario).await?;
        println!("{scenario}: {} events", history.len());
    }
    Ok(())
}
