//! The Rust side of the comparison: a worker with the workflows of
//! `../perf.blood`, a client that drives either worker, and a replayer.
//!
//!     temporal-perf-rust worker ADDRESS QUEUE [POLLS]
//!         with POLLS it asks for up to so many tasks of each kind at a time, and can
//!         do four times as many. A server whose store is far away needs that
//!     temporal-perf-rust load ADDRESS QUEUE KIND N OPEN SECONDS [RATE]
//!         RATE is how many start a second, if OPEN are enough for that
//!     temporal-perf-rust start ADDRESS QUEUE ID
//!     temporal-perf-rust calls ADDRESS QUEUE OPEN SECONDS
//!     temporal-perf-rust cold ADDRESS QUEUE N FILL OPEN READERS RATE SECONDS
//!         runs FILL workflows of N activities, and then measures `calls` with
//!         OPEN at once, first alone and then beside READERS that read the
//!         histories of those workflows, RATE a second together, or as fast as
//!         they can if it is 0
//!     temporal-perf-rust flood ADDRESS QUEUE KIND N PHASE...
//!         how a server does with more than it can take (`flood.rs`)
//!     temporal-perf-rust pulse ADDRESS,... NAMESPACE,... SECONDS
//!         what clients see while something happens to the servers (`pulse.rs`)
//!     temporal-perf-rust audit ADDRESS,... NAMESPACE,... QUEUE CLIENTS SECONDS
//!         whether servers keep their promises whatever happens to them (`audit.rs`)
//!     temporal-perf-rust replay ADDRESS WORKFLOW_ID ROUNDS FILE
#![allow(unreachable_pub)]
mod audit;
mod flood;
mod pulse;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, WorkflowExecuteUpdateOptions,
    WorkflowFetchHistoryOptions, WorkflowGetResultOptions, WorkflowSignalOptions,
    WorkflowStartOptions,
};
use temporalio_common::protos::temporal::api::history::v1::History;
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, Runtime, SyncWorkflowContext, Worker, WorkerOptions, WorkflowContext,
    WorkflowResult,
    activities::{ActivityContext, ActivityError},
    runtime::{AutoscalingOptions, PollerBehavior, worker_tuner::{FixedSizeSlotSupplier, TunerHolder}},
    workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions},
};

pub struct Acts;
#[activities]
impl Acts {
    #[activity(name = "noop")]
    pub async fn noop(_ctx: ActivityContext) -> Result<(), ActivityError> {
        Ok(())
    }
    #[activity(name = "echo")]
    pub async fn echo(_ctx: ActivityContext, text: String) -> Result<String, ActivityError> {
        Ok(text)
    }
    /// `audit` does it without an SDK.
    #[activity(name = "confirm")]
    pub async fn confirm(_ctx: ActivityContext, name: String) -> Result<String, ActivityError> {
        Ok(name)
    }
}

fn quick() -> ActivityOptions {
    ActivityOptions::start_to_close_timeout(Duration::from_secs(10))
}

#[workflow]
#[derive(Default)]
pub struct Steps;
#[workflow_methods]
impl Steps {
    #[run(name = "steps")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, n: u64) -> WorkflowResult<u64> {
        for _ in 0..n {
            ctx.execute_activity(Acts::noop, (), quick()).await?;
        }
        Ok(n)
    }
}

#[workflow]
#[derive(Default)]
pub struct Big;
#[workflow_methods]
impl Big {
    #[run(name = "big")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, text: String) -> WorkflowResult<u64> {
        let mut text = text;
        for _ in 0..5 {
            text = ctx.execute_activity(Acts::echo, text, quick()).await?;
        }
        Ok(text.len() as u64)
    }
}

#[workflow]
#[derive(Default)]
pub struct Counter {
    done: u64,
}
#[workflow_methods]
impl Counter {
    #[run(name = "Counter")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, n: u64) -> WorkflowResult<u64> {
        ctx.wait_condition(|s| s.done >= n).await?;
        Ok(n)
    }
    #[signal(name = "bump")]
    pub fn bump(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.done += 1;
    }
    #[update(name = "add")]
    pub fn add(&mut self, _ctx: &mut SyncWorkflowContext<Self>) -> u64 {
        self.done += 1;
        self.done
    }
}

/// `TEMPORAL_NAMESPACE`, as other tools have it.
fn namespace() -> String {
    std::env::var("TEMPORAL_NAMESPACE").unwrap_or("default".into())
}

async fn client(address: &str) -> anyhow::Result<Client> {
    let connection =
        Connection::connect(ConnectionOptions::new(format!("http://{address}").parse::<temporalio_client::Url>()?).build())
            .await?;
    Ok(Client::new(connection, ClientOptions::new(namespace()).build())?)
}

/// One workflow of `kind` from its start to its result.
async fn one(c: &Client, queue: &str, kind: &str, n: u64, id: String) -> anyhow::Result<()> {
    let options = WorkflowStartOptions::new(queue, id).build();
    match kind {
        "steps" => {
            let h = c.start_workflow(Steps::run, n, options).await?;
            h.get_result(WorkflowGetResultOptions::default()).await?;
        }
        "big" => {
            let h = c.start_workflow(Big::run, "x".repeat(n as usize), options).await?;
            h.get_result(WorkflowGetResultOptions::default()).await?;
        }
        _ => {
            let h = c.start_workflow(Counter::run, n, options).await?;
            for _ in 0..n {
                if kind == "signals" {
                    h.signal(Counter::bump, (), WorkflowSignalOptions::default()).await?;
                } else {
                    h.execute_update(Counter::add, (), WorkflowExecuteUpdateOptions::default())
                        .await?;
                }
            }
            h.get_result(WorkflowGetResultOptions::default()).await?;
        }
    }
    Ok(())
}

/// The time that is at `q`, from 0 to 1, in `took`.
fn at(took: &[Duration], q: f64) -> f64 {
    took[((took.len() - 1) as f64 * q) as usize].as_secs_f64() * 1000.0
}

/// How long a start, a signal and an update each take, one after the other, on
/// workflows that then end.
async fn calls(c: &Client, queue: &str, id: String) -> anyhow::Result<[Duration; 3]> {
    let begun = Instant::now();
    let h = c.start_workflow(Counter::run, 2, WorkflowStartOptions::new(queue, id).build()).await?;
    let started = begun.elapsed();
    h.signal(Counter::bump, (), WorkflowSignalOptions::default()).await?;
    let signaled = begun.elapsed();
    h.execute_update(Counter::add, (), WorkflowExecuteUpdateOptions::default()).await?;
    let updated = begun.elapsed();
    h.get_result(WorkflowGetResultOptions::default()).await?;
    Ok([started, signaled - started, updated - signaled])
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args[0] == "pulse" {
        return pulse::run(&args[1], &args[2], args[3].parse()?).await;
    }
    if args[0] == "audit" {
        // So that a broken promise isn't taken for a checker that couldn't run.
        std::process::exit(match audit::run(&args[1..]).await {
            Ok(true) => 0,
            Ok(false) => 1,
            Err(e) => {
                eprintln!("{e:?}");
                2
            }
        });
    }
    if args[0] == "audit-read" {
        std::process::exit(if audit::read(&args[1], &args[2], &args[3]).await? { 0 } else { 1 });
    }
    if args[0] == "audit-worker" {
        return audit::work(&args[1], &args[2]).await;
    }
    let c = client(&args[1]).await?;
    match args[0].as_str() {
        "worker" => {
            let runtime = Runtime::from_current_tokio(Default::default())?;
            let polls: Option<usize> = args.get(3).map(|n| n.parse()).transpose()?;
            let scaled = polls.map(|maximum| {
                PollerBehavior::Autoscaling(AutoscalingOptions::builder().minimum(2).maximum(maximum).initial(maximum / 2).build())
            });
            let slots = polls.map_or(100, |n| 4 * n);
            let options = WorkerOptions::new(args[2].clone())
                .maybe_workflow_task_poller_behavior(scaled)
                .maybe_activity_task_poller_behavior(scaled)
                .max_cached_workflows(50 * slots)
                .tuner(
                    TunerHolder::builder()
                        .workflow_task_slot_supplier(FixedSizeSlotSupplier::new(slots))
                        .activity_task_slot_supplier(FixedSizeSlotSupplier::new(slots))
                        .local_activity_task_slot_supplier(FixedSizeSlotSupplier::new(slots))
                        .nexus_task_slot_supplier(FixedSizeSlotSupplier::new(slots))
                        .build(),
                )
                .register_activities(Acts)
                .register_workflow::<Steps>()?
                .register_workflow::<Big>()?
                .register_workflow::<Counter>()?
                .build();
            Worker::new(&runtime, c, options)?.run().await?;
        }
        "load" => {
            let (queue, kind) = (args[2].clone(), args[3].clone());
            let (n, open, seconds): (u64, u64, u64) = (args[4].parse()?, args[5].parse()?, args[6].parse()?);
            let rate: Option<f64> = args.get(7).map(|r| r.parse()).transpose()?;
            let c = Arc::new(c);
            let from = Instant::now();
            let tasks = (0..open).map(|k| {
                let (c, queue, kind) = (c.clone(), queue.clone(), kind.clone());
                tokio::spawn(async move {
                    let mut took = vec![];
                    while from.elapsed() < Duration::from_secs(seconds) || took.is_empty() {
                        if let Some(rate) = rate {
                            let due = Duration::from_secs_f64((k + open * took.len() as u64) as f64 / rate);
                            tokio::time::sleep(due.saturating_sub(from.elapsed())).await;
                        }
                        let begun = Instant::now();
                        one(&c, &queue, &kind, n, format!("{kind}-{}-{k}-{}", std::process::id(), took.len())).await?;
                        took.push(begun.elapsed());
                    }
                    anyhow::Ok(took)
                })
            });
            let mut took = vec![];
            for t in futures::future::join_all(tasks).await {
                took.extend(t??);
            }
            let all = from.elapsed().as_secs_f64();
            took.sort();
            println!("{} done, {:.1} a second, p50 {:.1} ms, p99 {:.1} ms", took.len(), took.len() as f64 / all, at(&took, 0.5), at(&took, 0.99));
        }
        // Only starts a workflow: how long a server takes until it can answer.
        "start" => {
            c.start_workflow(Counter::run, 1, WorkflowStartOptions::new(args[2].clone(), args[3].clone()).build()).await?;
        }
        "calls" => {
            let (queue, open, seconds): (String, u64, u64) = (args[2].clone(), args[3].parse()?, args[4].parse()?);
            let c = Arc::new(c);
            let from = Instant::now();
            let tasks = (0..open).map(|k| {
                let (c, queue) = (c.clone(), queue.clone());
                tokio::spawn(async move {
                    let mut took = vec![];
                    while from.elapsed() < Duration::from_secs(seconds) || took.is_empty() {
                        took.push(calls(&c, &queue, format!("calls-{}-{k}-{}", std::process::id(), took.len())).await?);
                    }
                    anyhow::Ok(took)
                })
            });
            let mut all = vec![];
            for t in futures::future::join_all(tasks).await {
                all.extend(t??);
            }
            for (i, what) in ["start", "signal", "update"].into_iter().enumerate() {
                let mut took: Vec<_> = all.iter().map(|t| t[i]).collect();
                took.sort();
                println!("{what}: p50 {:.1} ms, p99 {:.1} ms", at(&took, 0.5), at(&took, 0.99));
            }
        }
        "flood" => flood::run(&args[1], &args[2], &args[3], args[4].parse()?, &args[5..]).await?,
        "cold" => {
            let queue = args[2].clone();
            let n: Vec<u64> = args[3..9].iter().map(|x| x.parse()).collect::<Result<_, _>>()?;
            let (size, fill, open, readers, rate, seconds) = (n[0], n[1], n[2], n[3], n[4], n[5]);
            let c = Arc::new(c);
            let tasks = (0..100).map(|k| {
                let (c, queue) = (c.clone(), queue.clone());
                tokio::spawn(async move {
                    for i in (k..fill).step_by(100) {
                        one(&c, &queue, "steps", size, format!("cold-{i}")).await?;
                    }
                    anyhow::Ok(())
                })
            });
            for t in futures::future::join_all(tasks).await {
                t??;
            }
            for beside in [0, readers] {
                let from = Instant::now();
                let until = from + Duration::from_secs(seconds);
                let reading = (0..beside).map(|k| {
                    let c = c.clone();
                    tokio::spawn(async move {
                        let mut took = vec![];
                        // Each reads its own part of them, in no order.
                        let mut i = k * 7_919;
                        while Instant::now() < until {
                            if rate > 0 {
                                let due = Duration::from_secs_f64((k + beside * took.len() as u64) as f64 / rate as f64);
                                tokio::time::sleep(due.saturating_sub(from.elapsed())).await;
                            }
                            i = (i + 104_729) % fill;
                            let begun = Instant::now();
                            let h = c.get_workflow_handle::<Steps>(format!("cold-{i}"));
                            let events = h.fetch_history(WorkflowFetchHistoryOptions::default()).into_events().await?.len() as u64;
                            anyhow::ensure!(events == 5 + 6 * size, "{} has {events} events", format!("cold-{i}"));
                            took.push(begun.elapsed());
                        }
                        anyhow::Ok(took)
                    })
                });
                let reading: Vec<_> = reading.collect();
                let calling: Vec<_> = (0..open).map(|k| {
                    let (c, queue) = (c.clone(), queue.clone());
                    tokio::spawn(async move {
                        let mut took = vec![];
                        while Instant::now() < until {
                            took.push(calls(&c, &queue, format!("calls-{}-{beside}-{k}-{}", std::process::id(), took.len())).await?);
                        }
                        anyhow::Ok(took)
                    })
                }).collect();
                let (mut all, mut read) = (vec![], vec![]);
                for t in futures::future::join_all(calling).await {
                    all.extend(t??);
                }
                for t in futures::future::join_all(reading).await {
                    read.extend(t??);
                }
                print!("{beside} readers: {} workflows", all.len());
                for (i, what) in ["start", "signal", "update"].into_iter().enumerate() {
                    let mut took: Vec<_> = all.iter().map(|t| t[i]).collect();
                    took.sort();
                    print!(" | {what} {:.1} / {:.1} / {:.1}", at(&took, 0.5), at(&took, 0.99), at(&took, 1.0));
                }
                if !read.is_empty() {
                    read.sort();
                    print!(" | {} histories {:.1} / {:.1} / {:.1}", read.len(), at(&read, 0.5), at(&read, 0.99), at(&read, 1.0));
                }
                println!();
            }
        }
        _ => {
            let h = c.get_workflow_handle::<Steps>(args[2].clone());
            let json = h.fetch_history(WorkflowFetchHistoryOptions::default()).to_json().await?;
            let history = |json: &[u8]| temporalio_client::WorkflowHistory::from_json(json);
            let events = history(&json)?.into_events().await?;
            println!("{} events", events.len());
            std::fs::write(&args[4], prost::Message::encode_to_vec(&History { events }))?;
            let replayer = WorkflowReplayer::new(
                WorkflowReplayerOptions::new()
                    .register_workflow::<Steps>()?
                    .register_workflow::<Counter>()?
                    .build(),
            )?;
            let rounds: usize = args[3].parse()?;
            for _ in 0..4 {
                let all = (0..rounds).map(|_| history(&json)).collect::<Result<Vec<_>, _>>()?;
                let from = Instant::now();
                for r in replayer.replay_workflows(all).await? {
                    if let Some(why) = r.replay_failure {
                        anyhow::bail!("{why}");
                    }
                }
                println!("{:.3} ms each", from.elapsed().as_secs_f64() * 1000.0 / rounds as f64);
            }
        }
    }
    Ok(())
}
