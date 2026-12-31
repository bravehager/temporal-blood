//! The Rust side of the comparison: a worker with the workflows of
//! `../perf.blood`, a client that drives either worker, and a replayer.
//!
//!     temporal-perf-rust worker ADDRESS QUEUE
//!     temporal-perf-rust load ADDRESS QUEUE KIND N OPEN SECONDS [RATE]
//!         RATE is how many start a second, if OPEN are enough for that
//!     temporal-perf-rust start ADDRESS QUEUE ID
//!     temporal-perf-rust calls ADDRESS QUEUE OPEN SECONDS
//!     temporal-perf-rust replay ADDRESS WORKFLOW_ID ROUNDS FILE
#![allow(unreachable_pub)]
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

async fn client(address: &str) -> anyhow::Result<Client> {
    let connection =
        Connection::connect(ConnectionOptions::new(format!("http://{address}").parse::<temporalio_client::Url>()?).build())
            .await?;
    Ok(Client::new(connection, ClientOptions::new("default").build())?)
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
    let c = client(&args[1]).await?;
    match args[0].as_str() {
        "worker" => {
            let runtime = Runtime::from_current_tokio(Default::default())?;
            let options = WorkerOptions::new(args[2].clone())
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
