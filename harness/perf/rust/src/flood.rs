//! More load than a server can take, and what becomes of it.
//!
//!     temporal-perf-rust flood ADDRESS QUEUE KIND N PHASE...
//!
//! A PHASE is RATExSECONDS: so many calls begin in each second, whether or not the
//! earlier ones are over. KIND is one of:
//!
//! - `steps`: starts of workflows of N activities in turn. One is done once its
//!   workflow is.
//! - `open`: starts of N workflows that stay open, for `signals`. It takes no PHASE.
//! - `signals`: signals to those, each to any of them.
//!
//! A call that the server refuses is made again as the Rust SDK does it: after 1, 2
//! and 4 seconds, and it gives up 10 seconds after the first. Every second it writes a
//! line to stderr: the second, and how many calls began, were taken, were refused,
//! gave up, and how many were done. For each phase it then says the same, and how
//! long the tries that were taken took. After the last phase it waits until all is
//! done that was taken.
use crate::{Counter, Steps, at, namespace};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, RetryOptions, WorkflowGetResultOptions,
    WorkflowSignalOptions, WorkflowStartOptions,
    errors::{WorkflowInteractionError, WorkflowStartError},
};

/// How long after the last phase it waits for what was taken.
const LONGEST_DRAIN: Duration = Duration::from_secs(240);
const CONNECTIONS: u64 = 8;

async fn connect(address: &str, retries: bool) -> anyhow::Result<Client> {
    let url = format!("http://{address}").parse::<temporalio_client::Url>()?;
    let options = ConnectionOptions::new(url);
    let connection = if retries {
        Connection::connect(options.build()).await?
    } else {
        Connection::connect(options.retry_options(RetryOptions::no_retries()).build()).await?
    };
    Ok(Client::new(connection, ClientOptions::new(namespace()).build())?)
}

#[derive(Default)]
struct Counts {
    begun: AtomicU64,
    taken: AtomicU64,
    refused: AtomicU64,
    gave_up: AtomicU64,
    done: AtomicU64,
}

impl Counts {
    fn now(&self) -> [u64; 5] {
        [&self.begun, &self.taken, &self.refused, &self.gave_up, &self.done].map(|c| c.load(Relaxed))
    }
}

/// What the calls that began in a phase came to.
#[derive(Default)]
struct Phase {
    /// How long each try that was taken took, each that was refused, and each
    /// workflow.
    taken: Vec<Duration>,
    refused: Vec<Duration>,
    done: Vec<Duration>,
    /// What else calls failed with.
    others: HashMap<String, u64>,
}

struct Flood {
    quick: Vec<Client>,
    patient: Vec<Client>,
    queue: String,
    kind: String,
    n: u64,
    counts: Counts,
    phases: Vec<Mutex<Phase>>,
}

enum Went {
    Taken,
    Refused,
    Failed(String),
}

fn went(code: Option<tonic::Code>, what: String) -> Went {
    if code == Some(tonic::Code::ResourceExhausted) { Went::Refused } else { Went::Failed(what) }
}

impl Flood {
    async fn try_once(&self, i: u64, id: &str) -> Went {
        let c = &self.quick[(i % CONNECTIONS) as usize];
        if self.kind == "signals" {
            // In no order, but the same each time.
            let to = i.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(29) % self.n;
            let h = c.get_workflow_handle::<Counter>(format!("open-{to}"));
            return match h.signal(Counter::bump, (), WorkflowSignalOptions::default()).await {
                Ok(_) => Went::Taken,
                Err(WorkflowInteractionError::Rpc(s)) => went(Some(s.code()), s.to_string()),
                Err(e) => went(None, e.to_string()),
            };
        }
        let options = WorkflowStartOptions::new(self.queue.clone(), id).build();
        let r = if self.kind == "open" {
            c.start_workflow(Counter::run, u64::MAX, options).await.map(|_| ())
        } else {
            c.start_workflow(Steps::run, self.n, options).await.map(|_| ())
        };
        match r {
            Ok(_) => Went::Taken,
            // The answer to an earlier try was lost.
            Err(WorkflowStartError::AlreadyStarted { .. }) => Went::Taken,
            Err(WorkflowStartError::Rpc(s)) => went(Some(s.code()), s.to_string()),
            Err(e) => went(None, e.to_string()),
        }
    }

    async fn call(&self, i: u64, phase: usize, id: String) {
        self.counts.begun.fetch_add(1, Relaxed);
        let begun = Instant::now();
        let mut wait = 1.0;
        loop {
            let tried = Instant::now();
            match self.try_once(i, &id).await {
                Went::Taken => {
                    self.counts.taken.fetch_add(1, Relaxed);
                    self.phases[phase].lock().unwrap().taken.push(tried.elapsed());
                    break;
                }
                Went::Refused => {
                    self.counts.refused.fetch_add(1, Relaxed);
                    self.phases[phase].lock().unwrap().refused.push(tried.elapsed());
                }
                Went::Failed(why) => {
                    *self.phases[phase].lock().unwrap().others.entry(why).or_default() += 1;
                }
            }
            let jitter = 0.8 + (i.wrapping_mul(7_919) % 1_000) as f64 / 2_500.0;
            let pause = Duration::from_secs_f64(wait * jitter);
            if begun.elapsed() + pause > Duration::from_secs(10) {
                self.counts.gave_up.fetch_add(1, Relaxed);
                return;
            }
            tokio::time::sleep(pause).await;
            wait *= 2.0;
        }
        if self.kind == "steps" {
            let h = self.patient[(i % CONNECTIONS) as usize].get_workflow_handle::<Steps>(id);
            while h.get_result(WorkflowGetResultOptions::default()).await.is_err() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        self.counts.done.fetch_add(1, Relaxed);
        self.phases[phase].lock().unwrap().done.push(begun.elapsed());
    }
}

fn times(mut took: Vec<Duration>) -> String {
    if took.is_empty() {
        return "none".into();
    }
    took.sort();
    format!("p50 {:.0} ms, p99 {:.0} ms", at(&took, 0.5), at(&took, 0.99))
}

pub async fn run(address: &str, queue: &str, kind: &str, n: u64, phases: &[String]) -> anyhow::Result<()> {
    let plan: Vec<(f64, u64)> = if kind == "open" {
        vec![(1_000.0, n.div_ceil(1_000))]
    } else {
        phases
            .iter()
            .map(|p| {
                let (rate, seconds) = p.split_once('x').ok_or_else(|| anyhow::anyhow!("no phase: {p}"))?;
                anyhow::Ok((rate.parse()?, seconds.parse()?))
            })
            .collect::<Result<_, _>>()?
    };
    let (mut quick, mut patient) = (vec![], vec![]);
    for _ in 0..CONNECTIONS {
        quick.push(connect(address, false).await?);
        patient.push(connect(address, true).await?);
    }
    let flood = Arc::new(Flood {
        quick,
        patient,
        queue: queue.into(),
        kind: kind.into(),
        n,
        counts: Counts::default(),
        phases: plan.iter().map(|_| Mutex::default()).collect(),
    });
    let from = Instant::now();
    let telling = {
        let flood = flood.clone();
        tokio::spawn(async move {
            let mut before = [0; 5];
            for second in 1u64.. {
                tokio::time::sleep((from + Duration::from_secs(second)).saturating_duration_since(Instant::now())).await;
                let now = flood.counts.now();
                let d: Vec<String> = now.iter().zip(before).map(|(a, b)| (a - b).to_string()).collect();
                eprintln!("{second} {}", d.join(" "));
                before = now;
            }
        })
    };
    let (mut i, mut offset) = (0, 0.0);
    let mut ends = vec![];
    let mut calls = tokio::task::JoinSet::new();
    for (p, (rate, seconds)) in plan.iter().enumerate() {
        let count = if kind == "open" { n } else { (rate * *seconds as f64) as u64 };
        for k in 0..count {
            tokio::time::sleep((from + Duration::from_secs_f64(offset + k as f64 / rate)).saturating_duration_since(Instant::now())).await;
            let id = if kind == "open" { format!("open-{k}") } else { format!("{kind}-{}-{i}", std::process::id()) };
            let flood = flood.clone();
            calls.spawn(async move { flood.call(i, p, id).await });
            i += 1;
        }
        offset += *seconds as f64;
        tokio::time::sleep((from + Duration::from_secs_f64(offset)).saturating_duration_since(Instant::now())).await;
        ends.push(flood.counts.now());
    }
    let over = Instant::now();
    let drained = tokio::time::timeout(LONGEST_DRAIN, async { while calls.join_next().await.is_some() {} }).await.is_ok();
    telling.abort();
    let mut before = [0; 5];
    for (p, (rate, seconds)) in plan.iter().enumerate() {
        let d: Vec<f64> = ends[p].iter().zip(before).map(|(a, b)| (a - b) as f64 / *seconds as f64).collect();
        before = ends[p];
        let phase = std::mem::take(&mut *flood.phases[p].lock().unwrap());
        println!(
            "{rate} a second for {seconds} s: {:.1} taken, {:.1} refused, {:.1} gave up, {:.1} done a second | taken {} | refused {} | done {}",
            d[1], d[2], d[3], d[4], times(phase.taken), times(phase.refused), times(phase.done)
        );
        for (why, n) in phase.others {
            println!("  {n} times: {why}");
        }
    }
    let last = flood.counts.now();
    println!(
        "{} {:.1} s after that: {} taken, {} done",
        if drained { "all was done" } else { "NOT all was done" },
        over.elapsed().as_secs_f64(), last[1], last[4]
    );
    Ok(())
}
