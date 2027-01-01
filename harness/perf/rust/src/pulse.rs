//! What clients see while something happens to the servers.
//!
//!     temporal-perf-rust pulse ADDRESS,... NAMESPACE,... SECONDS
//!
//! In each namespace a workflow starts every 10 ms that nobody works on, through each
//! address in turn, and no start is tried again. For each namespace it says how long the
//! starts took, which were refused and when, and for how long no answer came.
use crate::{Counter, at};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, RetryOptions, WorkflowStartOptions,
};

const EVERY: Duration = Duration::from_millis(10);

/// When a start began, how long it took, and why it failed.
type Start = (Duration, Duration, Option<String>);

pub async fn run(addresses: &str, names: &str, seconds: u64) -> anyhow::Result<()> {
    let from = Instant::now();
    let mut all = vec![];
    for name in names.split(',') {
        let mut clients = vec![];
        for address in addresses.split(',') {
            let url = format!("http://{address}").parse::<temporalio_client::Url>()?;
            let options = ConnectionOptions::new(url).retry_options(RetryOptions::no_retries()).build();
            clients.push(Client::new(Connection::connect(options).await?, ClientOptions::new(name).build())?);
        }
        let seen: Arc<Mutex<Vec<Start>>> = Arc::default();
        let mut tick = tokio::time::interval(EVERY);
        let (name, kept) = (name.to_string(), seen.clone());
        all.push((name.clone(), seen, tokio::spawn(async move {
            let mut calls = tokio::task::JoinSet::new();
            for i in 0..seconds * 1_000 / EVERY.as_millis() as u64 {
                tick.tick().await;
                let (c, kept) = (clients[i as usize % clients.len()].clone(), kept.clone());
                let id = format!("pulse-{}-{i}", std::process::id());
                calls.spawn(async move {
                    let begun = Instant::now();
                    let r = c.start_workflow(Counter::run, u64::MAX, WorkflowStartOptions::new("nobody", id).build()).await;
                    kept.lock().unwrap().push((begun - from, begun.elapsed(), r.err().map(|e| e.to_string())));
                });
            }
            while calls.join_next().await.is_some() {}
        })));
    }
    for (name, seen, task) in all {
        task.await?;
        let seen = std::mem::take(&mut *seen.lock().unwrap());
        let mut took: Vec<Duration> = seen.iter().filter(|s| s.2.is_none()).map(|s| s.1).collect();
        let mut answers: Vec<Duration> = seen.iter().filter(|s| s.2.is_none()).map(|s| s.0 + s.1).collect();
        took.sort();
        answers.sort();
        let gap = answers.windows(2).map(|w| (w[1] - w[0], w[0])).max().unwrap_or_default();
        if took.is_empty() { println!("{name}: no start was answered"); }
        else { println!(
            "{name}: {} starts, p50 {:.0} ms, p99 {:.0} ms, at most {:.0} ms; no answer for {:.0} ms, {:.2} s after the beginning",
            took.len(), at(&took, 0.5), at(&took, 0.99), at(&took, 1.0), gap.0.as_secs_f64() * 1e3, gap.1.as_secs_f64()
        ); }
        let failed: Vec<&Start> = seen.iter().filter(|s| s.2.is_some()).collect();
        if let (Some(first), Some(last)) = (failed.iter().map(|s| s.0).min(), failed.iter().map(|s| s.0 + s.1).max()) {
            println!("  {} failed, from {:.2} s to {:.2} s, such as: {}", failed.len(), first.as_secs_f64(), last.as_secs_f64(), failed[0].2.as_ref().unwrap());
        }
    }
    Ok(())
}
