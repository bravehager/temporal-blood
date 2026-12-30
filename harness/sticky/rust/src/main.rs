//! `chain` of histories.blood with Temporal's Rust SDK, for the same table:
//! steps, workflows at once and the cache's size, on the server at
//! 127.0.0.1:7233 or `$TEMPORAL`.

use std::{error::Error, str::FromStr, time::{Duration, Instant, SystemTime}};
use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, Runtime, Worker, WorkerOptions, WorkflowContext, WorkflowResult,
    activities::{ActivityContext, ActivityError},
    runtime::RuntimeOptions,
};

const INPUT: &str = "0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789";

pub struct Steps;
#[activities]
impl Steps {
    #[activity(name = "step")]
    pub async fn step(_ctx: ActivityContext, input: String) -> Result<String, ActivityError> { Ok(input) }
}

#[workflow]
#[derive(Default)]
pub struct Chain;
#[workflow_methods]
impl Chain {
    #[run(name = "chain")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, steps: u64) -> WorkflowResult<u64> {
        let mut total = 0;
        for _ in 0..steps {
            let options = ActivityOptions::start_to_close_timeout(Duration::from_secs(10));
            total += ctx.execute_activity(Steps::step, INPUT.to_owned(), options).await?.len() as u64;
        }
        Ok(total)
    }
}

/// Processor time this program has used, in ms.
fn used_ms() -> u64 {
    let text = std::fs::read_to_string("/proc/self/stat").unwrap();
    let parts: Vec<&str> = text.split(' ').collect();
    (parts[13].parse::<u64>().unwrap() + parts[14].parse::<u64>().unwrap()) * 10
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let args: Vec<u64> = std::env::args().skip(1).map(|a| a.parse().unwrap()).collect();
    let (steps, many, cached) = (args[0], args[1], args[2]);
    let server = std::env::var("TEMPORAL").unwrap_or("http://127.0.0.1:7233".to_owned());
    let runtime = Runtime::from_current_tokio(RuntimeOptions::default())?;
    let connection = Connection::connect(ConnectionOptions::new(Url::from_str(&server)?).build()).await?;
    let client = Client::new(connection, ClientOptions::new("default").build())?;
    let queue = format!("sticky-rust-{}", SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_nanos());
    let options = WorkerOptions::new(&queue).max_cached_workflows(cached as usize).register_activities(Steps).register_workflow::<Chain>()?.build();
    let mut worker = Worker::new(&runtime, client.clone(), options)?;
    let shutdown = worker.shutdown_handle();
    let work = async {
        let (began, cpu) = (Instant::now(), used_ms());
        let mut runs = vec![];
        for i in 0..many { runs.push(client.start_workflow(Chain::run, steps, WorkflowStartOptions::new(&queue, format!("{queue}-{i}")).build()).await?); }
        let mut right = 0;
        for r in runs { if r.get_result(WorkflowGetResultOptions::default()).await? == steps * 100 { right += 1 } }
        println!("rust: steps {steps}, workflows {many}, cache {cached}: {} ms, {} ms of processor time, {right} right", began.elapsed().as_millis(), used_ms() - cpu);
        shutdown();
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    let (ran, done) = tokio::join!(worker.run(), work);
    ran?;
    done
}
