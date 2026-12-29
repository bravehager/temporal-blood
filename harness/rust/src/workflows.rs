//! The scenarios of tests/demo.blood, written for the Rust SDK: the
//! same names, inputs, options and results.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::Duration,
};
use temporalio_common::{RetryPolicy, data_converters::MultiArgs2};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityCloseTimeouts, ActivityOptions, ApplicationFailure, LocalActivityOptions, SyncWorkflowContext, WorkflowContext, WorkflowContextView,
    WorkflowResult,
    activities::{ActivityContext, ActivityError},
    workflows::{join, select},
};

/// How many signals `long` waits for.
pub const LONG_SIGNALS: u64 = 300;

fn options() -> ActivityOptions {
    ActivityOptions::start_to_close_timeout(Duration::from_secs(10))
}

fn options_with(retry: RetryPolicy) -> ActivityOptions {
    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
        .retry_policy(retry)
        .build()
}

/// Counts calls per workflow type, outside workflow state: how a broken
/// worker recovers. Workflow code must not do this; these scenarios break
/// that rule to misbehave.
fn calls(workflow_type: &'static str) -> u32 {
    static CALLS: Mutex<Option<HashMap<&'static str, u32>>> = Mutex::new(None);
    let mut calls = CALLS.lock().unwrap();
    let n = calls.get_or_insert_default().entry(workflow_type).or_default();
    *n += 1;
    *n
}

pub struct Demo;

#[activities]
impl Demo {
    #[activity(name = "greet")]
    pub async fn greet(_ctx: ActivityContext, name: String) -> Result<String, ActivityError> {
        Ok(format!("hello, {name}"))
    }

    #[activity(name = "greet_times")]
    pub async fn greet_times(
        _ctx: ActivityContext,
        args: MultiArgs2<String, u64>,
    ) -> Result<String, ActivityError> {
        let MultiArgs2(name, times) = args;
        Ok(vec![format!("hello, {name}"); times as usize].join("; "))
    }

    #[activity(name = "flaky")]
    pub async fn flaky(ctx: ActivityContext, _name: String) -> Result<String, ActivityError> {
        let attempt = ctx.info().attempt;
        if attempt < 3 {
            let failure = ApplicationFailure::builder(format!("flaky: attempt {attempt} fails"))
                .type_name("ApplicationFailure".to_owned())
                .build();
            return Err(failure.into());
        }
        Ok("ok on attempt 3+".to_owned())
    }
}

#[workflow]
#[derive(Default)]
pub struct Hello;

#[workflow_methods]
impl Hello {
    #[run(name = "hello")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        Ok(ctx.execute_activity(Demo::greet, input, options()).await?)
    }
}

/// `hello`; the harness terminates it while a worker holds its task.
#[workflow]
#[derive(Default)]
pub struct Terminated;

#[workflow_methods]
impl Terminated {
    #[run(name = "terminated")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        Ok(ctx.execute_activity(Demo::greet, input, options()).await?)
    }
}

/// `hello`, on a worker that panics on its first two tasks.
#[workflow]
#[derive(Default)]
pub struct TaskFailure;

#[workflow_methods]
impl TaskFailure {
    #[run(name = "task_failure")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        if calls("task_failure") <= 2 {
            panic!("worker trouble");
        }
        Ok(ctx.execute_activity(Demo::greet, input, options()).await?)
    }
}

/// `hello`, on a worker whose first task schedules an activity with no
/// timeout, which every Temporal server refuses.
#[workflow]
#[derive(Default)]
pub struct BadCommand;

#[workflow_methods]
impl BadCommand {
    #[run(name = "bad_command")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let options = if calls("bad_command") == 1 {
            ActivityOptions::start_to_close_timeout(Duration::ZERO)
        } else {
            options()
        };
        Ok(ctx.execute_activity(Demo::greet, input, options).await?)
    }
}

#[workflow]
#[derive(Default)]
pub struct Timer;

#[workflow_methods]
impl Timer {
    #[run(name = "timer")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        ctx.timer(Duration::from_secs(5)).await;
        let greeting = ctx.execute_activity(Demo::greet, input, options()).await?;
        Ok(format!("{greeting} after 5 seconds"))
    }
}

#[workflow]
#[derive(Default)]
pub struct Parallel;

#[workflow_methods]
impl Parallel {
    #[run(name = "parallel")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let (a, b, c) = join!(
            ctx.execute_activity(Demo::greet, format!("{input}-a"), options()),
            ctx.execute_activity(Demo::greet, format!("{input}-b"), options()),
            ctx.execute_activity(Demo::greet, format!("{input}-c"), options()),
        );
        Ok(format!("{}|{}|{}", a?, b?, c?))
    }
}

#[workflow]
#[derive(Default)]
pub struct Signals {
    added: Vec<String>,
}

#[workflow_methods]
impl Signals {
    #[run(name = "signals")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, _input: String) -> WorkflowResult<String> {
        ctx.wait_condition(|s| s.added.len() >= 3).await?;
        Ok(ctx.state(|s| s.added[..3].join(",")))
    }

    #[signal(name = "add")]
    pub fn add(&mut self, _ctx: &mut SyncWorkflowContext<Self>, value: String) {
        self.added.push(value);
    }
}

#[workflow]
#[derive(Default)]
pub struct Long {
    added: u64,
}

#[workflow_methods]
impl Long {
    #[run(name = "long")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, _input: String) -> WorkflowResult<u64> {
        ctx.wait_condition(|s| s.added >= LONG_SIGNALS).await?;
        Ok(LONG_SIGNALS)
    }

    #[signal(name = "add")]
    pub fn add(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _value: String) {
        self.added += 1;
    }
}

#[workflow]
#[derive(Default)]
pub struct Retry;

#[workflow_methods]
impl Retry {
    #[run(name = "retry")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let retry = RetryPolicy::builder().initial_interval(Duration::from_secs(1)).build();
        Ok(ctx.execute_activity(Demo::flaky, input, options_with(retry)).await?)
    }
}

#[workflow]
#[derive(Default)]
pub struct Exhausted;

#[workflow_methods]
impl Exhausted {
    #[run(name = "exhausted")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let retry = RetryPolicy::builder().maximum_attempts(2).build();
        Ok(ctx.execute_activity(Demo::flaky, input, options_with(retry)).await?)
    }
}

#[workflow]
#[derive(Default)]
pub struct LongInterval;

#[workflow_methods]
impl LongInterval {
    #[run(name = "long_interval")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let retry = RetryPolicy::builder().initial_interval(Duration::from_secs(300)).build();
        Ok(ctx.execute_activity(Demo::greet, input, options_with(retry)).await?)
    }
}

#[workflow]
#[derive(Default)]
pub struct Race;

#[workflow_methods]
impl Race {
    #[run(name = "race")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let won = select! {
            _ = ctx.timer(Duration::from_secs(5)) => "timer",
            _ = ctx.execute_activity(Demo::greet, input, options()) => "activity",
        };
        Ok(won.to_owned())
    }
}

#[workflow]
#[derive(Default)]
pub struct Repeat;

#[workflow_methods]
impl Repeat {
    #[run(name = "repeat")]
    pub async fn run(
        ctx: &mut WorkflowContext<Self>,
        input: MultiArgs2<String, u64>,
    ) -> WorkflowResult<String> {
        Ok(ctx.execute_activity(Demo::greet_times, input, options()).await?)
    }
}

/// Between them, its activities set every timeout.
#[workflow]
#[derive(Default)]
pub struct ActivityTimeouts;

#[workflow_methods]
impl ActivityTimeouts {
    #[run(name = "activity_timeouts")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let whole = Duration::from_secs(30);
        let options = ActivityOptions::schedule_to_close_timeout(whole);
        ctx.execute_activity(Demo::greet, input.clone(), options).await?;
        let options = ActivityOptions::with_close_timeouts(ActivityCloseTimeouts::ScheduleAndStartToClose {
            schedule_to_close: whole,
            start_to_close: Duration::from_secs(10),
        })
        .schedule_to_start_timeout(Duration::from_secs(20))
        .heartbeat_timeout(Duration::from_secs(5))
        .build();
        Ok(ctx.execute_activity(Demo::greet, input, options).await?)
    }
}

/// Local activities: one whose marker says all it can, one that waits for
/// each retry in a timer, and an ordinary one after them.
#[workflow]
#[derive(Default)]
pub struct Locals;

#[workflow_methods]
impl Locals {
    #[run(name = "locals")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let noted = LocalActivityOptions::builder()
            .start_to_close_timeout(Duration::from_secs(10))
            .include_arguments_in_marker(true)
            .summary("Greeting".to_owned())
            .build();
        let first = ctx.execute_local_activity(Demo::greet, input.clone(), noted).await?;
        let retried = LocalActivityOptions::builder()
            .start_to_close_timeout(Duration::from_secs(10))
            .timer_backoff_threshold(Duration::from_millis(500))
            .build();
        let second = ctx.execute_local_activity(Demo::flaky, input.clone(), retried).await?;
        let third = ctx.execute_activity(Demo::greet, input, options()).await?;
        Ok(format!("{first}; {second}; {third}"))
    }
}

/// Asks for patches: one twice, one it deprecates, and two in one task.
#[workflow]
#[derive(Default)]
pub struct Patches;

#[workflow_methods]
impl Patches {
    #[run(name = "patches")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let first = ctx.patched("first");
        let greeting = ctx.execute_activity(Demo::greet, input.clone(), options()).await?;
        let again = ctx.patched("first");
        ctx.timer(Duration::from_secs(1)).await;
        let going = ctx.deprecate_patch("going");
        let added = ctx.patched("added");
        ctx.execute_activity(Demo::greet, input, options()).await?;
        Ok(format!("{greeting} {first} {again} {going} {added}"))
    }
}

/// Greets the guests that updates name, and closes after two.
#[workflow]
#[derive(Default)]
pub struct Tally {
    names: Vec<String>,
    pending: u64,
}

#[workflow_methods]
impl Tally {
    #[run(name = "TallyWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, _input: String) -> WorkflowResult<String> {
        ctx.wait_condition(|s| s.names.len() >= 2 && s.pending == 0).await?;
        let mut names = ctx.state(|s| s.names.clone());
        names.sort();
        Ok(names.join(","))
    }

    #[update(name = "add")]
    pub async fn add(
        ctx: &mut WorkflowContext<Self>,
        who: String,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        ctx.state_mut(|s| s.pending += 1);
        let greeted = ctx.execute_activity(Demo::greet, who.clone(), options()).await;
        ctx.state_mut(|s| s.pending -= 1);
        let greeting = greeted?;
        ctx.state_mut(|s| s.names.push(who));
        Ok(greeting)
    }

    #[update_validator(add)]
    fn check_add(&self, _ctx: &WorkflowContextView, who: &String) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if who.ends_with("bad") { Err("not welcome".into()) } else { Ok(()) }
    }
}
