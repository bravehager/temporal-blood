//! Whether a server kept every promise, whatever happened to it meanwhile.
//!
//!     temporal-perf-rust audit ADDRESS,... NAMESPACE,... QUEUE CLIENTS SECONDS
//!     temporal-perf-rust audit-worker ADDRESS QUEUE
//!     temporal-perf-rust audit-read ADDRESS NAMESPACE FILE
//!         reads every history. If there is no FILE yet, it writes there what they are, and otherwise it
//!         says how many are the same, how many can't be read and why, and fails if any is different
//!
//! Clients start workflows and send them signals and updates, each through any of the addresses,
//! and do the activities themselves. A call that fails is made again with the same request ID
//! until someone answers it. Whatever an answer says is written down: that a run started, a
//! signal was taken, what an update gave, that an activity's result was taken, how a run
//! ended, and what a history looked like. After SECONDS each client ends its workflow.
//! Then all of it is compared with what the server has:
//!
//! - Every run is there with the ID that was told, and has ended.
//! - Every signal, update and result is in its history once, as it was told, and nothing else is.
//! - Every history that was ever read is the beginning of the one that is there now.
//! - No read gave less than one before it.
//! - The list of workflows has each once, as completed.
//!
//! It shares no code with the server, and uses plain requests, so that no SDK hides a failure.
//! The exit code is 1 if anything is wrong.
use crate::{Acts, Counter};
use futures::StreamExt;
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, RetryOptions, grpc::WorkflowService, tonic,
};
use temporalio_common::protos::temporal::api::{
    common::v1::{Payload, Payloads, WorkflowExecution, WorkflowType},
    enums::v1::{EventType, HistoryEventFilterType, UpdateWorkflowExecutionLifecycleStage, WorkflowExecutionStatus},
    history::v1::{HistoryEvent, history_event::Attributes},
    taskqueue::v1::TaskQueue,
    update::v1::{Input, Meta, Request, WaitPolicy, outcome},
    workflowservice::v1::*,
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, Runtime, SyncWorkflowContext, Worker, WorkerOptions, WorkflowContext, WorkflowResult,
};
use tonic::{Code, Status};

/// Keeps what it is told, in order. After every third note it has someone confirm it.
#[workflow]
#[derive(Default)]
pub struct Book {
    notes: Vec<String>,
    ended: bool,
}
#[workflow_methods]
impl Book {
    #[run(name = "Book")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, queue: String) -> WorkflowResult<Vec<String>> {
        let mut confirmed = vec![];
        loop {
            let want = 3 * (confirmed.len() + 1);
            ctx.wait_condition(|s| s.notes.len() >= want || s.ended).await?;
            if ctx.state(|s| s.notes.len() < want) {
                break;
            }
            let mut options = ActivityOptions::start_to_close_timeout(Duration::from_secs(3));
            options.task_queue = Some(format!("{queue}-acts"));
            let name = format!("{}", confirmed.len());
            confirmed.push(ctx.execute_activity(Acts::confirm, name, options).await?);
        }
        ctx.timer(Duration::from_millis(200)).await;
        let mut all = ctx.state(|s| s.notes.clone());
        all.extend(confirmed);
        Ok(all)
    }
    #[signal(name = "note")]
    pub fn note(&mut self, _ctx: &mut SyncWorkflowContext<Self>, id: String) {
        self.notes.push(id);
    }
    #[signal(name = "end")]
    pub fn end(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.ended = true;
    }
    /// Gives the note's place.
    #[update(name = "post")]
    pub fn post(&mut self, _ctx: &mut SyncWorkflowContext<Self>, id: String) -> u64 {
        self.notes.push(id);
        self.notes.len() as u64
    }
}

pub async fn work(address: &str, queue: &str) -> anyhow::Result<()> {
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let options = WorkerOptions::new(queue)
        .register_workflow::<Book>()?
        .register_workflow::<Counter>()?
        .build();
    Worker::new(&runtime, crate::client(address).await?, options)?.run().await?;
    Ok(())
}

/// What clients were told of one workflow.
#[derive(Default, Clone)]
struct Told {
    namespace: usize,
    id: String,
    run_id: String,
    /// Each signal that was sent, and whether an answer said that it was taken.
    signals: Vec<String>,
    /// Each update, and what it gave.
    updates: Vec<(String, u64)>,
    /// Lengths and hashes of histories that someone read.
    reads: Vec<(usize, u64)>,
    result: Option<Vec<String>>,
}

struct Audit {
    namespaces: Vec<String>,
    queue: String,
    /// One for each address.
    services: Vec<Box<dyn WorkflowService>>,
    told: Mutex<BTreeMap<String, Told>>,
    /// Results of activities that were taken, by workflow.
    confirmed: Mutex<HashMap<String, Vec<String>>>,
    wrong: Mutex<Vec<String>>,
    failures: Mutex<BTreeMap<String, u64>>,
    answers: AtomicU64,
    last_answer: Mutex<(Instant, Duration)>,
    numbers: AtomicU64,
    from: Instant,
}

fn hash(h: u64, data: &[u8]) -> u64 {
    data.iter().fold(h, |h, b| (h ^ *b as u64).wrapping_mul(0x0000_0100_0000_01b3))
}

fn text(value: &str) -> Payload {
    Payload {
        metadata: [("encoding".to_string(), b"json/plain".to_vec())].into(),
        data: format!("\"{value}\"").into_bytes(),
        ..Default::default()
    }
}

fn texts(value: &str) -> Option<Payloads> {
    Some(Payloads { payloads: vec![text(value)] })
}

/// The JSON of the first payload, without quotes if it is a string.
fn said(p: &Option<Payloads>) -> String {
    let data = p.as_ref().and_then(|p| p.payloads.first()).map(|p| p.data.clone()).unwrap_or_default();
    String::from_utf8_lossy(&data).trim_matches('"').to_string()
}

fn strings(json: &str) -> Vec<String> {
    json.trim_matches(['[', ']']).split(',').filter(|s| !s.is_empty()).map(|s| s.trim_matches('"').to_string()).collect()
}

/// A history without tasks at its end, which are there only for who asks.
fn lasting(mut events: Vec<HistoryEvent>) -> Vec<HistoryEvent> {
    while events.last().is_some_and(|e| matches!(e.event_type(), EventType::WorkflowTaskScheduled | EventType::WorkflowTaskStarted)) {
        events.pop();
    }
    events
}

fn hash_of(events: &[HistoryEvent]) -> u64 {
    events.iter().fold(0xcbf2_9ce4_8422_2325, |h, e| hash(h, &in_order(e)))
}

/// An event's bytes. Headers can have several keys, and those come in no order.
fn in_order(e: &HistoryEvent) -> Vec<u8> {
    let mut e = e.clone();
    if let Some(Attributes::WorkflowExecutionStartedEventAttributes(a)) = &mut e.attributes {
        a.header = None;
    }
    e.encode_to_vec()
}

fn with_deadline<T>(message: T, seconds: u64) -> tonic::Request<T> {
    let mut r = tonic::Request::new(message);
    r.set_timeout(Duration::from_secs(seconds));
    r
}

/// What is wrong, if what was told of a workflow is compared with the events that are there.
/// `confirmed` are the activity results that were taken.
fn compare(t: &Told, events: &[HistoryEvent], confirmed: &[String]) -> Vec<String> {
    let mut wrong = vec![];
        for (i, e) in events.iter().enumerate() {
            if e.event_id != i as i64 + 1 {
                wrong.push(format!("{}: event {} is at place {}", t.id, e.event_id, i + 1));
                return wrong;
            }
        }
        for (n, h) in &t.reads {
            if *n > events.len() || hash_of(&events[..*n]) != *h {
                wrong.push(format!("{}: {n} events that someone has read aren't the same any more", t.id));
            }
        }
        let (mut signals, mut updates, mut results): (Vec<String>, HashMap<String, u64>, Vec<String>) = Default::default();
        let mut answers: HashMap<i64, String> = HashMap::new();
        for e in events {
            match &e.attributes {
                Some(Attributes::WorkflowExecutionStartedEventAttributes(a)) if a.original_execution_run_id != t.run_id => {
                    wrong.push(format!("{}: run {} was told, and {} is there", t.id, t.run_id, a.original_execution_run_id));
                }
                Some(Attributes::WorkflowExecutionSignaledEventAttributes(a)) if a.signal_name == "note" => signals.push(said(&a.input)),
                Some(Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(a)) => {
                    let id = a.accepted_request.as_ref().and_then(|r| r.meta.as_ref()).map(|m| m.update_id.clone()).unwrap_or_default();
                    *updates.entry(id.clone()).or_default() += 1;
                    answers.insert(e.event_id, id);
                }
                Some(Attributes::WorkflowExecutionUpdateCompletedEventAttributes(a)) => {
                    let id = answers.get(&a.accepted_event_id).cloned().unwrap_or_default();
                    let gave = match a.outcome.as_ref().and_then(|o| o.value.clone()) {
                        Some(outcome::Value::Success(p)) => said(&Some(p)),
                        other => format!("{other:?}"),
                    };
                    if let Some((_, told)) = t.updates.iter().find(|u| u.0 == id)
                        && told.to_string() != gave
                    {
                        wrong.push(format!("{}: update {id} was told to give {told}, and {gave} is there", t.id));
                    }
                }
                Some(Attributes::ActivityTaskCompletedEventAttributes(a)) => results.push(said(&a.result)),
                _ => {}
            }
        }
        for id in &t.signals {
            let n = signals.iter().filter(|s| *s == id).count();
            if n != 1 {
                wrong.push(format!("{}: signal {id} was taken, and is there {n} times", t.id));
            }
        }
        for (id, _) in &t.updates {
            let n = updates.get(id).copied().unwrap_or(0);
            if n != 1 {
                wrong.push(format!("{}: update {id} was done, and is there {n} times", t.id));
            }
        }
        if signals.len() != t.signals.len() || updates.len() != t.updates.len() {
            wrong.push(format!("{}: {} signals and {} updates are there, and {} and {} were sent", t.id, signals.len(), updates.len(), t.signals.len(), t.updates.len()));
        }
        for r in confirmed {
            let n = results.iter().filter(|s| *s == r).count();
            if n != 1 {
                wrong.push(format!("{}: result {r} was taken, and is there {n} times", t.id));
            }
        }
        let Some(Attributes::WorkflowExecutionCompletedEventAttributes(a)) = events.last().and_then(|e| e.attributes.clone()) else {
            wrong.push(format!("{}: it hasn't ended: {:?}", t.id, events.last().map(|e| e.event_type())));
            return wrong;
        };
        let result = strings(&said(&a.result));
        if t.result.as_ref().is_some_and(|told| *told != result) {
            wrong.push(format!("{}: it was told to have ended with {:?}, and {result:?} is there", t.id, t.result));
        }
        let (mut want, mut got) = ([signals, updates.into_keys().collect(), results].concat(), result);
        want.sort();
        got.sort();
        if want != got {
            wrong.push(format!("{}: its history has {want:?}, and it ended with {got:?}", t.id));
        }
    wrong
}

impl Audit {
    fn blame(&self, what: String) {
        eprintln!("WRONG at {:.1} s: {what}", self.from.elapsed().as_secs_f64());
        self.wrong.lock().unwrap().push(what);
    }

    fn number(&self) -> u64 {
        self.numbers.fetch_add(1, Relaxed)
    }

    /// Numbers that look random, and are others in each run.
    fn pick(&self, n: u64) -> u64 {
        let mut x = self.number().wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ std::process::id() as u64;
        x = (x ^ (x >> 31)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (x ^ (x >> 29)) % n
    }

    fn any(&self) -> Box<dyn WorkflowService> {
        self.services[self.pick(self.services.len() as u64) as usize].clone()
    }

    fn answered(&self) {
        self.answers.fetch_add(1, Relaxed);
        let mut last = self.last_answer.lock().unwrap();
        let gap = last.0.elapsed();
        if gap > Duration::from_secs(2) {
            let now = self.from.elapsed().as_secs_f64();
            println!("{now:6.1} s: the first answer in {:.1} s", gap.as_secs_f64());
        }
        *last = (Instant::now(), gap.max(last.1));
    }

    /// Notes a failure and waits a little. False if trying again makes no sense.
    async fn goes_on(&self, call: &str, s: &Status, tries: u64) -> bool {
        *self.failures.lock().unwrap().entry(format!("{call} {:?}", s.code())).or_default() += 1;
        let again = matches!(
            s.code(),
            Code::Unavailable | Code::DeadlineExceeded | Code::ResourceExhausted | Code::Unknown | Code::Internal | Code::Cancelled | Code::Aborted
        );
        if again {
            tokio::time::sleep(Duration::from_millis((20 << tries.min(4)) + self.pick(50))).await;
        }
        again
    }

    async fn start(&self, t: &Told) -> Option<String> {
        let request_id = format!("start-{}", t.id);
        for tries in 0.. {
            let r = StartWorkflowExecutionRequest {
                namespace: self.namespaces[t.namespace].clone(),
                workflow_id: t.id.clone(),
                workflow_type: Some(WorkflowType { name: "Book".into() }),
                task_queue: Some(TaskQueue { name: self.queue.clone(), ..Default::default() }),
                input: texts(&self.queue),
                request_id: request_id.clone(),
                ..Default::default()
            };
            match self.any().start_workflow_execution(with_deadline(r, 5)).await {
                Ok(r) => {
                    self.answered();
                    return Some(r.into_inner().run_id);
                }
                Err(s) if self.goes_on("start", &s, tries).await => {}
                Err(s) => {
                    self.blame(format!("{}: the start was refused: {s}", t.id));
                    return None;
                }
            }
        }
        None
    }

    /// True once an answer said that it was taken.
    async fn signal(&self, t: &Told, name: &str, id: &str) -> bool {
        for tries in 0.. {
            let r = SignalWorkflowExecutionRequest {
                namespace: self.namespaces[t.namespace].clone(),
                workflow_execution: Some(WorkflowExecution { workflow_id: t.id.clone(), run_id: t.run_id.clone() }),
                signal_name: name.into(),
                input: if name == "note" { texts(id) } else { None },
                request_id: id.into(),
                ..Default::default()
            };
            match self.any().signal_workflow_execution(with_deadline(r, 5)).await {
                Ok(_) => {
                    self.answered();
                    return true;
                }
                // The run may have ended because of a try whose answer was lost.
                Err(s) if name == "end" && tries > 0 && s.code() == Code::NotFound => return false,
                Err(s) if self.goes_on("signal", &s, tries).await => {}
                Err(s) => {
                    self.blame(format!("{}: signal {id} was refused: {s}", t.id));
                    return false;
                }
            }
        }
        false
    }

    async fn update(&self, t: &Told, id: &str) -> Option<u64> {
        let mut tries = 0;
        loop {
            let r = UpdateWorkflowExecutionRequest {
                namespace: self.namespaces[t.namespace].clone(),
                workflow_execution: Some(WorkflowExecution { workflow_id: t.id.clone(), run_id: t.run_id.clone() }),
                wait_policy: Some(WaitPolicy { lifecycle_stage: UpdateWorkflowExecutionLifecycleStage::Completed as i32 }),
                request: Some(Request {
                    meta: Some(Meta { update_id: id.into(), identity: "audit".into() }),
                    input: Some(Input { name: "post".into(), args: texts(id), ..Default::default() }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            match self.any().update_workflow_execution(with_deadline(r, 20)).await {
                Ok(r) => {
                    self.answered();
                    match r.into_inner().outcome.and_then(|o| o.value) {
                        Some(outcome::Value::Success(p)) => return said(&Some(p)).parse().ok(),
                        Some(outcome::Value::Failure(f)) => {
                            self.blame(format!("{}: update {id} failed: {}", t.id, f.message));
                            return None;
                        }
                        // It isn't done yet.
                        None => {}
                    }
                }
                Err(s) if self.goes_on("update", &s, tries).await => {}
                Err(s) => {
                    self.blame(format!("{}: update {id} was refused: {s}", t.id));
                    return None;
                }
            }
            tries += 1;
        }
    }

    /// All events that there are. With `wait`, only once the run has ended.
    async fn history(&self, t: &Told, wait: bool, service: Option<usize>) -> Option<Vec<HistoryEvent>> {
        let (mut events, mut token, mut tries) = (vec![], vec![], 0);
        loop {
            let r = GetWorkflowExecutionHistoryRequest {
                namespace: self.namespaces[t.namespace].clone(),
                execution: Some(WorkflowExecution { workflow_id: t.id.clone(), run_id: t.run_id.clone() }),
                next_page_token: token.clone(),
                wait_new_event: wait,
                history_event_filter_type: if wait { HistoryEventFilterType::CloseEvent } else { HistoryEventFilterType::AllEvent } as i32,
                ..Default::default()
            };
            let mut service = service.map_or_else(|| self.any(), |i| self.services[i].clone());
            match service.get_workflow_execution_history(with_deadline(r, if wait { 30 } else { 5 })).await {
                Ok(r) => {
                    self.answered();
                    let r = r.into_inner();
                    events.extend(r.history.unwrap_or_default().events);
                    token = r.next_page_token;
                    if token.is_empty() {
                        return Some(events);
                    }
                }
                Err(s) if self.goes_on("history", &s, tries).await => {
                    // From the beginning, as another server may not know the token.
                    (events, token) = (vec![], vec![]);
                    tries += 1;
                }
                Err(s) => {
                    self.blame(format!("{}: its history can't be read: {s}", t.id));
                    return None;
                }
            }
        }
    }

    /// One workflow after the other until `until`.
    async fn live(&self, k: u64, until: Instant) {
        let mut number = 0;
        while Instant::now() < until {
            let mut t = Told {
                namespace: k as usize % self.namespaces.len(),
                id: format!("audit-{}-{k}-{number}", std::process::id()),
                ..Default::default()
            };
            let Some(run_id) = self.start(&t).await else { continue };
            t.run_id = run_id;
            number += 1;
            // Whatever becomes of this client, the run has to be there.
            self.told.lock().unwrap().insert(t.id.clone(), t.clone());
            for i in 0..6 + self.pick(8) {
                let id = format!("{}-{i}", t.id);
                match self.pick(5) {
                    0 | 1 => {
                        if self.signal(&t, "note", &id).await {
                            t.signals.push(id);
                        }
                    }
                    2 | 3 => {
                        if let Some(place) = self.update(&t, &id).await {
                            t.updates.push((id, place));
                        }
                    }
                    _ => {
                        let Some(events) = self.history(&t, false, None).await else { continue };
                        let events = lasting(events);
                        if let Some((before, _)) = t.reads.last().filter(|r| r.0 > events.len()) {
                            self.blame(format!("{}: a read gave {} events, and one before it {before}", t.id, events.len()));
                        }
                        t.reads.push((events.len(), hash_of(&events)));
                    }
                }
            }
            let end = format!("{}-end", t.id);
            self.signal(&t, "end", &end).await;
            if let Some(Attributes::WorkflowExecutionCompletedEventAttributes(a)) =
                self.history(&t, true, None).await.unwrap_or_default().last().and_then(|e| e.attributes.clone())
            {
                t.result = Some(strings(&said(&a.result)));
            }
            self.told.lock().unwrap().insert(t.id.clone(), t);
        }
    }

    /// Does activities, as a worker without an SDK.
    async fn confirm(&self, namespace: usize) {
        loop {
            let r = PollActivityTaskQueueRequest {
                namespace: self.namespaces[namespace].clone(),
                task_queue: Some(TaskQueue { name: format!("{}-acts", self.queue), ..Default::default() }),
                identity: "audit".into(),
                ..Default::default()
            };
            let task = match self.any().poll_activity_task_queue(with_deadline(r, 70)).await {
                Ok(r) => r.into_inner(),
                Err(s) => {
                    self.goes_on("poll", &s, 2).await;
                    continue;
                }
            };
            if task.task_token.is_empty() {
                continue;
            }
            let id = task.workflow_execution.unwrap_or_default().workflow_id;
            let result = format!("confirmed-{}", self.number());
            for tries in 0..8 {
                let r = RespondActivityTaskCompletedRequest {
                    task_token: task.task_token.clone(),
                    result: texts(&result),
                    namespace: self.namespaces[namespace].clone(),
                    identity: "audit".into(),
                    ..Default::default()
                };
                match self.any().respond_activity_task_completed(with_deadline(r, 5)).await {
                    Ok(_) => {
                        self.answered();
                        self.confirmed.lock().unwrap().entry(id).or_default().push(result);
                        break;
                    }
                    // It was taken before and the answer lost, or the attempt took too long.
                    Err(s) if s.code() == Code::NotFound => break,
                    Err(s) if self.goes_on("complete activity", &s, tries).await => {}
                    Err(s) => {
                        self.blame(format!("{id}: an activity's result was refused: {s}"));
                        break;
                    }
                }
            }
        }
    }

    async fn check(&self, t: &Told, service: usize) {
        let Some(events) = self.history(t, false, Some(service)).await else { return };
        let confirmed = self.confirmed.lock().unwrap().get(&t.id).cloned().unwrap_or_default();
        for what in compare(t, &events, &confirmed) {
            self.blame(what);
        }
    }

    /// The list of workflows has each of `all` once.
    async fn check_list(&self, namespace: usize, all: &[Told]) {
        let mut listed: HashMap<String, (u64, i32)> = HashMap::new();
        let mut token = vec![];
        let mut tries = 0;
        loop {
            let r = ListWorkflowExecutionsRequest {
                namespace: self.namespaces[namespace].clone(),
                page_size: 1_000,
                next_page_token: token.clone(),
                query: "WorkflowType = 'Book'".into(),
            };
            match self.any().list_workflow_executions(with_deadline(r, 20)).await {
                Ok(r) => {
                    let r = r.into_inner();
                    for x in r.executions {
                        let status = x.status;
                        let n = listed.entry(x.execution.unwrap_or_default().run_id).or_default();
                        *n = (n.0 + 1, status);
                    }
                    token = r.next_page_token;
                    if token.is_empty() {
                        break;
                    }
                }
                Err(s) if self.goes_on("list", &s, tries).await => {
                    (token, listed, tries) = (vec![], HashMap::new(), tries + 1);
                }
                Err(s) => return self.blame(format!("the list can't be read: {s}")),
            }
        }
        let ours: Vec<&Told> = all.iter().filter(|t| t.namespace == namespace).collect();
        for t in &ours {
            match listed.get(&t.run_id) {
                Some((1, s)) if *s == WorkflowExecutionStatus::Completed as i32 => {}
                other => self.blame(format!("{}: the list has it as {other:?}", t.id)),
            }
        }
        if listed.len() != ours.len() {
            self.blame(format!("{}: the list has {} workflows, and {} were started", self.namespaces[namespace], listed.len(), ours.len()));
        }
    }
}

/// How long everything may take to end once the clients have stopped.
const LONGEST_END: Duration = Duration::from_secs(60);

pub async fn run(args: &[String]) -> anyhow::Result<bool> {
    let (clients, seconds): (u64, u64) = (args[3].parse()?, args[4].parse()?);
    let mut services = vec![];
    for address in args[0].split(',') {
        let url = format!("http://{address}").parse::<temporalio_client::Url>()?;
        let c = Connection::connect(ConnectionOptions::new(url).retry_options(RetryOptions::no_retries()).build()).await?;
        services.push(Client::new(c, ClientOptions::new("default").build())?.connection().workflow_service());
    }
    let a = Arc::new(Audit {
        namespaces: args[1].split(',').map(String::from).collect(),
        queue: args[2].clone(),
        services,
        told: Default::default(),
        confirmed: Default::default(),
        wrong: Default::default(),
        failures: Default::default(),
        answers: Default::default(),
        last_answer: Mutex::new((Instant::now(), Duration::ZERO)),
        numbers: Default::default(),
        from: Instant::now(),
    });
    for n in 0..a.namespaces.len() {
        for _ in 0..16 {
            let a = a.clone();
            tokio::spawn(async move { a.confirm(n).await });
        }
    }
    let until = a.from + Duration::from_secs(seconds);
    let living: Vec<_> = (0..clients)
        .map(|k| {
            let a = a.clone();
            tokio::spawn(async move { a.live(k, until).await })
        })
        .collect();
    for l in living {
        // What it waits for is found below.
        let _ = tokio::time::timeout_at((until + LONGEST_END).into(), l).await;
    }
    let all: Vec<Told> = a.told.lock().unwrap().values().cloned().collect();
    let answers = a.answers.load(Relaxed);
    let gap = a.last_answer.lock().unwrap().1;
    println!(
        "{} workflows, {answers} answers in {:.0} s, no answer for {:.1} s at most, failures {:?}",
        all.len(), a.from.elapsed().as_secs_f64(), gap.as_secs_f64(), a.failures.lock().unwrap()
    );
    let mut checks = tokio::task::JoinSet::new();
    for (i, t) in all.iter().enumerate() {
        let (a, t) = (a.clone(), t.clone());
        checks.spawn(async move { a.check(&t, i % a.services.len()).await });
        if checks.len() >= 64 {
            checks.join_next().await;
        }
    }
    while checks.join_next().await.is_some() {}
    for n in 0..a.namespaces.len() {
        a.check_list(n, &all).await;
    }
    let wrong = a.wrong.lock().unwrap().len();
    let confirmed: usize = a.confirmed.lock().unwrap().values().map(|c| c.len()).sum();
    println!(
        "checked {} starts, {} signals, {} updates, {confirmed} activity results, {} reads and the lists: {wrong} wrong",
        all.len(),
        all.iter().map(|t| t.signals.len()).sum::<usize>(),
        all.iter().map(|t| t.updates.len()).sum::<usize>(),
        all.iter().map(|t| t.reads.len()).sum::<usize>(),
    );
    Ok(wrong == 0)
}

async fn history_of(s: &mut Box<dyn WorkflowService>, namespace: &str, id: &str, run_id: &str) -> Result<Vec<HistoryEvent>, Status> {
    let (mut events, mut token) = (vec![], vec![]);
    loop {
        let r = GetWorkflowExecutionHistoryRequest {
            namespace: namespace.into(),
            execution: Some(WorkflowExecution { workflow_id: id.into(), run_id: run_id.into() }),
            next_page_token: token,
            ..Default::default()
        };
        let r = s.get_workflow_execution_history(with_deadline(r, 3)).await?.into_inner();
        events.extend(r.history.unwrap_or_default().events);
        token = r.next_page_token;
        if token.is_empty() {
            return Ok(events);
        }
    }
}

/// True if no history is another than FILE says.
pub async fn read(address: &str, namespace: &str, file: &str) -> anyhow::Result<bool> {
    let url = format!("http://{address}").parse::<temporalio_client::Url>()?;
    let c = Connection::connect(ConnectionOptions::new(url).retry_options(RetryOptions::no_retries()).build()).await?;
    let mut s = Client::new(c, ClientOptions::new("default").build())?.connection().workflow_service();
    let mut all: Vec<(String, String, Option<u64>)> = vec![];
    if let Ok(known) = std::fs::read_to_string(file) {
        for line in known.lines() {
            let p: Vec<&str> = line.split(' ').collect();
            all.push((p[0].into(), p[1].into(), Some(p[2].parse()?)));
        }
    } else {
        let mut token = vec![];
        loop {
            let r = ListWorkflowExecutionsRequest { namespace: namespace.into(), page_size: 1_000, next_page_token: token, query: String::new() };
            let r = s.list_workflow_executions(with_deadline(r, 20)).await?.into_inner();
            all.extend(r.executions.into_iter().filter_map(|x| x.execution).map(|e| (e.workflow_id, e.run_id, None)));
            token = r.next_page_token;
            if token.is_empty() {
                break;
            }
        }
    }
    let (mut same, mut different, mut refused, mut lines) = (0, 0, BTreeMap::<String, u64>::new(), String::new());
    // All of them the first time, and then some hundreds.
    let step = if all.first().is_some_and(|a| a.2.is_some()) { all.len().div_ceil(500) } else { 1 };
    let mut reads = futures::stream::iter(all.iter().step_by(step.max(1)).cloned())
        .map(|(id, run_id, was)| {
            let (mut s, namespace) = (s.clone(), namespace.to_string());
            async move { (history_of(&mut s, &namespace, &id, &run_id).await, id, run_id, was) }
        })
        .buffer_unordered(32);
    while let Some((went, id, run_id, was)) = reads.next().await {
        match went {
            Ok(events) => {
                let now = hash_of(&lasting(events));
                lines += &format!("{id} {run_id} {now}\n");
                if was.is_none_or(|w| w == now) { same += 1 } else { different += 1 }
            }
            Err(e) => *refused.entry(format!("{:?} {}", e.code(), e.message())).or_default() += 1,
        }
    }
    drop(reads);
    if all.first().is_none_or(|a| a.2.is_none()) {
        std::fs::write(file, lines)?;
    }
    println!("{same} same, {different} different, refused {refused:?}");
    Ok(different == 0)
}

/// The checker is worth nothing if it doesn't see what it is for.
#[cfg(test)]
mod tests {
    use super::*;
    use temporalio_common::protos::temporal::api::{
        history::v1::*,
        update::v1::Outcome,
    };

    fn history() -> Vec<HistoryEvent> {
        let list = Payloads {
            payloads: vec![Payload { data: br#"["w-0","w-1","confirmed-7"]"#.to_vec(), ..Default::default() }],
        };
        let all = [
            (EventType::WorkflowExecutionStarted, Attributes::WorkflowExecutionStartedEventAttributes(WorkflowExecutionStartedEventAttributes { original_execution_run_id: "run".into(), ..Default::default() })),
            (EventType::WorkflowExecutionSignaled, Attributes::WorkflowExecutionSignaledEventAttributes(WorkflowExecutionSignaledEventAttributes { signal_name: "note".into(), input: texts("w-0"), ..Default::default() })),
            (EventType::WorkflowExecutionUpdateAccepted, Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(WorkflowExecutionUpdateAcceptedEventAttributes { accepted_request: Some(Request { meta: Some(Meta { update_id: "w-1".into(), ..Default::default() }), ..Default::default() }), ..Default::default() })),
            (EventType::WorkflowExecutionUpdateCompleted, Attributes::WorkflowExecutionUpdateCompletedEventAttributes(WorkflowExecutionUpdateCompletedEventAttributes { accepted_event_id: 3, outcome: Some(Outcome { value: Some(outcome::Value::Success(Payloads { payloads: vec![Payload { data: b"2".to_vec(), ..Default::default() }] })) }), ..Default::default() })),
            (EventType::ActivityTaskCompleted, Attributes::ActivityTaskCompletedEventAttributes(ActivityTaskCompletedEventAttributes { result: texts("confirmed-7"), ..Default::default() })),
            (EventType::WorkflowExecutionCompleted, Attributes::WorkflowExecutionCompletedEventAttributes(WorkflowExecutionCompletedEventAttributes { result: Some(list), ..Default::default() })),
        ];
        numbered(all.into_iter().map(|(kind, a)| HistoryEvent { event_type: kind as i32, attributes: Some(a), ..Default::default() }).collect())
    }

    fn numbered(mut events: Vec<HistoryEvent>) -> Vec<HistoryEvent> {
        for (i, e) in events.iter_mut().enumerate() {
            e.event_id = i as i64 + 1;
        }
        events
    }

    fn told() -> Told {
        Told {
            id: "w".into(),
            run_id: "run".into(),
            signals: vec!["w-0".into()],
            updates: vec![("w-1".into(), 2)],
            reads: vec![(2, hash_of(&history()[..2])), (5, hash_of(&history()[..5]))],
            result: Some(vec!["w-0".into(), "w-1".into(), "confirmed-7".into()]),
            ..Default::default()
        }
    }

    fn finds(what: &str, events: Vec<HistoryEvent>) {
        let wrong = compare(&told(), &events, &["confirmed-7".into()]);
        assert!(wrong.iter().any(|w| w.contains(what)), "looked for {what:?} in {wrong:?}");
    }

    fn without(i: usize) -> Vec<HistoryEvent> {
        let mut h = history();
        h.remove(i);
        numbered(h)
    }

    #[test]
    fn nothing_is_wrong_with_what_was_told() {
        assert_eq!(compare(&told(), &history(), &["confirmed-7".into()]), Vec::<String>::new());
    }

    #[test]
    fn finds_what_was_lost_or_doubled() {
        finds("signal w-0 was taken, and is there 0 times", without(1));
        finds("update w-1 was done, and is there 0 times", without(2));
        finds("result confirmed-7 was taken, and is there 0 times", without(4));
        for i in [1, 4] {
            let mut h = history();
            h.insert(i, h[i].clone());
            finds("is there 2 times", numbered(h));
        }
    }

    #[test]
    fn finds_a_history_that_went_back_or_changed() {
        finds("aren't the same any more", history()[..4].to_vec());
        finds("it hasn't ended", history()[..5].to_vec());
        let mut h = history();
        h[4].version = 1;
        finds("aren't the same any more", h);
        let mut h = history();
        h.swap(1, 2);
        finds("event 3 is at place 2", h);
    }

    #[test]
    fn finds_another_run_or_answer() {
        let mut h = history();
        if let Some(Attributes::WorkflowExecutionStartedEventAttributes(a)) = &mut h[0].attributes {
            a.original_execution_run_id = "other".into();
        }
        finds("run run was told, and other is there", h);
        let mut t = told();
        t.updates[0].1 = 3;
        assert!(compare(&t, &history(), &[])[0].contains("was told to give 3, and 2 is there"));
        t = told();
        t.result = Some(vec![]);
        assert!(compare(&t, &history(), &[])[0].contains("it was told to have ended with"));
    }
}
