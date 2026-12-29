//! The gRPC transport between the SDK and the server. Every RPC the SDK
//! makes passes through `Wire::call`, which writes it down and holds polls
//! back so that tasks run one at a time, in the order `drive` in
//! tests/conformance.blood runs them.

use bytes::{Buf, BufMut, Bytes};
use futures::FutureExt;
use prost::Message;
use std::{
    fmt::Write as _,
    fs::File,
    io::Write as _,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use temporalio_client::callback_based::{
    CallbackBasedGrpcService, GrpcRequest, GrpcSuccessResponse,
};
use temporalio_common::protos::temporal::api::{
    history::v1::{HistoryEvent, history_event::Attributes},
    workflowservice::v1::PollWorkflowTaskQueueResponse,
};
use tonic::{
    Request, Status,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    codegen::http::uri::PathAndQuery,
    metadata::MetadataMap,
    transport::Channel,
};

/// Messages as the bytes they already are.
#[derive(Clone, Default)]
struct Raw;

impl Codec for Raw {
    type Encode = Bytes;
    type Decode = Bytes;
    type Encoder = Raw;
    type Decoder = Raw;
    fn encoder(&mut self) -> Raw {
        Raw
    }
    fn decoder(&mut self) -> Raw {
        Raw
    }
}

impl Encoder for Raw {
    type Item = Bytes;
    type Error = Status;
    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put(item);
        Ok(())
    }
}

impl Decoder for Raw {
    type Item = Bytes;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}

/// Reads and changes the workflow under test without being recorded.
pub trait Observer: Send + Sync {
    fn history(&self) -> futures::future::BoxFuture<'_, Vec<HistoryEvent>>;
    /// What happens to the run while a worker holds its first workflow task.
    fn while_task_held(&self) -> futures::future::BoxFuture<'_, ()>;
}

pub struct Wire {
    channel: Channel,
    record: Mutex<File>,
    calls: AtomicU64,
    /// Answers the server hasn't taken yet.
    answering: AtomicUsize,
    /// Workflow tasks handed out.
    tasks: AtomicUsize,
    stopping: AtomicBool,
    observer: Arc<dyn Observer>,
}

fn hex(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len() * 2);
    for b in data {
        let _ = write!(out, "{b:02x}");
    }
    out
}

impl Wire {
    pub fn new(channel: Channel, record: File, observer: Arc<dyn Observer>) -> Arc<Self> {
        Arc::new(Wire {
            channel,
            record: Mutex::new(record),
            calls: AtomicU64::new(0),
            answering: AtomicUsize::new(0),
            tasks: AtomicUsize::new(0),
            stopping: AtomicBool::new(false),
            observer,
        })
    }

    /// Ends the polls held back, so the worker can shut down.
    pub fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    pub fn service(self: Arc<Self>) -> CallbackBasedGrpcService {
        CallbackBasedGrpcService {
            callback: Arc::new(move |req| {
                let wire = self.clone();
                async move { wire.call(req).await }.boxed()
            }),
        }
    }

    /// One line per request and one per answer, as
    /// tests/transcript.blood reads them.
    fn write(&self, line: String) {
        let mut file = self.record.lock().unwrap();
        writeln!(file, "{line}").expect("can't write the RPC record");
    }

    async fn call(&self, req: GrpcRequest) -> Result<GrpcSuccessResponse, Status> {
        let rpc = req.rpc.clone();
        let is_poll = rpc.starts_with("Poll");
        let is_answer = rpc.starts_with("Respond");
        if is_answer {
            self.answering.fetch_add(1, Ordering::SeqCst);
        }
        if is_poll && !self.turn(&rpc).await {
            // An empty long poll.
            return Ok(GrpcSuccessResponse { headers: Default::default(), proto: Vec::new() });
        }
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.write(format!("> {n} {rpc} {}", hex(&req.proto)));
        let sent = self.send(req).await;
        match &sent {
            Ok(r) => self.write(format!("< {n} {rpc} {}", hex(&r.proto))),
            Err(s) => self.write(format!("! {n} {rpc} {:?} {}", s.code(), hex(s.message().as_bytes()))),
        }
        if is_answer {
            self.answering.fetch_sub(1, Ordering::SeqCst);
        }
        if let Ok(r) = &sent
            && rpc == "PollWorkflowTaskQueue"
            && PollWorkflowTaskQueueResponse::decode(&r.proto[..])
                .is_ok_and(|task| !task.task_token.is_empty())
            && self.tasks.fetch_add(1, Ordering::SeqCst) == 0
        {
            self.observer.while_task_held().await;
        }
        sent
    }

    async fn send(&self, req: GrpcRequest) -> Result<GrpcSuccessResponse, Status> {
        let path = PathAndQuery::try_from(format!("/{}/{}", req.service, req.rpc))
            .map_err(|e| Status::internal(e.to_string()))?;
        let mut headers = req.headers;
        for name in ["content-type", "te", "user-agent"] {
            headers.remove(name);
        }
        let request = Request::from_parts(
            MetadataMap::from_headers(headers),
            Default::default(),
            req.proto,
        );
        let mut client = tonic::client::Grpc::new(self.channel.clone())
            .max_decoding_message_size(usize::MAX);
        client.ready().await.map_err(|e| Status::unavailable(e.to_string()))?;
        let response = client.unary(request, path, Raw).await?;
        let (metadata, proto, _) = response.into_parts();
        Ok(GrpcSuccessResponse { headers: metadata.into_headers(), proto: proto.to_vec() })
    }

    /// Waits until it is `rpc`'s turn to poll: activities before the
    /// workflow task, and nothing while an answer is on its way. False if
    /// the worker is stopping.
    async fn turn(&self, rpc: &str) -> bool {
        loop {
            if self.stopping.load(Ordering::SeqCst) {
                return false;
            }
            if self.answering.load(Ordering::SeqCst) == 0 {
                let now = Progress::of(&self.observer.history().await);
                let ready = match rpc {
                    "PollWorkflowTaskQueue" => !now.closed && !now.open_activity && !now.task_held,
                    "PollActivityTaskQueue" => !now.closed && now.open_activity,
                    _ => true,
                };
                if ready {
                    return true;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Where a run is, from its history.
#[derive(Debug, Default)]
pub struct Progress {
    pub closed: bool,
    /// A worker has answered a workflow task.
    pub began: bool,
    open_activity: bool,
    /// A worker holds the workflow task. A retry's task isn't in history.
    task_held: bool,
}

impl Progress {
    pub fn of(events: &[HistoryEvent]) -> Self {
        let mut open = Vec::new();
        let mut out = Progress::default();
        for e in events {
            match &e.attributes {
                Some(Attributes::ActivityTaskScheduledEventAttributes(_)) => open.push(e.event_id),
                Some(Attributes::ActivityTaskCompletedEventAttributes(a)) => {
                    open.retain(|id| *id != a.scheduled_event_id)
                }
                Some(Attributes::ActivityTaskFailedEventAttributes(a)) => {
                    open.retain(|id| *id != a.scheduled_event_id)
                }
                Some(Attributes::ActivityTaskTimedOutEventAttributes(a)) => {
                    open.retain(|id| *id != a.scheduled_event_id)
                }
                Some(Attributes::WorkflowTaskStartedEventAttributes(_)) => out.task_held = true,
                Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => {
                    out.task_held = false;
                    out.began = true;
                }
                Some(
                    Attributes::WorkflowTaskFailedEventAttributes(_)
                    | Attributes::WorkflowTaskTimedOutEventAttributes(_),
                ) => out.task_held = false,
                Some(
                    Attributes::WorkflowExecutionCompletedEventAttributes(_)
                    | Attributes::WorkflowExecutionFailedEventAttributes(_)
                    | Attributes::WorkflowExecutionTerminatedEventAttributes(_)
                    | Attributes::WorkflowExecutionTimedOutEventAttributes(_)
                    | Attributes::WorkflowExecutionCanceledEventAttributes(_)
                    | Attributes::WorkflowExecutionContinuedAsNewEventAttributes(_),
                ) => out.closed = true,
                _ => {}
            }
        }
        out.open_activity = !open.is_empty();
        out
    }
}
