//! Nexus operations with the Rust SDK: one workflow that calls them in the way
//! its input says, and a service that a worker of the same namespace handles.
//! tests/rust_nexus_histories_tests.blood has the same workflow in Blood, and
//! replays what this one leaves in history.

use serde::{Deserialize, Serialize};
use std::{error::Error, time::Duration};
use temporalio_client::{Client, WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_common::protos::temporal::api::{
    nexus::v1::{EndpointSpec, EndpointTarget, endpoint_target::{Variant, Worker as Target}},
    operatorservice::v1::CreateNexusEndpointRequest,
};
use temporalio_client::grpc::OperatorService;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    ApplicationFailure, CancellableFuture, NexusOperationCancellationType, WorkflowContext, WorkflowResult,
    nexus::{
        NexusContext, NexusOperationError, NexusOperationOptions, NexusServiceClientOptions,
        TemporalNexusClient, TemporalOperationError, TemporalOperationResult, temporal_nexus_service_handler,
    },
};

/// What the workflow can do, each a scenario.
pub const KINDS: [&str; 16] = [
    "sync", "sync_fails", "refused", "async", "async_fails", "times_out",
    "cancel_completed", "cancel_requested", "cancel_try", "cancel_abandon",
    "cancel_before_sent", "cancel_before_started", "cancel_before_started_try",
    "cancel_twice", "client_cancels", "two_at_once",
];

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct Charge {
    pub order: String,
    /// What becomes of it: `ok`, `fails`, `refused`, `waits`, or `late`, which
    /// waits and takes the handler three seconds to start.
    pub end: String,
}

#[nexus_rpc::service(name = "Payments")]
pub trait Payments {
    #[operation(name = "quote")]
    fn quote(input: Charge) -> u64;
    #[operation(name = "charge")]
    fn charge(input: Charge) -> String;
}

pub struct Handlers;

#[temporal_nexus_service_handler(service = Payments)]
impl Handlers {
    #[temporal_operation]
    async fn quote(&self, _ctx: NexusContext, _c: TemporalNexusClient, input: Charge) -> Result<TemporalOperationResult<u64>, TemporalOperationError> {
        match input.end.as_str() {
            "fails" => Err(nexus_rpc::OperationError::failed("no such order").into()),
            "refused" => Err(nexus_rpc::HandlerError::new(nexus_rpc::HandlerErrorType::BadRequest, "no order given").into()),
            _ => Ok(TemporalOperationResult::Sync(500)),
        }
    }

    #[temporal_operation]
    async fn charge(&self, _ctx: NexusContext, c: TemporalNexusClient, input: Charge) -> Result<TemporalOperationResult<String>, TemporalOperationError> {
        if input.end == "late" {
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        let id = format!("charge-{}", input.order);
        c.start_workflow(ChargeWorkflow::run, input, c.workflow_start_options(id).build()).await
    }
}

#[workflow]
#[derive(Default)]
pub struct ChargeWorkflow;

#[workflow_methods]
impl ChargeWorkflow {
    #[run(name = "charge")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: Charge) -> WorkflowResult<String> {
        match input.end.as_str() {
            "fails" => return Err(ApplicationFailure::builder("declined".to_owned()).type_name("Declined".to_owned()).non_retryable(true).build().into()),
            "waits" | "late" => ctx.cancelled().await,
            _ => return Ok(format!("charged {}", input.order)),
        };
        Err(temporalio_sdk::WorkflowTermination::cancelled())
    }
}

#[workflow]
#[derive(Default)]
pub struct Checkout;

fn said<T: std::fmt::Display>(r: Result<T, NexusOperationError>) -> String {
    match r {
        Ok(v) => v.to_string(),
        Err(e) if e.as_cancelled().is_some() => "canceled".to_owned(),
        Err(e) if e.as_timeout().is_some() => "timed out".to_owned(),
        Err(_) => "failed".to_owned(),
    }
}

#[workflow_methods]
impl Checkout {
    #[run(name = "checkout")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, kind: String) -> WorkflowResult<String> {
        let payments = ctx.nexus_client(Payments, NexusServiceClientOptions::new("harness-payments").build());
        let order = ctx.workflow_id().to_owned();
        let with = |end: &str| Charge { order: order.clone(), end: end.to_owned() };
        let second = Duration::from_secs(1);
        let cancel = |how: NexusOperationCancellationType| NexusOperationOptions::builder().cancellation_type(how).build();
        use NexusOperationCancellationType::*;
        Ok(match kind.as_str() {
            "sync" => said(payments.execute(Payments::quote, with("ok"), Default::default()).await),
            "sync_fails" => said(payments.execute(Payments::quote, with("fails"), Default::default()).await),
            "refused" => said(payments.execute(Payments::quote, with("refused"), Default::default()).await),
            "async" => {
                let charge = match payments.start(Payments::charge, with("ok"), Default::default()).await {
                    Ok(h) => h,
                    Err(e) => return Ok(format!("not started: {e}")),
                };
                let has_token = charge.operation_token().is_some();
                format!("{}, {has_token}", said(charge.result().await))
            }
            "async_fails" => said(payments.execute(Payments::charge, with("fails"), Default::default()).await),
            "times_out" => {
                let options = NexusOperationOptions::builder().schedule_to_close_timeout(3 * second).build();
                said(payments.execute(Payments::charge, with("waits"), options).await)
            }
            "cancel_completed" | "cancel_requested" | "cancel_try" | "cancel_abandon" | "cancel_twice" => {
                let options = cancel(match kind.as_str() {
                    "cancel_requested" => WaitCancellationRequested,
                    "cancel_try" => TryCancel,
                    "cancel_abandon" => Abandon,
                    _ => WaitCancellationCompleted,
                });
                let charge = match payments.start(Payments::charge, with("waits"), options).await {
                    Ok(h) => h,
                    Err(e) => return Ok(format!("not started: {e}")),
                };
                charge.cancel();
                if kind == "cancel_twice" {
                    charge.cancel();
                }
                let result = said(charge.result().await);
                // The server tells the handler, and what comes of it gets here.
                ctx.timer(second).await;
                result
            }
            "cancel_before_sent" => {
                let start = payments.start(Payments::charge, with("waits"), Default::default());
                start.cancel();
                let result = said(start.await.map(|_| "started"));
                ctx.timer(second).await;
                result
            }
            "cancel_before_started" | "cancel_before_started_try" => {
                let start = payments.start(Payments::charge, with("late"), cancel(if kind == "cancel_before_started" { WaitCancellationCompleted } else { TryCancel }));
                ctx.timer(second).await;
                start.cancel();
                let result = match start.await {
                    Ok(h) => format!("started, {}", said(h.result().await)),
                    Err(e) => said::<String>(Err(e)),
                };
                ctx.timer(3 * second).await;
                result
            }
            "client_cancels" => said(payments.execute(Payments::charge, with("waits"), Default::default()).await),
            "two_at_once" => {
                let quote = payments.execute(Payments::quote, with("ok"), Default::default());
                let charge = payments.execute(Payments::charge, with("ok"), Default::default());
                let (a, b) = temporalio_sdk::workflows::join!(quote, charge);
                format!("{}, {}", said(a), said(b))
            }
            _ => return Ok(format!("no scenario named {kind}")),
        })
    }
}

/// Has the endpoint lead to `queue`.
pub async fn create_endpoint(client: &Client, queue: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    let spec = EndpointSpec {
        name: "harness-payments".to_owned(),
        description: None,
        target: Some(EndpointTarget { variant: Some(Variant::Worker(Target { namespace: "default".to_owned(), task_queue: queue.to_owned() })) }),
    };
    match client.clone().create_nexus_endpoint(tonic::Request::new(CreateNexusEndpointRequest { spec: Some(spec) })).await {
        Err(e) if e.code() != tonic::Code::AlreadyExists => Err(e.into()),
        _ => Ok(()),
    }
}

/// Runs scenario `kind` and returns what the workflow says came of it.
pub async fn run(client: &Client, kind: &str, workflow_id: &str, queue: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    let handle = client.start_workflow(Checkout::run, kind.to_owned(), WorkflowStartOptions::new(queue, workflow_id).build()).await?;
    if kind == "client_cancels" {
        tokio::time::sleep(Duration::from_secs(1)).await;
        handle.cancel(Default::default()).await?;
    }
    Ok(handle.get_result(WorkflowGetResultOptions::default()).await?)
}
