//! On SERVERS dev servers of Temporal, each with a worker and AT_ONCE threads
//! that run the property, each one order after another.

use std::{collections::HashMap, env, fs::File, io::Write, path::PathBuf, thread, time::Duration};

use bench::{Activities, FulfillOrder, Line, Order, Shop, Trouble};
use proptest::{
    prelude::*,
    test_runner::{Config, TestError, TestRunner},
};
use prost_wkt_types::FieldMask;
use temporalio_client::{Client, NamespacedClient, WorkflowCancelOptions, WorkflowGetResultOptions, grpc::WorkflowService};
use temporalio_common::{
    data_converters::{PayloadConverter, RawValue},
    protos::temporal::api::{
        common::v1::{FastForwardConfig, Payloads, TimeSkippingConfig, WorkflowExecution, WorkflowType},
        enums::v1::FastForwardPollingResult,
        taskqueue::v1::TaskQueue,
        workflow::v1::WorkflowExecutionOptions,
        workflowservice::v1::{PollWorkflowExecutionTimeSkippingRequest, StartWorkflowExecutionRequest, UpdateWorkflowExecutionOptionsRequest},
    },
};
use temporalio_sdk::{
    Runtime, Worker, WorkerOptions,
    testing::{DevServerLogLevel, EphemeralExe, LocalServer, LocalWorkflowEnvironmentOptions, WorkflowEnvironment},
};
use tonic::IntoRequest;

const QUEUE: &str = "orders";

/// A dev server and its worker.
struct Environment {
    tokio: tokio::runtime::Runtime,
    client: Client,
    activities: Activities,
    server: Option<WorkflowEnvironment<LocalServer>>,
}

impl Environment {
    fn start() -> Self {
        let tokio = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let activities = Activities::default();
        let (server, mut worker) = tokio.block_on(async {
            let options = LocalWorkflowEnvironmentOptions::builder()
                .server_executable(EphemeralExe::ExistingPath(PathBuf::from(env::var("TEMPORAL_DEV_SERVER").unwrap()).display().to_string()))
                .log_level(DevServerLogLevel::Never)
                .build();
            let server = WorkflowEnvironment::start_local(options).await.unwrap();
            let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
            let options = WorkerOptions::new(QUEUE).register_activities(activities.clone()).register_workflow::<FulfillOrder>().unwrap().build();
            let worker = Worker::new(&runtime, server.client().clone(), options).unwrap();
            (server, worker)
        });
        let handle = tokio.handle().clone();
        thread::spawn(move || handle.block_on(async { worker.run().await }));
        Self { tokio, client: server.client().clone(), activities, server: Some(server) }
    }

    /// Runs the workflow to its end, and skips its waits. The SDK's options have
    /// no time skipping, so the requests that set it are written out.
    async fn fulfill(&self, order: Order, canceled_after: Option<Duration>) -> String {
        let id = order.id.clone();
        let mut client = self.client.clone();
        let skipping = TimeSkippingConfig { enabled: true, ..Default::default() };
        let until = |duration: Duration| TimeSkippingConfig {
            fast_forward_config: Some(FastForwardConfig { id: "cancel".into(), duration: Some(duration.try_into().unwrap()), ..Default::default() }),
            ..skipping.clone()
        };
        let request = StartWorkflowExecutionRequest {
            namespace: client.namespace(),
            workflow_id: id.clone(),
            workflow_type: Some(WorkflowType { name: "FulfillOrder".into() }),
            task_queue: Some(TaskQueue { name: QUEUE.into(), ..Default::default() }),
            input: Some(Payloads { payloads: RawValue::from_value(&order, &PayloadConverter::default()).payloads }),
            request_id: uuid::Uuid::new_v4().to_string(),
            workflow_execution_timeout: Some(Duration::from_secs(24 * 60 * 60).try_into().unwrap()),
            time_skipping_config: Some(canceled_after.map_or(skipping.clone(), until)),
            ..Default::default()
        };
        client.start_workflow_execution(request.into_request()).await.unwrap();
        let handle = client.get_workflow_handle::<FulfillOrder>(&id);
        let workflow = Some(WorkflowExecution { workflow_id: id, ..Default::default() });
        if canceled_after.is_some() && self.reached(workflow.clone()).await {
            let _ = handle.cancel(WorkflowCancelOptions::default()).await; // it may be over
            let request = UpdateWorkflowExecutionOptionsRequest {
                namespace: client.namespace(),
                workflow_execution: workflow,
                workflow_execution_options: Some(WorkflowExecutionOptions { time_skipping_config: Some(skipping), ..Default::default() }),
                update_mask: Some(FieldMask { paths: vec!["time_skipping_config".into()] }),
                ..Default::default()
            };
            let _ = client.update_workflow_execution_options(request.into_request()).await;
        }
        handle.get_result(WorkflowGetResultOptions::default()).await.unwrap()
    }

    /// Waits until the workflow's clock is at the cancellation, or it is over.
    async fn reached(&self, workflow_execution: Option<WorkflowExecution>) -> bool {
        let mut client = self.client.clone();
        loop {
            let request = PollWorkflowExecutionTimeSkippingRequest {
                namespace: client.namespace(),
                workflow_execution: workflow_execution.clone(),
                fast_forward_id: "cancel".into(),
                ..Default::default()
            };
            let answer = client.poll_workflow_execution_time_skipping(request.into_request()).await.unwrap().into_inner();
            match answer.fast_forward_polling_result() {
                FastForwardPollingResult::FastForwardCompleted => return true,
                FastForwardPollingResult::FastForwardFailed => return false,
                _ => {}
            }
        }
    }
}

prop_compose! {
    fn line()(sku in 0..20usize, quantity in 1..=5u64, cents in 1..=10_000u64) -> Line { Line { sku, quantity, cents } }
}
prop_compose! {
    // One in eight is refused.
    fn trouble(can_refuse: bool)(attempts in 0..=3u32, after_work: bool, refused in 0..8u8) -> Trouble {
        Trouble { attempts, after_work, refused: can_refuse && refused == 7 }
    }
}
prop_compose! {
    fn troubles()(reserve in trouble(true), charge in trouble(true), ship in trouble(true), release in trouble(false), refund in trouble(false), recall in trouble(false))
        -> HashMap<&'static str, Trouble> {
        HashMap::from([("reserve", reserve), ("charge", charge), ("ship", ship), ("release", release), ("refund", refund), ("recall", recall)])
    }
}

fn number(name: &str) -> u32 {
    env::var(name).unwrap().parse().unwrap()
}

#[test]
fn an_order_is_never_left_half_done() {
    let (servers, at_once) = (number("SERVERS"), number("AT_ONCE"));
    thread::scope(|scope| {
        for _ in 0..servers {
            scope.spawn(|| {
                let mut env = Environment::start();
                thread::scope(|scope| {
                    for _ in 0..at_once {
                        scope.spawn(|| never_half_done(&env, number("CASES") / servers / at_once));
                    }
                });
                env.tokio.block_on(env.server.take().unwrap().shutdown()).unwrap();
            });
        }
    });
}

fn never_half_done(env: &Environment, cases: u32) {
    let mut runner = TestRunner::new(Config { cases, failure_persistence: None, ..Config::default() });
    // Half a minute before this minute. All else happens at whole minutes.
    let canceled_after = prop_oneof![Just(None), (1..=120u64).prop_map(|minute| Some(Duration::from_secs(60 * minute - 30)))];
    let result = runner.run(&(prop::collection::vec(line(), 1..=20), troubles(), canceled_after), |(lines, troubles, canceled_after)| {
        let order = Order { id: uuid::Uuid::new_v4().to_string(), lines };
        env.activities.shops.lock().unwrap().insert(order.id.clone(), Shop::new(troubles));
        let end = env.tokio.block_on(env.fulfill(order.clone(), canceled_after));
        let shop = env.activities.shops.lock().unwrap().remove(&order.id).unwrap();
        check(&order, &shop, &end)
    });
    match result {
        Ok(()) => File::options().append(true).create(true).open(env::var("TALLY").unwrap()).unwrap().write_all(&vec![b'.'; cases as usize]).unwrap(),
        Err(TestError::Fail(why, case)) => panic!("{why}\nthe smallest case found: {case:#?}"),
        Err(e) => panic!("{e}"),
    }
}

fn check(order: &Order, shop: &Shop, end: &str) -> Result<(), TestCaseError> {
    let total: u64 = order.lines.iter().map(|line| line.quantity * line.cents).sum();
    prop_assert!(shop.charges.len() <= 1 && shop.shipments <= 1);
    if end == "shipped" {
        prop_assert_eq!((shop.shipments, shop.recalled), (1, 0));
        prop_assert_eq!((shop.charges.iter().sum::<u64>(), shop.refunded), (total, 0));
        prop_assert_eq!(shop.reserved.as_ref(), Some(&order.lines));
    } else {
        prop_assert_eq!(shop.shipments, shop.recalled);
        prop_assert_eq!(shop.charges.iter().sum::<u64>(), shop.refunded);
        prop_assert_eq!(shop.stock, [100; 20]);
    }
    Ok(())
}
