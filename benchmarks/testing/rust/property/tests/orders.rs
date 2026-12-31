use std::{collections::HashMap, env, fs::File, io::Write, thread, time::Duration};

use bench::{Activities, FulfillOrder, Line, Order, Shop, Trouble};
use proptest::{
    prelude::*,
    test_runner::{Config, TestError, TestRunner},
};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowCancelOptions, WorkflowGetResultOptions, WorkflowStartOptions,
};
use temporalio_common::protos::temporal::api::testservice::v1::{LockTimeSkippingRequest, SleepRequest, UnlockTimeSkippingRequest};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};
use temporalio_sdk_core::ephemeral_server::{EphemeralExe, EphemeralServer, TestServerConfig};
use tonic::IntoRequest;

/// Temporal's time-skipping server, a client and a worker, for all cases of a
/// part, as starting them takes longer than a case. The SDK's `testing` module
/// only starts the dev server. So this does what the Python SDK's
/// `start_time_skipping` does: time skips while a test sleeps or waits for a
/// result.
struct Environment {
    tokio: tokio::runtime::Runtime,
    client: Client,
    activities: Activities,
    _server: EphemeralServer,
}

const QUEUE: &str = "orders";

impl Environment {
    fn start() -> Self {
        let tokio = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let exe = EphemeralExe::ExistingPath(env::var("TEMPORAL_TEST_SERVER").expect("TEMPORAL_TEST_SERVER names the server"));
        let activities = Activities::default();
        let (server, client, mut worker) = tokio.block_on(async {
            let server = TestServerConfig::builder().exe(exe).build().start_server().await.unwrap();
            let url = Url::parse(&format!("http://{}", server.target)).unwrap();
            let connection = Connection::connect(ConnectionOptions::new(url).build()).await.unwrap();
            let client = Client::new(connection, ClientOptions::new("default").build()).unwrap();
            let runtime = Runtime::from_current_tokio(Default::default()).unwrap();
            let options = WorkerOptions::new(QUEUE).register_activities(activities.clone()).register_workflow::<FulfillOrder>().unwrap().build();
            let worker = Worker::new(&runtime, client.clone(), options).unwrap();
            (server, client, worker)
        });
        let handle = tokio.handle().clone();
        thread::spawn(move || handle.block_on(async { worker.run().await }));
        Self { tokio, client, activities, _server: server }
    }

    async fn sleep(&self, time: Duration) {
        let request = SleepRequest { duration: Some(time.try_into().unwrap()) };
        self.client.connection().test_service().unlock_time_skipping_with_sleep(request.into_request()).await.unwrap();
    }

    /// Runs the workflow to its end.
    async fn fulfill(&self, order: Order, canceled_after: Option<u64>) -> String {
        // Without a timeout, the server's clock goes on by ten years with each
        // case that is canceled.
        let options = WorkflowStartOptions::new(QUEUE, order.id.clone()).execution_timeout(Duration::from_secs(24 * 60 * 60)).build();
        let handle = self.client.start_workflow(FulfillOrder::run, order, options).await.unwrap();
        if let Some(minutes) = canceled_after {
            self.sleep(Duration::from_secs(60 * minutes - 30)).await;
            let _ = handle.cancel(WorkflowCancelOptions::default()).await; // it may be over
        }
        let mut time = self.client.connection().test_service();
        time.unlock_time_skipping(UnlockTimeSkippingRequest {}.into_request()).await.unwrap();
        let end = handle.get_result(WorkflowGetResultOptions::default()).await;
        time.lock_time_skipping(LockTimeSkippingRequest {}.into_request()).await.unwrap();
        end.unwrap()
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

/// proptest runs one case after another, and the server has one clock for all.
/// So the parts run side by side, each with a server of its own.
#[test]
fn an_order_is_never_left_half_done() {
    let number = |name: &str, or: u32| env::var(name).map_or(or, |n| n.parse().unwrap());
    let (cases, parts) = (number("CASES", 100), number("PARTS", 1));
    thread::scope(|scope| {
        for _ in 0..parts {
            scope.spawn(|| never_half_done(cases / parts));
        }
    });
}

fn never_half_done(cases: u32) {
    let env = Environment::start();
    let mut runner = TestRunner::new(Config { cases, failure_persistence: None, ..Config::default() });
    // Canceled half a minute before this minute. All else happens at whole
    // minutes, and the server can stand still if both come at once.
    let canceled_after = prop_oneof![Just(None), (1..=120u64).prop_map(Some)];
    let result = runner.run(&(prop::collection::vec(line(), 1..=20), troubles(), canceled_after), |(lines, troubles, canceled_after)| {
        let order = Order { id: uuid::Uuid::new_v4().to_string(), lines };
        env.activities.shops.lock().unwrap().insert(order.id.clone(), Shop::new(troubles));
        let end = env.tokio.block_on(env.fulfill(order.clone(), canceled_after));
        let shop = env.activities.shops.lock().unwrap().remove(&order.id).unwrap();
        counted(check(&order, &shop, &end))
    });
    match result {
        Ok(()) => {}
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

/// Counts the cases that ran: adds a dot to the file TALLY for each that passed,
/// and an F for each that failed.
fn counted(result: Result<(), TestCaseError>) -> Result<(), TestCaseError> {
    if let Ok(path) = env::var("TALLY") {
        let mut tally = File::options().append(true).create(true).open(path).unwrap();
        tally.write_all(if result.is_ok() { b"." } else { b"F" }).unwrap();
    }
    result
}
