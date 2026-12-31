//! An order that must never end half done, whatever happens on the way.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use temporalio_common::RetryPolicy;
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityExecutionError, ActivityOptions, ApplicationFailure, TimerResult, WorkflowCancellationToken, WorkflowContext, WorkflowResult,
    activities::{ActivityContext, ActivityError},
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Line {
    pub sku: usize,
    pub quantity: u64,
    pub cents: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Order {
    pub id: String,
    pub lines: Vec<Line>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Charge {
    pub order_id: String,
    pub cents: u64,
}

/// What goes wrong with an activity: its first `attempts` attempts fail, either
/// before they do anything or after their work, when only the reply is lost. If
/// it is `refused`, it fails for good, before it does anything.
#[derive(Clone, Copy, Debug, Default)]
pub struct Trouble {
    pub attempts: u32,
    pub after_work: bool,
    pub refused: bool,
}

/// The store, the payment provider and the carrier of one order. Every
/// operation can be repeated. One that is undone can't be done afterward.
pub struct Shop {
    pub trouble: HashMap<&'static str, Trouble>,
    pub stock: [u64; 20],
    pub reserved: Option<Vec<Line>>,
    pub charges: Vec<u64>,
    pub refunded: u64,
    pub shipments: u64,
    pub recalled: u64,
    pub emails: u64,
    pub closed: HashSet<&'static str>,
}

impl Shop {
    pub fn new(trouble: HashMap<&'static str, Trouble>) -> Self {
        Self { trouble, stock: [100; 20], reserved: None, charges: vec![], refunded: 0, shipments: 0, recalled: 0, emails: 0, closed: HashSet::new() }
    }

    fn reserve(&mut self, order: &Order) {
        if !self.closed.contains("reserve") && self.reserved.is_none() {
            for line in &order.lines {
                self.stock[line.sku] -= line.quantity;
            }
            self.reserved = Some(order.lines.clone());
        }
    }

    fn release(&mut self) {
        self.closed.insert("reserve");
        for line in self.reserved.take().unwrap_or_default() {
            self.stock[line.sku] += line.quantity;
        }
    }

    fn charge(&mut self, cents: u64) {
        if !self.closed.contains("charge") && self.charges.is_empty() {
            self.charges.push(cents);
        }
    }

    fn refund(&mut self) {
        self.closed.insert("charge");
        self.refunded = self.charges.iter().sum();
    }

    fn ship(&mut self) {
        if !self.closed.contains("ship") && self.shipments == 0 {
            self.shipments += 1;
        }
    }

    fn recall(&mut self) {
        self.closed.insert("ship");
        self.recalled = self.shipments;
    }
}

/// The activities of all orders. Each order has a shop of its own.
#[derive(Clone, Default)]
pub struct Activities {
    pub shops: Arc<Mutex<HashMap<String, Shop>>>,
}

impl Activities {
    fn meet(&self, ctx: &ActivityContext, name: &'static str, order_id: &str, work: impl FnOnce(&mut Shop)) -> Result<(), ActivityError> {
        let mut shops = self.shops.lock().unwrap();
        let shop = shops.get_mut(order_id).expect("no such order");
        let trouble = shop.trouble.get(name).copied().unwrap_or_default();
        if trouble.refused {
            return Err(ApplicationFailure::non_retryable(format!("{name} was refused")).into());
        }
        let fails = ctx.info().attempt <= trouble.attempts;
        if !fails || trouble.after_work {
            work(shop);
        }
        if fails { Err(ApplicationFailure::new(format!("{name} failed")).into()) } else { Ok(()) }
    }
}

#[activities]
impl Activities {
    #[activity]
    pub async fn reserve_stock(self: Arc<Self>, ctx: ActivityContext, order: Order) -> Result<(), ActivityError> {
        self.meet(&ctx, "reserve", &order.id, |shop| shop.reserve(&order))
    }

    #[activity]
    pub async fn release_stock(self: Arc<Self>, ctx: ActivityContext, order_id: String) -> Result<(), ActivityError> {
        self.meet(&ctx, "release", &order_id, Shop::release)
    }

    #[activity]
    pub async fn charge_card(self: Arc<Self>, ctx: ActivityContext, charge: Charge) -> Result<(), ActivityError> {
        self.meet(&ctx, "charge", &charge.order_id, |shop| shop.charge(charge.cents))
    }

    #[activity]
    pub async fn refund_card(self: Arc<Self>, ctx: ActivityContext, order_id: String) -> Result<(), ActivityError> {
        self.meet(&ctx, "refund", &order_id, Shop::refund)
    }

    #[activity]
    pub async fn ship_parcel(self: Arc<Self>, ctx: ActivityContext, order_id: String) -> Result<(), ActivityError> {
        self.meet(&ctx, "ship", &order_id, Shop::ship)
    }

    #[activity]
    pub async fn recall_parcel(self: Arc<Self>, ctx: ActivityContext, order_id: String) -> Result<(), ActivityError> {
        self.meet(&ctx, "recall", &order_id, Shop::recall)
    }

    #[activity]
    pub async fn send_email(self: Arc<Self>, ctx: ActivityContext, order_id: String) -> Result<(), ActivityError> {
        self.meet(&ctx, "email", &order_id, |shop| shop.emails += 1)
    }
}

/// A carrier or a payment provider that is down stays down for a while.
fn slowly() -> ActivityOptions {
    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
        .retry_policy(RetryPolicy::builder().initial_interval(Duration::from_secs(60)).build())
        .build()
}

/// The same for what a canceled workflow still has to do.
fn even_if_canceled() -> ActivityOptions {
    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
        .retry_policy(RetryPolicy::builder().initial_interval(Duration::from_secs(60)).build())
        .cancellation_token(WorkflowCancellationToken::new())
        .build()
}

enum Undo {
    Release,
    Refund,
    Recall,
}

enum Stopped {
    Failed,
    Canceled,
}

impl From<ActivityExecutionError> for Stopped {
    fn from(e: ActivityExecutionError) -> Self {
        if matches!(e, ActivityExecutionError::Cancelled(_)) { Stopped::Canceled } else { Stopped::Failed }
    }
}

/// Reserves, charges, waits an hour in which the customer can cancel, and
/// ships. If it fails or is canceled before it knows that the parcel is on its
/// way, it undoes each step that it has begun, the last one first.
#[workflow]
#[derive(Default)]
pub struct FulfillOrder;

#[workflow_methods]
impl FulfillOrder {
    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>, order: Order) -> WorkflowResult<String> {
        let mut undo = vec![];
        if let Err(stopped) = Self::steps(ctx, &order, &mut undo).await {
            for step in undo.iter().rev() {
                let id = order.id.clone();
                match step {
                    Undo::Release => ctx.execute_activity(Activities::release_stock, id, even_if_canceled()).await?,
                    Undo::Refund => ctx.execute_activity(Activities::refund_card, id, even_if_canceled()).await?,
                    Undo::Recall => ctx.execute_activity(Activities::recall_parcel, id, even_if_canceled()).await?,
                }
            }
            return Ok(match stopped { Stopped::Failed => "failed", Stopped::Canceled => "canceled" }.to_owned());
        }
        let _ = ctx.execute_activity(Activities::send_email, order.id, slowly()).await;
        Ok("shipped".to_owned())
    }

    async fn steps(ctx: &mut WorkflowContext<Self>, order: &Order, undo: &mut Vec<Undo>) -> Result<(), Stopped> {
        undo.push(Undo::Release);
        ctx.execute_activity(Activities::reserve_stock, order.clone(), slowly()).await?;
        undo.push(Undo::Refund);
        let cents = order.lines.iter().map(|line| line.quantity * line.cents).sum();
        ctx.execute_activity(Activities::charge_card, Charge { order_id: order.id.clone(), cents }, slowly()).await?;
        if ctx.timer(Duration::from_secs(60 * 60)).await == TimerResult::Cancelled {
            return Err(Stopped::Canceled);
        }
        undo.push(Undo::Recall);
        ctx.execute_activity(Activities::ship_parcel, order.id.clone(), slowly()).await?;
        Ok(())
    }
}
