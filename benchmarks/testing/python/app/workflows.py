"""The app's workflows."""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, ChildWorkflowError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from activities import Activities
    from models import (
        Charge, Close, Decision, Email, Expense, Import, ImportResult, Merge, Order, Receipt,
        Record, Region, Rejection, Subscription, SubscriptionStatus, Summary,
    )

PRICES = {"basic": 900, "pro": 2900, "team": 4900}


@workflow.defn
class PlaceOrder:
    """Reserves, charges, waits an hour in which the customer can cancel, and
    ships. If it fails or is canceled before it has shipped, it undoes what it
    did, the last step first."""

    @workflow.run
    async def run(self, order: Order) -> Receipt:
        if not order.lines:
            raise ApplicationError("the order is empty", type="InvalidOrder", non_retryable=True)
        cents = sum(line.quantity * line.cents for line in order.lines)
        undo = []
        try:
            await workflow.execute_activity_method(
                Activities.reserve_stock, order, start_to_close_timeout=timedelta(seconds=10)
            )
            undo.append((Activities.release_stock, order.id))
            await workflow.execute_activity_method(
                Activities.charge_card,
                Charge(order.id, order.customer.card, cents),
                start_to_close_timeout=timedelta(seconds=10),
            )
            undo.append((Activities.refund_card, order.id))
            await asyncio.sleep(60 * 60)
            tracking = await workflow.execute_activity_method(
                Activities.create_shipment,
                order,
                start_to_close_timeout=timedelta(seconds=10),
                schedule_to_close_timeout=timedelta(minutes=10),
            )
        except (ActivityError, asyncio.CancelledError):
            for step, order_id in reversed(undo):
                await workflow.execute_activity_method(step, order_id, start_to_close_timeout=timedelta(seconds=10))
            raise
        emailed = True
        try:
            await workflow.execute_activity_method(
                Activities.send_email,
                Email(order.customer.email, f"Your order {order.id}", f"{tracking}: {cents} cents"),
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(maximum_attempts=3),
            )
        except ActivityError as e:
            if is_cancelled_exception(e):
                raise
            emailed = False
        return Receipt(order.id, cents, tracking, emailed)


@workflow.defn
class Subscribe:
    """Two weeks of trial, then twelve payments, one for each month."""

    def __init__(self) -> None:
        self.status = SubscriptionStatus("trial", "", 0)
        self.canceled = False

    @workflow.run
    async def run(self, subscription: Subscription) -> SubscriptionStatus:
        self.status.plan = self.status.plan or subscription.plan
        if await self.canceled_within(timedelta(days=14)):
            return self.ended("canceled")
        self.status.state = "active"
        for month in range(1, 13):
            try:
                await workflow.execute_activity_method(
                    Activities.charge_card,
                    Charge(f"{subscription.id}-{month}", subscription.customer.card, PRICES[self.status.plan]),
                    start_to_close_timeout=timedelta(seconds=10),
                )
            except ActivityError as e:
                if is_cancelled_exception(e):
                    raise
                return self.ended("unpaid")
            self.status.charges += 1
            if await self.canceled_within(timedelta(days=30)):
                return self.ended("canceled")
        return self.ended("completed")

    async def canceled_within(self, time: timedelta) -> bool:
        try:
            await workflow.wait_condition(lambda: self.canceled, timeout=time)
            return True
        except asyncio.TimeoutError:
            return False

    def ended(self, state: str) -> SubscriptionStatus:
        self.status.state = state
        return self.status

    @workflow.signal
    def change_plan(self, plan: str) -> None:
        self.status.plan = plan

    @workflow.signal
    def cancel_subscription(self) -> None:
        self.canceled = True

    @workflow.query
    def current_status(self) -> SubscriptionStatus:
        return self.status


@workflow.defn
class CloseRegion:
    """Waits an hour for late sales, then reports what a region sold."""

    @workflow.run
    async def run(self, region: Region) -> int:
        try:
            await asyncio.sleep(60 * 60)
            return await workflow.execute_activity_method(
                Activities.build_report, region, start_to_close_timeout=timedelta(seconds=10)
            )
        except asyncio.CancelledError:
            await workflow.execute_activity_method(
                Activities.record_decision,
                Record(region.name, "canceled"),
                start_to_close_timeout=timedelta(seconds=10),
            )
            raise


@workflow.defn
class CloseMonth:
    """Closes every region at once, and mails a summary."""

    @workflow.run
    async def run(self, close: Close) -> Summary:
        results = await asyncio.gather(
            *(
                workflow.execute_child_workflow(
                    CloseRegion.run, Region(close.month, name), id=f"{workflow.info().workflow_id}-{name}"
                )
                for name in close.regions
            ),
            return_exceptions=True,
        )
        summary = Summary(0, [])
        for name, result in zip(close.regions, results):
            if isinstance(result, ChildWorkflowError) and not is_cancelled_exception(result):
                summary.failed.append(name)
            elif isinstance(result, BaseException):
                raise result
            else:
                summary.cents += result
        if close.regions and len(summary.failed) == len(close.regions):
            raise ApplicationError("no region could be closed", type="NothingClosed", non_retryable=True)
        await workflow.execute_activity_method(
            Activities.send_email,
            Email("books@example.com", f"{close.month} is closed", f"{summary.cents} cents"),
            start_to_close_timeout=timedelta(seconds=10),
        )
        return summary


@workflow.defn
class ImportRows:
    """Processes all parts at once, and merges them in their order."""

    @workflow.run
    async def run(self, job: Import) -> ImportResult:
        parts = await asyncio.gather(
            *(
                workflow.execute_activity_method(
                    Activities.process_part,
                    part,
                    start_to_close_timeout=timedelta(seconds=10),
                    schedule_to_close_timeout=timedelta(minutes=10),
                )
                for part in job.parts
            )
        )
        return await workflow.execute_activity_method(
            Activities.merge_parts, Merge(job.id, parts), start_to_close_timeout=timedelta(seconds=10)
        )


@workflow.defn
class ApproveExpense:
    """Asks for a decision, with a reminder after a day. After three days
    without one, the expense is rejected."""

    def __init__(self) -> None:
        self.approver: str | None = None
        self.decision: Decision | None = None

    @workflow.run
    async def run(self, expense: Expense) -> Decision:
        reminded = False
        if sum(item.cents for item in expense.items) < 5000:
            self.decision = Decision("approved", "policy", False)
        else:
            self.approver = await workflow.execute_activity_method(
                Activities.find_approver, expense.employee, start_to_close_timeout=timedelta(seconds=10)
            )
            if not await self.decided_within(timedelta(days=1)):
                reminded = True
                await workflow.execute_activity_method(
                    Activities.send_email,
                    Email(self.approver, f"Expense {expense.id} waits for you", "Please decide within two days"),
                    start_to_close_timeout=timedelta(seconds=10),
                )
                if not await self.decided_within(timedelta(days=2)):
                    self.decision = Decision("rejected", "nobody", True)
        assert self.decision
        self.decision.reminded = reminded
        await workflow.execute_activity_method(
            Activities.record_decision,
            Record(expense.id, f"{self.decision.state} by {self.decision.by}"),
            start_to_close_timeout=timedelta(seconds=10),
        )
        # Paid with the next batch.
        await asyncio.sleep(60 * 60)
        return self.decision

    async def decided_within(self, time: timedelta) -> bool:
        try:
            await workflow.wait_condition(lambda: self.decision is not None, timeout=time)
            return True
        except asyncio.TimeoutError:
            return False

    async def decide(self, state: str, by: str) -> None:
        await workflow.wait_condition(lambda: self.approver is not None)
        if by != self.approver:
            raise ApplicationError(f"{by} can't decide this", type="WrongPerson")
        self.decision = Decision(state, by, False)

    @workflow.update
    async def approve(self, by: str) -> None:
        await self.decide("approved", by)

    @workflow.update
    async def reject(self, rejection: Rejection) -> None:
        await self.decide("rejected", rejection.by)

    @approve.validator
    def check_approve(self, by: str) -> None:
        self.check_open()

    @reject.validator
    def check_reject(self, rejection: Rejection) -> None:
        self.check_open()

    def check_open(self) -> None:
        if self.decision:
            raise ApplicationError(f"already {self.decision.state}", type="AlreadyDecided")


ALL = [PlaceOrder, Subscribe, CloseRegion, CloseMonth, ImportRows, ApproveExpense]
