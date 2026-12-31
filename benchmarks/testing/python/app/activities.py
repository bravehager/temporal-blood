"""The activities. They work on a store, which stands for the database and the
other services of a real program."""

from temporalio import activity
from temporalio.exceptions import ApplicationError

from models import Charge, Email, ImportResult, Merge, Order, Part, PartResult, Record, Region


class Store:
    """A store in memory. `log` has everything that was done, in order."""

    def __init__(self) -> None:
        self.stock = {f"sku-{n:02}": 100 for n in range(1, 21)}
        self.reserved: dict[str, dict[str, int]] = {}
        self.charged: dict[str, int] = {}
        self.sales = {"north": 1100, "south": 2200, "east": 3300, "west": 4400, "online": 5500}
        self.approvers = {"Ann": "Bob"}
        self.log: list[str] = []


class Activities:
    def __init__(self, store: Store) -> None:
        self.store = store

    @activity.defn
    async def reserve_stock(self, order: Order) -> None:
        for line in order.lines:
            if self.store.stock.get(line.sku, 0) < line.quantity:
                raise ApplicationError(f"{line.sku} is out of stock", type="OutOfStock", non_retryable=True)
        for line in order.lines:
            self.store.stock[line.sku] -= line.quantity
        self.store.reserved[order.id] = {line.sku: line.quantity for line in order.lines}
        self.store.log.append(f"reserved {order.id}")

    @activity.defn
    async def release_stock(self, order_id: str) -> None:
        for sku, quantity in self.store.reserved.pop(order_id, {}).items():
            self.store.stock[sku] += quantity
        self.store.log.append(f"released {order_id}")

    @activity.defn
    async def charge_card(self, charge: Charge) -> None:
        if charge.card == "declined":
            raise ApplicationError("the card was declined", type="CardDeclined", non_retryable=True)
        if charge.id not in self.store.charged:
            self.store.charged[charge.id] = charge.cents
            self.store.log.append(f"charged {charge.id} {charge.cents}")

    @activity.defn
    async def refund_card(self, charge_id: str) -> None:
        cents = self.store.charged.pop(charge_id, 0)
        self.store.log.append(f"refunded {charge_id} {cents}")

    @activity.defn
    async def create_shipment(self, order: Order) -> str:
        self.store.log.append(f"shipped {order.id} to {order.customer.address.city}")
        return f"track-{order.id}"

    @activity.defn
    async def send_email(self, email: Email) -> None:
        self.store.log.append(f"emailed {email.to}: {email.subject}")

    @activity.defn
    async def build_report(self, region: Region) -> int:
        self.store.log.append(f"reported {region.name}")
        return self.store.sales[region.name]

    @activity.defn
    async def process_part(self, part: Part) -> PartResult:
        self.store.log.append(f"processed {part.number}")
        return PartResult(number=part.number, rows=len(part.rows), cents=sum(row.cents for row in part.rows))

    @activity.defn
    async def merge_parts(self, merge: Merge) -> ImportResult:
        self.store.log.append(f"merged {merge.import_id}")
        return ImportResult(
            parts=[part.number for part in merge.parts],
            rows=sum(part.rows for part in merge.parts),
            cents=sum(part.cents for part in merge.parts),
        )

    @activity.defn
    async def find_approver(self, employee: str) -> str:
        return self.store.approvers[employee]

    @activity.defn
    async def record_decision(self, record: Record) -> None:
        self.store.log.append(f"recorded {record.subject}: {record.text}")

    def all(self) -> list:
        return [
            self.reserve_stock, self.release_stock, self.charge_card, self.refund_card,
            self.create_shipment, self.send_email, self.build_report, self.process_part,
            self.merge_parts, self.find_approver, self.record_decision,
        ]
