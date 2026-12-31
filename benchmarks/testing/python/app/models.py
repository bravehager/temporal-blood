"""What the workflows and activities exchange."""

from dataclasses import dataclass, field


@dataclass
class Address:
    street: str
    city: str
    postal_code: str
    country: str


@dataclass
class Customer:
    name: str
    email: str
    card: str
    address: Address


@dataclass
class Line:
    sku: str
    name: str
    quantity: int
    cents: int


@dataclass
class Order:
    id: str
    customer: Customer
    lines: list[Line]
    notes: str = ""


@dataclass
class Charge:
    id: str
    card: str
    cents: int


@dataclass
class Receipt:
    order_id: str
    cents: int
    tracking: str
    emailed: bool


@dataclass
class Subscription:
    id: str
    customer: Customer
    plan: str


@dataclass
class SubscriptionStatus:
    state: str
    plan: str
    charges: int


@dataclass
class Close:
    month: str
    regions: list[str]


@dataclass
class Region:
    month: str
    name: str


@dataclass
class Summary:
    cents: int
    failed: list[str]


@dataclass
class Row:
    account: str
    text: str
    cents: int


@dataclass
class Part:
    number: int
    rows: list[Row]


@dataclass
class Import:
    id: str
    parts: list[Part]


@dataclass
class PartResult:
    number: int
    rows: int
    cents: int


@dataclass
class ImportResult:
    parts: list[int]
    rows: int
    cents: int


@dataclass
class Item:
    text: str
    cents: int


@dataclass
class Expense:
    id: str
    employee: str
    items: list[Item]


@dataclass
class Rejection:
    by: str
    reason: str


@dataclass
class Decision:
    state: str
    by: str
    reminded: bool


@dataclass
class Record:
    subject: str
    text: str


@dataclass
class Email:
    to: str
    subject: str
    body: str = ""


@dataclass
class Merge:
    import_id: str
    parts: list[PartResult] = field(default_factory=list)
