"""Inputs of a few kilobytes of JSON, for the tests."""

from models import Address, Customer, Expense, Import, Item, Line, Order, Part, Row, Subscription


def customer(card: str = "4242") -> Customer:
    return Customer("Ann Lee", "ann@example.com", card, Address("12 Long Road", "Leeds", "LS1 4AP", "GB"))


def order(card: str = "4242") -> Order:
    lines = [Line(f"sku-{n:02}", f"Item {n} of the spring catalog, boxed", n % 3 + 1, n * 100) for n in range(1, 21)]
    return Order("order-1", customer(card), lines, "Please leave it with the neighbors at number 14. " * 10)


def subscription(card: str = "4242") -> Subscription:
    return Subscription("sub-1", customer(card), "basic")


def rows(parts: int) -> Import:
    return Import(
        "import-1",
        [
            Part(n, [Row(f"account-{n}-{i}", f"Transfer {i} of part {n}", n * 10 + i) for i in range(1, 9)])
            for n in range(1, parts + 1)
        ],
    )


def expense(items: int = 20) -> Expense:
    return Expense("expense-1", "Ann", [Item(f"Train ticket {n}, second class, with a seat", 1000 + n) for n in range(1, items + 1)])
