"""A small fixture with cross-shard matches and unmatched rows."""

from typing import TypeAlias

CustomerRow: TypeAlias = tuple[int, str]
OrderRow: TypeAlias = tuple[int, int, int]

CUSTOMERS: tuple[CustomerRow, ...] = (
    (1, "客户 1"),
    (2, "客户 2"),
    (3, "客户 3"),
)

ORDERS: tuple[OrderRow, ...] = (
    (10, 1, 30),
    (11, 1, 70),
    (12, 2, 100),
    (13, 4, 50),
)
