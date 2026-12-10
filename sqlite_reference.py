"""Run reference queries against the original, unsharded input."""

from collections.abc import Iterable
from contextlib import closing
import sqlite3

from fixtures import CustomerRow, OrderRow


def query_reference(
    customers: Iterable[CustomerRow],
    orders: Iterable[OrderRow],
    minimum_amount: int = 0,
) -> tuple[list[tuple[int, str, int, int]], list[tuple[int, int, int]]]:
    with closing(sqlite3.connect(":memory:")) as connection:
        connection.executescript(
            """
            CREATE TABLE customers (
                customer_id INTEGER PRIMARY KEY,
                name TEXT NOT NULL
            );
            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY,
                customer_id INTEGER NOT NULL,
                amount INTEGER NOT NULL
            );
            """
        )
        connection.executemany("INSERT INTO customers VALUES (?, ?)", customers)
        connection.executemany("INSERT INTO orders VALUES (?, ?, ?)", orders)

        joined = connection.execute(
            """
            SELECT c.customer_id, c.name, o.order_id, o.amount
            FROM customers AS c
            JOIN orders AS o ON c.customer_id = o.customer_id
            WHERE o.amount >= ?
            ORDER BY c.customer_id, o.order_id
            """,
            (minimum_amount,),
        ).fetchall()
        totals = connection.execute(
            """
            SELECT c.customer_id, SUM(o.amount), COUNT(*)
            FROM customers AS c
            JOIN orders AS o ON c.customer_id = o.customer_id
            WHERE o.amount >= ?
            GROUP BY c.customer_id
            ORDER BY c.customer_id
            """,
            (minimum_amount,),
        ).fetchall()

    return joined, totals
