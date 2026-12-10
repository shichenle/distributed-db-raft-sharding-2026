"""Deterministic inputs for the direction-two validation scaffold."""

from dataclasses import dataclass
from random import Random

from fixtures import CUSTOMERS, ORDERS, CustomerRow, OrderRow


@dataclass(frozen=True)
class QueryInput:
    name: str
    customers: tuple[CustomerRow, ...]
    orders: tuple[OrderRow, ...]
    minimum_amount: int = 0


@dataclass(frozen=True)
class InputGroup:
    title: str
    variants: tuple[QueryInput, ...]
    parameters: dict[str, object]


def _customer(customer_id: int) -> CustomerRow:
    return customer_id, f"客户 {customer_id}"


def make_input_groups(seed: int) -> dict[str, InputGroup]:
    duplicate_orders = ORDERS + ((14, 1, 30),)
    control = InputGroup(
        "SQLite 对拍输入",
        (
            QueryInput("duplicates", CUSTOMERS, duplicate_orders),
            QueryInput("predicate", CUSTOMERS, duplicate_orders, 60),
            QueryInput("empty", CUSTOMERS, duplicate_orders, 101),
        ),
        {"duplicate_projection": ["customer_id", "name", "amount"]},
    )

    rng = Random(f"{seed}:D2-E01")
    small_sizes = (64, 128, 256, 384, 512, 768)
    sweep_customers = tuple(map(_customer, range(1, max(small_sizes) + 1)))
    sweep_orders = tuple(
        (order_id, rng.randint(1, max(small_sizes)), rng.randint(1, 1000))
        for order_id in range(1, 1537)
    )
    flip = InputGroup(
        "小表规模变化输入",
        tuple(
            QueryInput(f"customers_{size}", sweep_customers[:size], sweep_orders)
            for size in small_sizes
        ),
        {
            "small_table_sizes": small_sizes,
            "fixed_orders": len(sweep_orders),
            "candidate_shard_count": 3,
        },
    )

    rng = Random(f"{seed}:D2-E02")
    customer_ids = sorted(rng.sample(range(12000), 240))
    order_ids = sorted(rng.sample(range(12000), 960))
    migration = InputGroup(
        "三至四分片迁移输入",
        (
            QueryInput(
                "stable_rows",
                tuple(map(_customer, customer_ids)),
                tuple(
                    (order_id, rng.choice(customer_ids), rng.randint(1, 1000))
                    for order_id in order_ids
                ),
            ),
        ),
        {
            "before_shards": 3,
            "after_shards": 4,
            "theoretical_note": (
                "若路由为整数键模 N，且键模 lcm(3,4)=12 等概率，"
                "0、1、2 的新旧分片编号相等，理论迁移比例为 9/12。"
                "本值对应明确的路由和键分布假设，正式实测需使用学生路由和实际迁移记录。"
            ),
        },
    )

    rng = Random(f"{seed}:D2-E03")
    hot_key = 1
    write_keys = [hot_key] * 384 + [rng.randint(2, 64) for _ in range(96)]
    rng.shuffle(write_keys)
    write_rows = tuple(
        (index, customer_id, rng.randint(1, 1000))
        for index, customer_id in enumerate(write_keys, start=1)
    )
    skew = InputGroup(
        "热点复测共用写入输入",
        (QueryInput("shared_trace", tuple(map(_customer, range(1, 65))), write_rows),),
        {
            "hot_customer_id": hot_key,
            "event_order": "按订单行出现的顺序提交；输入未附时间间隔",
            "hot_event_count": write_keys.count(hot_key),
            "total_events": len(write_keys),
        },
    )
    return {"D2-T01": control, "D2-E01": flip, "D2-E02": migration, "D2-E03": skew}
