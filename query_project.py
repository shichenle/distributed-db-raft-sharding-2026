"""Glue between the Chapter 4 routers, Chapter 6 operators and the SQLite oracle."""
from collections import Counter
from itertools import pairwise
from time import perf_counter_ns

from course_sources.dquery import Coordinator, Table, h
from course_sources.shard_student import ModRouter, RangeRouter
from sqlite_reference import query_reference


class ExchangeInput(Table):
    """Count each row consumed by the broadcast or shuffle exchange."""
    def __init__(self, name, key, n):
        super().__init__(name, key, n)
        self.exchange_rows = 0

    def rows(self):
        source = self
        class Stream:
            def __len__(self):
                return source.size()

            def __iter__(self):
                for partition in source.shards.values():
                    for row in partition:
                        source.exchange_rows += 1
                        yield row
        return Stream()


def router(strategy, count, keys):
    if count < 1:
        raise ValueError("分片数必须为正")
    if strategy == "hash":
        return ModRouter(count)
    if strategy != "range":
        raise ValueError("未知路由")
    keys = list(keys)
    low, high = (min(keys), max(keys)) if keys else (0, 0)
    step = max(1, (high - low + count) // count)
    bounds = [float("-inf"), *(low + step*i for i in range(1,count)), float("inf")]
    return RangeRouter([(lo, hi, sid) for sid, (lo, hi) in enumerate(pairwise(bounds))])


def load_tables(customers, orders, count, strategy, colocated=False):
    customer = ExchangeInput("customers", "customer_id", count)
    order = ExchangeInput("orders", "customer_id" if colocated else "order_id", count)
    cr = router(strategy,count,(row[0] for row in customers))
    rr = cr if colocated else router(strategy,count,(row[0] for row in orders))
    for cid, name in customers:
        customer.shards[cr.route(cid)].append(dict(customer_id=cid,name=name))
    for oid, cid, amount in orders:
        key = cid if colocated else oid
        order.shards[rr.route(key)].append(dict(order_id=oid,customer_id=cid,amount=amount))
    return customer, order


def execute(tables, threshold, strategy="auto"):
    customer, raw_orders = tables
    started = perf_counter_ns()
    op = Coordinator()
    orders = ExchangeInput("orders",raw_orders.shard_key,raw_orders.n)
    for sid, rows in raw_orders.shards.items():
        orders.shards[sid] = [row for row in rows if row["amount"] >= threshold]
    chosen, _, _ = op.choose_join(customer,orders,"customer_id","customer_id")
    predicted = {"广播 JOIN":"broadcast", "重分区 JOIN":"repartition", "本地化 JOIN":"local"}[chosen]
    strategy = predicted if strategy == "auto" else strategy
    big, small = (orders,customer) if orders.size() >= customer.size() else (customer,orders)
    estimates = {"broadcast":small.size()*big.n,"repartition":customer.size()+orders.size(),"local":0}
    customer.exchange_rows = 0
    if strategy == "broadcast":
        results = op.broadcast_join(big,small,"customer_id","customer_id")
        execution_shard = {row[big.shard_key]: sid for sid, part in big.shards.items() for row in part}
        def location(row):
            return execution_shard[row[big.shard_key]]
    elif strategy == "repartition":
        results = op.repartition_join(customer,orders,"customer_id","customer_id")
        def location(row):
            return h(row["customer_id"]) % orders.n
    elif strategy == "local" and customer.shard_key == orders.shard_key:
        results = op.local_join(customer,orders,"customer_id","customer_id")
        assigned = {row["customer_id"]:sid for sid,rows in customer.shards.items() for row in rows}
        def location(row):
            return assigned[row["customer_id"]]
    else:
        raise ValueError("本地化 JOIN 需要同键、同分片规则")
    joined = Table("joined","customer_id",orders.n)
    for row in results:
        joined.shards[location(row)].append(row)
    sums = op.aggregate(joined,"customer_id","SUM","amount")
    counts = op.aggregate(joined,"customer_id","COUNT")
    return {
        "strategy":strategy, "auto_choice":predicted, "estimated_transfer_rows":estimates[strategy],
        "simulated_transfer_rows":customer.exchange_rows + orders.exchange_rows,
        "elapsed_ms":(perf_counter_ns()-started)/1e6, "orders_before":raw_orders.size(),
        "orders_after":orders.size(), "partial_groups":op.transferred,
        "details":sorted((r["customer_id"],r["name"],r["order_id"],r["amount"]) for r in results),
        "totals":sorted((k,v,counts[k]) for k,v in sums.items())
    }


def compare(result, expected):
    if any(Counter(result[k]) != Counter(ref) for k,ref in zip(("details","totals"),expected)):
        raise AssertionError("SQLite 明细或聚合不一致")


def demo(customers,orders,threshold,count,route):
    expected = query_reference(customers,orders,threshold)
    tables = load_tables(customers,orders,count,route)
    for strategy in ("broadcast","repartition","auto"):
        result = execute(tables,threshold,strategy)
        compare(result,expected)
        print(strategy, result["strategy"], "传输行数",result["simulated_transfer_rows"],
              "SQLite 对拍通过", result["totals"])
