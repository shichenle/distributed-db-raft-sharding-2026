import argparse

from fixtures import CUSTOMERS, ORDERS
from sqlite_reference import query_reference


def run_demo(minimum_amount: int, shard_count: int = 3, routing: str = 'hash') -> None:
    from query_project import load_tables
    tables = load_tables(CUSTOMERS, ORDERS, shard_count, routing)
    print(f"内存分片数据  路由={routing}  分片数={shard_count}")
    for sid in range(shard_count):
        print(f"  分片 {sid}  customers={len(tables[0].shards[sid])}  orders={len(tables[1].shards[sid])}")

    joined, totals = query_reference(CUSTOMERS, ORDERS, minimum_amount)
    print(f"\nSQLite 基线，订单金额 >= {minimum_amount}")
    print("  JOIN 明细（客户编号, 客户名, 订单编号, 金额）")
    for row in joined:
        print(f"  {row}")
    print("  聚合结果（客户编号, 总额, 订单数）")
    for row in totals:
        print(f"  {row}")
    if not totals:
        print("  （空结果）")


def main() -> None:
    parser = argparse.ArgumentParser(description="分片查询课程项目")
    parser.add_argument("--demo", action="store_true", help="运行分片存储与 SQLite 基线")
    parser.add_argument(
        "--min-amount", type=int, default=0, help="SQLite 基线的订单金额下限"
    )
    parser.add_argument("--shards",type=int,default=3)
    parser.add_argument("--routing",choices=["hash","range"],default="hash")
    args = parser.parse_args()
    if not args.demo:
        parser.error("请使用 --demo 运行演示")
    if args.shards < 1:
        parser.error("分片数须为正")
    from query_project import demo
    run_demo(args.min_amount,args.shards,args.routing)
    demo(CUSTOMERS,ORDERS,args.min_amount,args.shards,args.routing)


if __name__ == "__main__":
    main()
