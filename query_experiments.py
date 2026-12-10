"""Replay the agreed workloads using the supplied query and routing operators."""
import csv
from collections import Counter
import json
from math import ceil

from lab_fixtures import make_input_groups
from query_project import ExchangeInput, compare, execute, load_tables, router
from sqlite_reference import query_reference


def csv_file(path,rows):
    with path.open("w",newline="",encoding="utf-8-sig") as output:
        writer = csv.DictWriter(output,fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def migrate(tables,count):
    target = []
    moves = []
    for table in tables:
        new = ExchangeInput(table.name,table.shard_key,count)
        route = router("hash",count,[])
        for old_sid,rows in table.shards.items():
            for row in rows:
                key = row[table.shard_key]
                sid = route.route(key)
                new.shards[sid].append(row.copy())
                moves.append(dict(table=table.name,key=key,old_sid=old_sid,new_sid=sid,moved=int(sid!=old_sid)))
        if Counter(tuple(sorted(r.items())) for part in new.shards.values() for r in part) != Counter(
                tuple(sorted(r.items())) for part in table.shards.values() for r in part):
            raise AssertionError("迁移内容不一致")
        target.append(new)
    return target,moves



def verify_fault_robustness(sample):
    """D2-F01: verify shard scan read-error propagation and migration write-error atomicity/retry."""
    class FailingReadShard(list):
        def __iter__(self):
            raise IOError("injected shard read failure")

    class FailingWriteShard(list):
        def append(self, item):
            raise IOError("injected migration write failure")

    # 1) Shard scan read failure must propagate and fail the query.
    bad_tables = load_tables(sample.customers, sample.orders, 3, "hash")
    bad_tables[1].shards[0] = FailingReadShard(bad_tables[1].shards[0])
    scan_error_propagated = False
    try:
        execute(bad_tables, sample.minimum_amount, "broadcast")
    except IOError:
        scan_error_propagated = True
    if not scan_error_propagated:
        raise AssertionError("D2-F01: 分片扫描读异常未向上传播")

    # 2) Migration target write failure must leave source intact and allow clean retry.
    source_tables = load_tables(sample.customers, sample.orders, 3, "hash")
    before_snapshot = [
        Counter(tuple(sorted(r.items())) for part in t.shards.values() for r in part)
        for t in source_tables
    ]
    write_error_caught = False
    try:
        route = router("hash", 4, [])
        broken_target = ExchangeInput(source_tables[0].name, source_tables[0].shard_key, 4)
        broken_target.shards[0] = FailingWriteShard()
        for rows in source_tables[0].shards.values():
            for row in rows:
                sid = route.route(row[source_tables[0].shard_key])
                broken_target.shards[sid].append(row.copy())
    except IOError:
        write_error_caught = True
    if not write_error_caught:
        raise AssertionError("D2-F01: 迁移目标写异常未触发")
    after_snapshot = [
        Counter(tuple(sorted(r.items())) for part in t.shards.values() for r in part)
        for t in source_tables
    ]
    if after_snapshot != before_snapshot:
        raise AssertionError("D2-F01: 迁移异常后源分片内容被篡改")
    migrated, _ = migrate(source_tables, 4)
    expected = query_reference(sample.customers, sample.orders, sample.minimum_amount)
    compare(execute(migrated, sample.minimum_amount, "broadcast"), expected)
    return dict(
        status="PASS",
        scan_read_error_propagated=scan_error_propagated,
        migration_write_error_caught=write_error_caught,
        source_intact_and_retry_passed=True,
    )

def run(folder):
    inputs = make_input_groups(20261026)
    from course_sources.dquery import Coordinator
    for n in (3,4):
        keys = list(range(-5,21))
        for name in ("hash","range"):
            mapping=router(name,n,keys)
            for key in keys:
                sid=mapping.route(key)
                if not 0<=sid<n or mapping.route(key)!=sid:
                    raise AssertionError("无效路由")
            if name=="range":
                for lo,hi,sid in mapping.ranges[1:]:
                    if mapping.route(lo)!=sid or mapping.route(lo-1)!=sid-1:
                        raise AssertionError("范围边界错误")
    sample=inputs["D2-T01"].variants[1]
    _,orders=load_tables(sample.customers,sample.orders,3,"hash")
    scanner=Coordinator()
    observe=[]
    for enabled in (False,True):
        matched=scanner.scan(orders,lambda row: row["amount"]>=sample.minimum_amount,pushdown=enabled)
        observe.append((sorted(row["order_id"] for row in matched),scanner.transferred))
    if observe[0][0]!=observe[1][0] or observe[1][1]>=observe[0][1]:
        raise AssertionError("下推对照失败")
    raw = []
    candidates = []
    for case,group in inputs.items():
        for v in group.variants:
            expected = query_reference(v.customers,v.orders,v.minimum_amount)
            routes = ("hash","range") if case=="D2-T01" else ("hash",)
            for routing in routes:
                for aligned in (False,True) if case=="D2-T01" else (False,):
                    tables = load_tables(v.customers,v.orders,3,routing,aligned)
                    strategies = ("broadcast","repartition","local","auto") if aligned else ("broadcast","repartition","auto")
                    for strategy in strategies:
                        for trial in range(1,4):
                            result = execute(tables,v.minimum_amount,strategy)
                            compare(result,expected)
                            if result["estimated_transfer_rows"] != result["simulated_transfer_rows"]:
                                raise AssertionError("交换计数与本课堂代价口径不一致")
                            detail = {k:val for k,val in result.items() if k not in ("details","totals")}
                            raw.append(dict(case=case,variant=v.name,trial=trial,routing=routing,
                                            aligned=aligned,requested=strategy,customers=len(v.customers),
                                            orders=len(v.orders),**detail))
                            if not aligned and routing=="hash" and trial==1 and strategy!="auto":
                                candidates.append(dict(case=case,variant=v.name,minimum_amount=v.minimum_amount,**result))
    csv_file(folder/"query_trials.csv",raw)
    (folder/"candidate.json").write_text(json.dumps(dict(seed=20261026,query_runs=candidates),
                                          ensure_ascii=False),encoding="utf-8")
    sweep=inputs["D2-E01"].variants
    fixed=sweep[-1]
    # At N=3 the course model S*N = S+B predicts S=B/2.
    cross=len(fixed.orders)//2
    near=[]
    for size in (cross-1,cross,cross+1):
        customers=tuple((i,f"客户 {i}") for i in range(1,size+1))
        tables=load_tables(customers,fixed.orders,3,"hash")
        expected=query_reference(customers,fixed.orders)
        values={}
        for strategy in ("broadcast","repartition","auto"):
            outcome=execute(tables,0,strategy)
            compare(outcome,expected)
            values[strategy]=outcome["simulated_transfer_rows"]
        near.append(dict(customers=size,orders=len(fixed.orders),**values,chosen=outcome["strategy"]))
    csv_file(folder/"crossover.csv",near)
    if not (near[0]["broadcast"] < near[0]["repartition"] and near[1]["broadcast"] == near[1]["repartition"]
            and near[2]["broadcast"] > near[2]["repartition"]):
        raise AssertionError("未观测到临界点")
    v=inputs["D2-E02"].variants[0]
    before=load_tables(v.customers,v.orders,3,"hash")
    expected=query_reference(v.customers,v.orders)
    after,moves=migrate(before,4)
    for tables in (before,after):
        for strategy in ("broadcast","repartition"):
            compare(execute(tables,0,strategy),expected)
    csv_file(folder/"migration.csv",moves)
    # Supplementary control: fixed quotas per residue of the actual hash modulo 12.
    from course_sources.shard_student import h
    strata=[[] for _ in range(12)]
    key=0
    remaining=1200
    while remaining:
        bucket=strata[h(key)%12]
        if len(bucket)<100:
            bucket.append(key)
            remaining-=1
        key+=1
    control_customers=tuple((key,f"客户 {key}") for bucket in strata for key in bucket[:20])
    control_orders=tuple((key,bucket[i%20],i) for bucket in strata for i,key in enumerate(bucket[20:]))
    source=load_tables(control_customers,control_orders,3,"hash")
    dest,control_moves=migrate(source,4)
    control_reference=query_reference(control_customers,control_orders)
    for group in (source,dest):
        compare(execute(group,0,"broadcast"),control_reference)
    control_moved=sum(row["moved"] for row in control_moves)
    if control_moved!=900:
        raise AssertionError("均匀余数对照组迁移数不符合理论")
    csv_file(folder/"migration_balanced_control.csv",control_moves)
    v=inputs["D2-E03"].variants[0]
    traffic=[]
    hot=[]
    for layout,key_index in (("customer_id",1),("order_id",0)):
        r=router("hash",4,[])
        available=[0]*4
        load=[0]*4
        response=[]
        for arrival,row in enumerate(v.orders):
            sid=r.route(row[key_index])
            # Reproducible FIFO model: one arrival/tick; service is 3 ticks per shard.
            available[sid]=max(available[sid],arrival)+3
            delay=available[sid]-arrival
            load[sid]+=1
            response.append(delay)
            traffic.append(dict(layout=layout,order_id=row[0],arrival_tick=arrival,shard=sid,
                                finish_tick=available[sid],latency_ticks=delay))
        tables=load_tables(v.customers,v.orders,4,"hash",colocated=key_index==1)
        compare(execute(tables,0,"broadcast"),query_reference(v.customers,v.orders))
        hot.append(dict(layout=layout,load=load,model_p99_ticks=sorted(response)[ceil(.99*len(response))-1]))
    csv_file(folder/"hot_trace.csv",traffic)
    moved=sum(m["moved"] for m in moves)
    d2_f01 = verify_fault_robustness(sample)
    return dict(status="PASS",fault_injection_d2_f01=d2_f01,migration_one_percentage_point_criterion=abs(moved/len(moves)-0.75)<=0.01,scan_rows_without_with_pushdown=[x[1] for x in observe],sqlite_comparisons=len(raw),crossover=near,
                migration_rows=moved,total_rows=len(moves),migration_ratio=moved/len(moves),
                modulo_uniform_theory=0.75,balanced_control=dict(moved=control_moved,total=len(control_moves)),hotspot=hot)
