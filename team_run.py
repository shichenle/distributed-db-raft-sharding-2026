"""Independent Raft, query, checker and combined demonstration entry points."""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
from pathlib import Path
import platform
import sys
import subprocess

from contextlib import ExitStack


def check_history(records):
    from course_sources.jepsen import check_register_linearizable
    groups = defaultdict(list)
    seen = set()
    for event in records:
        identity=(event.get("shard"),event["id"])
        if identity in seen or event["end"] < event["start"]:
            raise ValueError("重复操作编号或无效时间区间")
        seen.add(identity)
        if not event["ok"]:
            return {"status":"UNKNOWN","reason":"包含提交结果不确定的操作"}
        action = event["action"]
        if action not in ("get","put","delete"):
            raise ValueError(action)
        operation = ["r"] if action == "get" else ["w",event["value"] if action == "put" else None]
        groups[event["key"]].append(dict(f=operation,t0=event["start"],t1=event["end"],result=event["result"]))
    if not groups:
        raise ValueError("历史为空")
    checks = {k:check_register_linearizable(v) for k,v in groups.items()}
    return dict(status="PASS" if all(checks.values()) else "FAIL", keys=checks,
                offending_key_history_ids=[e["id"] for e in records if not checks[e["key"]]])


def checker_demo(folder):
    from course_sources.lab4_verification import checker_regression,run_verification
    checker_regression()
    initial = dict(id=1,key="k",action="put",value=1,start=1,end=2,ok=True,result=True)
    read = dict(id=2,key="k",action="get",value=None,start=3,end=4,ok=True,result=1)
    yes = check_history([initial,read])
    no = check_history([initial,dict(read,result=None)])
    if (yes["status"],no["status"]) != ("PASS","FAIL"):
        raise AssertionError("检查器正反例异常")
    trials=[run_verification("strong",[],folder),run_verification("weak",["route","lag"],folder)]
    if [trial["linear"]["status"] for trial in trials] != ["PASS","FAIL"]:
        raise AssertionError("强弱寄存器对照不符合预期")
    return dict(valid=yes,stale=no,concurrent=trials)


def combined(folder, resources):
    from fixtures import CUSTOMERS, ORDERS
    from query_project import compare, execute, load_tables
    from raft_backend import DurableGroup
    from sqlite_reference import query_reference
    tables = load_tables(CUSTOMERS,ORDERS,3,"hash")
    clusters = []
    for sid in range(3):
        cluster = DurableGroup(folder/f"shard-{sid}")
        resources.callback(cluster.close)
        clusters.append(cluster)
    for table in tables:
        for sid, rows in table.shards.items():
            for row in rows:
                key = f"{table.name}/{row[table.shard_key]}"
                clusters[sid].request("put",key,row)
    expected = query_reference(CUSTOMERS,ORDERS,0)
    checks = []
    failed_sid = next(sid for sid,rows in tables[1].shards.items() if rows)
    for phase in ("before","after"):
        if phase == "after":
            cluster = clusters[failed_sid]
            # Each client records its own call interval, including time waiting for the shard.
            with ThreadPoolExecutor(max_workers=3) as pool:
                futures = [pool.submit(cluster.request,"put","probe/thread",i) for i in range(3)]
                cluster.failover()
                for future in futures:
                    future.result()
            cluster.request("get","probe/thread")
        for table in tables:
            for sid, cluster in enumerate(clusters):
                table.shards[sid] = cluster.scan(table.name + "/")
                for row in table.shards[sid]:
                    key = f"{table.name}/{row[table.shard_key]}"
                    if cluster.request("get",key) != row:
                        raise AssertionError("点查与扫描不符")
        for strategy in ("broadcast","repartition"):
            result = execute(tables,0,strategy)
            compare(result,expected)
            checks.append(dict(phase=phase,**result))
    history = [dict(event,id=f"{sid}/{event['id']}",shard=sid)
               for sid,group in enumerate(clusters) for event in group.history]
    return dict(failed_shard=failed_sid,queries=checks,history=history,check=check_history(history))


EXP_TO_MODE = {
    "A1": "raft",
    "A2": "raft",
    "B1": "experiments",
    "B2": "experiments",
    "B3": "experiments",
    "C1": "verify",
    "I1": "integrated",
}


def main():
    parser=argparse.ArgumentParser(description="分布式数据库联合工程模块与实验复现入口")
    parser.add_argument("mode", nargs="?", choices=["raft","verify","integrated","experiments"],
                        help="按模块运行：raft / verify / integrated / experiments")
    parser.add_argument("--exp", choices=sorted(EXP_TO_MODE),
                        help="按报告实验编号直跑：A1/A2/B1/B2/B3/C1/I1")
    parser.add_argument("--history",type=Path)
    args=parser.parse_args()
    if args.exp:
        mapped = EXP_TO_MODE[args.exp]
        if args.mode and args.mode != mapped:
            parser.error(f"实验编号 {args.exp} 对应模块 {mapped}，与参数 {args.mode} 冲突")
        args.mode = mapped
    if not args.mode:
        parser.error("请指定运行模块（raft/verify/integrated/experiments）或使用 --exp <实验编号>")
    stamp=datetime.now().astimezone().strftime("%Y%m%dT%H%M%S.%f%z")
    folder=Path(__file__).resolve().parent/"evidence"/f"{args.mode}-{stamp}"
    folder.mkdir(parents=True)
    (folder/"command.txt").write_text(subprocess.list2cmdline(sys.orig_argv),encoding="utf-8")
    exp_line = f"requested_exp={args.exp}\n" if args.exp else ""
    (folder/"meta.txt").write_text(f"{stamp}\n{platform.platform()}\nPython {platform.python_version()}\nseed=20261026 (query fixtures)\n{exp_line}",encoding="utf-8")
    if args.mode=="experiments":
        from query_experiments import run
        result=run(folder)
    elif args.mode=="integrated":
        with ExitStack() as resources:
            result=combined(folder,resources)
    elif args.mode=="raft":
        from raft_experiments import run as raft_experiment
        result=raft_experiment(folder)
        result["check"]=check_history(result["history"])
    elif args.history:
        data=json.loads(args.history.read_text(encoding="utf-8"))
        result=check_history(data["history"] if isinstance(data,dict) else data)
    else:
        result=checker_demo(folder)
    (folder/"output.log").write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding="utf-8")
    verdict=result.get("check",result).get("status","PASS")
    print(args.mode,verdict,folder)
    if verdict!="PASS":
        raise SystemExit(1)


if __name__=="__main__":
    main()
