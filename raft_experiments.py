"""Exercise the supplied leader-loss and 3/2 partition scenarios on the adapter."""
import json
from pathlib import Path
import subprocess
import sys
from time import perf_counter_ns

from raft_backend import DurableGroup


def reopen(path):
    group=DurableGroup(path,5)
    try:
        return {key:group.request("get",key) for key in ("keep","drop","majority","minority")}
    finally:
        group.close()


def run(folder):
    path=folder/"nodes"
    group=DurableGroup(path,5)
    try:
        group.request("put","keep",42)
        group.request("put","drop",5)
        group.request("delete","drop")
        samples=[]
        for seq in range(40):
            tick=perf_counter_ns()
            group.request("put","bench",seq)
            samples.append((perf_counter_ns()-tick)/1e6)
        old=group.leader
        group.blocked.update((a,b) for a in range(5) for b in range(5) if (a<2)!=(b<2))
        old_index=old.commit_index
        rejected=not old.replicate_log(json.dumps(["put","minority",99]))
        old.persist()
        try:
            group.read_index()
        except RuntimeError:
            minority_read_blocked=True
        else:
            raise AssertionError("少数派读取未被拒绝")
        if not rejected or old.commit_index!=old_index:
            raise AssertionError("少数派确认了写入")
        started=perf_counter_ns()
        group.wait_for_leader(group.nodes[2:])
        election_ms=(perf_counter_ns()-started)/1e6
        group.request("put","majority",7)
        if group.request("get","keep")!=42:
            raise AssertionError("多数派丢失原写入")
        group.blocked.clear()
        group.leader.send_heartbeat()
        if any(n.log!=group.leader.log or n.state_machine.rows!=group.leader.state_machine.rows for n in group.nodes):
            raise AssertionError("恢复网络后日志或状态不一致")
        started=perf_counter_ns()
        old=group.failover()
        failover_ms=(perf_counter_ns()-started)/1e6
        if group.request("get","majority")!=7:
            raise AssertionError("切主后已确认值不同")
        old.recover()
        group.leader.send_heartbeat()
        traces=group.history
    finally:
        group.close()
    # Re-open the saved node files in a fresh Python interpreter.
    cmd=[sys.executable,"-B","-X","utf8","-c",
         "import sys,json; from raft_experiments import reopen; print(json.dumps(reopen(sys.argv[1])))",str(path)]
    restart_start=perf_counter_ns()
    recovered=json.loads(subprocess.check_output(cmd,cwd=Path(__file__).resolve().parent,encoding="utf-8"))
    restart_ms=(perf_counter_ns()-restart_start)/1e6
    if recovered!={"keep":42,"drop":None,"majority":7,"minority":None}:
        raise AssertionError(recovered)
    return dict(partition="3-2",minority_unconfirmed=rejected,minority_read_blocked=minority_read_blocked,
                write_ms=samples,cold_restart_and_reads_ms=restart_ms,initial_commit_index=old_index,
                majority_election_ms=election_ms,triggered_failover_ms=failover_ms,
                recovered_in_fresh_process=recovered,history=traces)
