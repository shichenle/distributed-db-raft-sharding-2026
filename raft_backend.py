"""Single-process integration adapter around the archived Raft implementation."""
import json
from threading import RLock
from time import perf_counter_ns

from course_sources.lab2_raft import RaftNode, NodeState


class CommittedRows:
    def __init__(self):
        self.rows = {}

    def apply(self, command):
        if command == "noop":
            return
        action, key, value = json.loads(command)
        if action == "put":
            self.rows[key] = value
        elif action == "delete":
            self.rows.pop(key,None)
        else:
            raise ValueError(action)


class Group:
    def __init__(self, size=3):
        self.lock = RLock()
        self.nodes = [RaftNode(i,[],CommittedRows()) for i in range(size)]
        for node in self.nodes:
            node.peers = [other for other in self.nodes if other is not node]
        self.elect(0)
        self.history = []

    def elect(self, index):
        with self.lock:
            node = self.nodes[index]
            node.start_election()
            if node.state != NodeState.LEADER:
                raise RuntimeError("选举未获得多数票")
            self.leader = node

    def failover(self):
        with self.lock:
            old = self.leader
            old.crash()
            self.elect(next(i for i,node in enumerate(self.nodes) if node.alive))
            return old

    def request(self, action, key, value=None):
        if action not in ("put","delete","get"):
            raise ValueError(action)
        start = perf_counter_ns()
        with self.lock:
            command = "noop" if action == "get" else json.dumps([action,key,value],ensure_ascii=False)
            ok = self.leader.replicate_log(command)
            result = self.leader.state_machine.rows.get(key) if action == "get" and ok else ok
            self.history.append(dict(id=len(self.history),key=key,action=action,value=value,
                                     start=start,end=perf_counter_ns(),ok=ok,result=result))
            if not ok:
                raise RuntimeError("请求未获得提交确认")
            return result

    def scan(self, prefix):
        with self.lock:
            if not self.leader.replicate_log("noop"):
                raise RuntimeError("扫描未获得多数派确认")
            return [row.copy() for key,row in self.leader.state_machine.rows.items() if key.startswith(prefix)]

class DurableGroup(Group):
    """Raft membership with disk-backed nodes and one local RPC endpoint per node."""
    def __init__(self, directory, size=3):
        from pathlib import Path
        from node_io import DiskNode, Endpoint, Peer
        Path(directory).mkdir(parents=True,exist_ok=True)
        self.lock = RLock()
        self.blocked = set()
        self.nodes = [DiskNode(i,CommittedRows(),directory) for i in range(size)]
        self.endpoints = [Endpoint(node) for node in self.nodes]
        for node in self.nodes:
            node.peers = [Peer(node,endpoint,self.blocked) for endpoint in self.endpoints
                          if endpoint.node is not node]
        candidate = max(self.nodes,key=lambda node: (node.log[-1][0] if node.log else 0,len(node.log)))
        self.elect(candidate.node_id)
        self.history = []

    def elect(self,index):
        super().elect(index)
        self.nodes[index].persist()

    def wait_for_leader(self, members, timeout=10):
        import time
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for node in members:
                node.check_election_timeout()
                node.persist()
                if node.alive and node.state == NodeState.LEADER:
                    self.leader = node
                    return node
            time.sleep(0.01)
        raise TimeoutError("选举超时")

    def failover(self):
        with self.lock:
            old = self.leader
            old.crash()
            self.wait_for_leader([node for node in self.nodes if node.alive])
            return old

    def read_index(self):
        leader = self.leader
        index = leader.commit_index
        term = leader.current_term
        if not leader.alive or leader.state != NodeState.LEADER or not index or leader.log[index-1][0] != term:
            raise RuntimeError("当前任期尚未就绪")
        for peer in leader.peers:
            peer.ack_term = None
        leader.send_heartbeat()
        leader.persist()
        votes = 1 + sum(p.ack_term == term for p in leader.peers)
        if (leader.state != NodeState.LEADER or leader.current_term != term
                or votes <= len(self.nodes)//2 or leader.last_applied < index):
            raise RuntimeError("未确认读索引")
        return index

    def request(self,action,key,value=None):
        start = perf_counter_ns()
        with self.lock:
            if action == "get":
                self.read_index()
                result = self.leader.state_machine.rows.get(key)
                self.history.append(dict(id=len(self.history),key=key,action=action,value=None,
                                         start=start,end=perf_counter_ns(),ok=True,result=result))
                return result
            try:
                return super().request(action,key,value)
            finally:
                self.leader.persist()
                if self.history:
                    self.history[-1]["start"] = start

    def scan(self,prefix):
        with self.lock:
            self.read_index()
            return [row.copy() for key,row in self.leader.state_machine.rows.items() if key.startswith(prefix)]

    def close(self):
        for endpoint in self.endpoints:
            endpoint.close()
