"""Loopback RPC and restartable node files for the archived synchronous Raft core."""
import json
import os
from pathlib import Path
from threading import RLock, Thread
from xmlrpc.client import Error as XmlRpcError, ServerProxy
from xmlrpc.server import SimpleXMLRPCServer

from course_sources.lab2_raft import RaftNode


class DiskNode(RaftNode):
    def __init__(self, node_id, machine, directory):
        super().__init__(node_id, [], machine)
        self.path = Path(directory) / f"node-{node_id}.json"
        self.saved = None
        self._io_lock = RLock()
        if self.path.exists():
            data = json.loads(self.path.read_text(encoding="utf-8"))
            self.current_term, self.voted_for, log, self.commit_index = data
            self.log = [tuple(item) for item in log]
            self.apply_to_state_machine()
        self.persist()

    def persist(self):
        with self._io_lock:
            data = json.dumps([self.current_term, self.voted_for, self.log, self.commit_index],
                              ensure_ascii=False, separators=(",", ":"))
            if self.saved == data:
                return
            temp = self.path.with_suffix(".tmp")
            with temp.open("w", encoding="utf-8") as file:
                file.write(data)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temp, self.path)
            self.saved = data


class Endpoint:
    def __init__(self, node):
        self.node = node
        self.server = SimpleXMLRPCServer(("127.0.0.1", 0), logRequests=False, allow_none=True)
        self.server.register_function(self.vote, "vote")
        self.server.register_function(self.append, "append")
        self.thread = Thread(target=lambda: self.server.serve_forever(poll_interval=0.03), daemon=True)
        self.thread.start()

    def vote(self, *args):
        result = self.node.request_vote(*args)
        self.node.persist()
        return result

    def append(self, term, leader, index, prev_term, entries, committed):
        result = self.node.append_entries(term, leader, index, prev_term, [tuple(e) for e in entries], committed)
        self.node.persist()
        return result

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class Peer:
    def __init__(self, source, target, blocked):
        self.source, self.target, self.blocked = source, target, blocked
        self.node_id = target.node.node_id
        self.ack_term = None
        self.address = "http://127.0.0.1:" + str(target.server.server_address[1])

    @property
    def alive(self):
        return self.target.node.alive and (self.source.node_id, self.node_id) not in self.blocked

    def request_vote(self, *args):
        self.source.persist()
        if not self.alive:
            return False, 0
        try:
            with ServerProxy(self.address, allow_none=True) as remote:
                return remote.vote(*args)
        except (OSError, XmlRpcError):
            return False, 0

    def append_entries(self, *args):
        self.source.persist()
        if not self.alive:
            return False, 0
        try:
            with ServerProxy(self.address, allow_none=True) as remote:
                ok, term = remote.append(*args)
        except (OSError, XmlRpcError):
            return False, 0
        if ok:
            self.ack_term = term
        return ok, term
