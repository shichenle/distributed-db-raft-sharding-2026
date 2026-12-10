# 24030522
import json
import random
import time
from enum import Enum


class NodeState(Enum):
    FOLLOWER = 1
    CANDIDATE = 2
    LEADER = 3


class CounterStateMachine:
    def __init__(self):
        self.value, self.seen_ids = 0, set()

    def apply(self, command):
        if command == 'noop':
            return
        parts = command.split()
        if len(parts) != 3 or parts[0] != 'inc':
            return
        try:
            delta = int(parts[1])
        except ValueError:
            return
        if delta <= 0 or parts[2] in self.seen_ids:
            return
        self.value += delta
        self.seen_ids.add(parts[2])

    def get_state(self):
        return dict(value=self.value, processed=len(self.seen_ids))


class RaftNode:
    def __init__(self, node_id, peers, state_machine):
        self.node_id, self.peers = node_id, peers
        self.state_machine = state_machine
        self.current_term, self.voted_for = 0, None
        self.log, self.commit_index, self.last_applied = [], 0, 0
        self.state, self.alive = NodeState.FOLLOWER, True
        self.next_index, self.match_index = {}, {}
        self.rng = random.Random(node_id)
        self.last_heartbeat = time.monotonic()
        self.election_timeout = self.rng.uniform(1.5, 3.0)
        self.heartbeat_interval, self.last_sent = 0.5, 0

    def reset_timer(self):
        self.last_heartbeat = time.monotonic()
        self.election_timeout = self.rng.uniform(1.5, 3.0)

    def step_down(self, term):
        if term > self.current_term:
            self.current_term, self.voted_for = term, None
        self.state = NodeState.FOLLOWER

    def request_vote(self, term, candidate_id, last_index, last_term):
        if not self.alive or term < self.current_term:
            return False, self.current_term
        if term > self.current_term:
            self.step_down(term)
        local = (self.log[-1][0] if self.log else 0, len(self.log))
        fresh = (last_term, last_index) >= local
        allowed = self.voted_for in (None, candidate_id)
        if fresh and allowed:
            self.voted_for = candidate_id
            self.reset_timer()
            return True, self.current_term
        return False, self.current_term

    def start_election(self):
        if not self.alive:
            return
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for, votes = self.node_id, 1
        self.reset_timer()
        election_term = self.current_term
        for peer in self.peers:
            ok, term = peer.request_vote(
                election_term, self.node_id, len(self.log),
                self.log[-1][0] if self.log else 0)
            if term > self.current_term:
                self.step_down(term)
                return
            votes += int(ok)
        if votes > (len(self.peers) + 1) // 2:
            self.state = NodeState.LEADER
            self.next_index = {p.node_id: len(self.log) + 1
                               for p in self.peers}
            self.match_index = {p.node_id: 0 for p in self.peers}
            # A current-term entry allows older entries to commit safely.
            self.replicate_log('noop')

    def append_entries(self, term, leader_id, prev_index, prev_term,
                       entries, leader_commit):
        if not self.alive or term < self.current_term:
            return False, self.current_term
        self.step_down(term)
        self.reset_timer()
        if prev_index > len(self.log):
            return False, self.current_term
        if prev_index and self.log[prev_index - 1][0] != prev_term:
            return False, self.current_term
        for index, entry in enumerate(entries, prev_index):
            if index < len(self.log) and self.log[index] != entry:
                if index < self.commit_index:
                    raise AssertionError('attempt to overwrite committed log')
                self.log = self.log[:index]
            if index == len(self.log):
                self.log.append(entry)
        matched = prev_index + len(entries)
        self.commit_index = max(self.commit_index,
                                min(leader_commit, matched))
        self.apply_to_state_machine()
        return True, self.current_term

    def replicate_peer(self, peer):
        while peer.alive and self.state == NodeState.LEADER:
            nxt = self.next_index[peer.node_id]
            prev = nxt - 1
            prev_term = self.log[prev - 1][0] if prev else 0
            ok, term = peer.append_entries(
                self.current_term, self.node_id, prev, prev_term,
                self.log[prev:], self.commit_index)
            if term > self.current_term:
                self.step_down(term)
                return
            if ok:
                self.match_index[peer.node_id] = len(self.log)
                self.next_index[peer.node_id] = len(self.log) + 1
                return
            self.next_index[peer.node_id] = max(1, nxt - 1)

    def advance_commit(self):
        for index in range(len(self.log), self.commit_index, -1):
            copies = 1 + sum(v >= index
                             for v in self.match_index.values())
            if (copies > (len(self.peers) + 1) // 2
                    and self.log[index - 1][0] == self.current_term):
                self.commit_index = index
                self.apply_to_state_machine()
                break

    def replicate_log(self, command):
        if not self.alive or self.state != NodeState.LEADER:
            return False
        self.log.append((self.current_term, command))
        target = len(self.log)
        self.send_heartbeat()
        return self.state == NodeState.LEADER and self.commit_index >= target

    def send_heartbeat(self):
        if not self.alive or self.state != NodeState.LEADER:
            return
        for peer in self.peers:
            self.replicate_peer(peer)
        if self.state != NodeState.LEADER:
            return
        self.advance_commit()
        # Propagate the new commit index, even without another client command.
        for peer in self.peers:
            self.replicate_peer(peer)
        self.last_sent = time.monotonic()

    def apply_to_state_machine(self):
        while self.last_applied < self.commit_index:
            self.state_machine.apply(self.log[self.last_applied][1])
            self.last_applied += 1

    def check_election_timeout(self):
        if not self.alive:
            return
        now = time.monotonic()
        if self.state == NodeState.LEADER:
            if now - self.last_sent >= self.heartbeat_interval:
                self.send_heartbeat()
        elif now - self.last_heartbeat > self.election_timeout:
            self.start_election()

    def crash(self):
        self.alive = False

    def recover(self):
        self.alive, self.state = True, NodeState.FOLLOWER
        self.reset_timer()


def run():
    nodes = [RaftNode('Node' + str(i), [], CounterStateMachine())
             for i in range(1, 4)]
    for n in nodes:
        n.peers = [p for p in nodes if p is not n]
    records = []

    def snap(stage):
        records.append(dict(stage=stage, nodes=[dict(
            id=n.node_id, alive=n.alive, role=n.state.name,
            term=n.current_term, log=len(n.log),
            commit=n.commit_index, applied=n.last_applied,
            **n.state_machine.get_state()) for n in nodes]))

    def elect(candidate):
        # Advance the simulated timeout; no wall-clock sleep is needed.
        candidate.last_heartbeat -= candidate.election_timeout + 1
        candidate.check_election_timeout()
        assert candidate.state == NodeState.LEADER

    elect(nodes[0])
    leader = nodes[0]
    snap('election')
    for command in ['inc 5 a', 'inc 3 b', 'inc 7 c']:
        assert leader.replicate_log(command)
    assert all(n.state_machine.value == 15 for n in nodes)
    snap('normal')
    leader.crash()
    elect(nodes[1])
    leader = nodes[1]
    assert leader.replicate_log('inc 10 d')
    snap('failover')
    nodes[0].recover()
    leader.send_heartbeat()
    assert all(n.state_machine.value == 25 for n in nodes)
    snap('recovery')
    assert leader.replicate_log('inc 10 d')
    assert leader.replicate_log('inc invalid z')
    assert all(n.state_machine.value == 25 for n in nodes)
    snap('duplicate_and_invalid')
    nodes[0].crash()
    nodes[2].crash()
    assert not leader.replicate_log('inc 100 minority')
    assert leader.state_machine.value == 25
    snap('no_quorum')
    print(json.dumps(records, indent=2))
    return records


if __name__ == '__main__':
    run()
