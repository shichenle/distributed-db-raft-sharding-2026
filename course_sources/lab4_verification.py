# 24030522
import json
import queue
import random
import threading
import time
from dataclasses import asdict, dataclass
from functools import lru_cache
from pathlib import Path


@dataclass
class Event:
    typ: str
    process: int
    t: int
    f: str
    value: object
    op_id: str


class History:
    def __init__(self, path=None):
        self.events, self.lock, self.path = [], threading.Lock(), path
        if path:
            Path(path).write_text('', encoding='utf-8')

    def append(self, ev):
        with self.lock:
            self.events.append(ev)
            if self.path:
                with open(self.path, 'a', encoding='utf-8') as out:
                    out.write(json.dumps(asdict(ev)) + '\n')

    def snapshot(self):
        with self.lock:
            return list(self.events)


class LinearizableRegister:
    def __init__(self):
        self.lock, self.value = threading.Lock(), (0, 0)

    def write(self, payload):
        with self.lock:
            self.value = (self.value[0] + 1, payload)
            return self.value

    def read(self):
        with self.lock:
            return self.value

    def stop(self):
        return


class AsyncReplicatedRegister:
    def __init__(self):
        self.lock = threading.Lock()
        self.leader = self.follower = (0, 0)
        self.route_reads_to_follower = False
        self.replication_lag_ms = (5, 25)
        self.partitioned = False
        self.q, self.stopped = queue.Queue(), threading.Event()
        self.worker = threading.Thread(target=self._replication_loop)
        self.worker.start()

    def _replication_loop(self):
        rnd = random.Random(24030522)
        while not self.stopped.is_set():
            try:
                item = self.q.get(timeout=.01)
            except queue.Empty:
                continue
            with self.lock:
                lag = self.replication_lag_ms
            if self.stopped.wait(rnd.uniform(*lag) / 1000):
                return
            while not self.stopped.is_set():
                with self.lock:
                    if not self.partitioned:
                        self.follower = item
                        break
                self.stopped.wait(.002)

    def write(self, payload):
        with self.lock:
            self.leader = (self.leader[0] + 1, payload)
            self.q.put(self.leader)
            return self.leader

    def read(self):
        with self.lock:
            return (self.follower if self.route_reads_to_follower
                    else self.leader)

    def stop(self):
        self.stopped.set()
        self.worker.join()


class Nemesis:
    def __init__(self, sut, modes, period=.02):
        self.sut, self.modes, self.period = sut, set(modes), period
        self.stopped, self.trace = threading.Event(), []
        self.worker = threading.Thread(target=self._loop)

    def configure(self, active):
        if not hasattr(self.sut, 'replication_lag_ms'):
            self.trace.append(dict(active=active, effect='single-copy control'))
            return
        with self.sut.lock:
            if 'route' in self.modes:
                self.sut.route_reads_to_follower = active
            if 'lag' in self.modes:
                self.sut.replication_lag_ms = (120, 160) if active else (5, 25)
                self.sut.route_reads_to_follower = True
            if 'partition' in self.modes:
                self.sut.partitioned = active
                self.sut.route_reads_to_follower = True
        self.trace.append(dict(t=time.perf_counter_ns(), active=active,
                               modes=sorted(self.modes)))

    def _loop(self):
        active = True
        while not self.stopped.wait(self.period):
            active = not active
            self.configure(active)

    def start(self):
        self.configure(True)
        self.worker.start()

    def stop(self):
        self.stopped.set()
        self.worker.join()
        self.configure(False)


def run_register_workload(client_id, hist, reg, gate, rounds=2):
    rnd = random.Random(client_id * 1337)
    gate.wait()
    for seq in range(rounds):
        for f in ['write', 'read']:
            op_id = f'{client_id}:{seq}:{f}'
            payload = client_id * 1000 + seq + 1 if f == 'write' else None
            hist.append(Event('invoke', client_id, time.perf_counter_ns(),
                              f, payload, op_id))
            try:
                result = reg.write(payload) if f == 'write' else reg.read()
                typ = 'ok'
            except Exception as exc:
                typ, result = 'fail', repr(exc)
            hist.append(Event(typ, client_id, time.perf_counter_ns(),
                              f, result, op_id))
            time.sleep(rnd.uniform(.001, .004))


def operations(history):
    pending, result = {}, []
    for ev in sorted(history, key=lambda e: e.t):
        if ev.typ == 'invoke':
            pending[ev.op_id] = ev
        elif ev.typ == 'ok':
            start = pending.pop(ev.op_id)
            result.append(dict(id=ev.op_id, process=ev.process,
                f=ev.f, arg=start.value, value=tuple(ev.value),
                start=start.t, end=ev.t))
        else:
            raise ValueError('failed operations need outcome modeling')
    if pending:
        raise ValueError('pending operations need completion modeling')
    return result


def checker_linearizability(history, budget=200000):
    ops = operations(history)
    n, visits = len(ops), 0
    predecessors = [sum(1 << j for j, other in enumerate(ops)
                        if other['end'] < op['start']) for op in ops]

    @lru_cache(None)
    def search(done, state):
        nonlocal visits
        visits += 1
        if visits > budget:
            raise TimeoutError('state search budget exceeded')
        if done == (1 << n) - 1:
            return ()
        for i, op in enumerate(ops):
            bit = 1 << i
            if done & bit or predecessors[i] & ~done:
                continue
            if op['f'] == 'read':
                if op['value'] != state:
                    continue
                next_state = state
            else:
                next_state = (state[0] + 1, op['arg'])
                if op['value'] != next_state:
                    continue
            suffix = search(done | bit, next_state)
            if suffix is not None:
                return (op['id'],) + suffix
        return None

    try:
        witness = search(0, (0, 0))
        return dict(status='PASS' if witness is not None else 'FAIL',
                    visited=visits, witness=witness)
    except TimeoutError as exc:
        return dict(status='UNKNOWN', visited=visits, reason=str(exc))


def checker_read_your_writes(history):
    sessions, violations = {}, []
    for op in sorted(operations(history), key=lambda x: x['start']):
        pid, version = op['process'], op['value'][0]
        if op['f'] == 'write':
            sessions[pid] = version
        elif version < sessions.get(pid, 0):
            violations.append(dict(op=op['id'], minimum=sessions[pid],
                                   observed=version))
    return dict(status='FAIL' if violations else 'PASS',
                violations=violations)


def checker_monotonic_reads(history):
    versions, violations = {}, []
    for op in sorted(operations(history), key=lambda x: x['start']):
        if op['f'] != 'read':
            continue
        pid, value = op['process'], op['value'][0]
        if value < versions.get(pid, 0):
            violations.append(op['id'])
        versions[pid] = max(value, versions.get(pid, 0))
    return dict(status='FAIL' if violations else 'PASS',
                violations=violations)


def run_verification(scenario, modes, folder, n_clients=8):
    reg = LinearizableRegister() if scenario == 'strong' else AsyncReplicatedRegister()
    tag = scenario + '-' + ('+'.join(modes) or 'none')
    hist = History(str(folder / (tag + '.jsonl')))
    nem = Nemesis(reg, modes)
    gate = threading.Barrier(n_clients + 1)
    threads = [threading.Thread(target=run_register_workload,
        args=(i, hist, reg, gate)) for i in range(n_clients)]
    nem.start()
    for thread in threads:
        thread.start()
    gate.wait()
    for thread in threads:
        thread.join()
    nem.stop()
    reg.stop()
    events = hist.snapshot()
    return dict(scenario=tag, events=len(events), operations=len(operations(events)),
                linear=checker_linearizability(events),
                ryw=checker_read_your_writes(events),
                monotonic=checker_monotonic_reads(events), nemesis=nem.trace)


def checker_regression():
    def history(rows):
        events = []
        for i, (f, start, end, arg, result) in enumerate(rows):
            events += [Event('invoke', i, start, f, arg, str(i)),
                       Event('ok', i, end, f, result, str(i))]
        return events
    # A read may see a concurrent write before that write returns.
    valid = history([('write', 1, 5, 9, (1, 9)),
                     ('read', 2, 4, None, (1, 9))])
    stale = history([('write', 1, 2, 9, (1, 9)),
                     ('read', 3, 4, None, (0, 0))])
    initial = history([('read', 1, 2, None, (0, 0))])
    assert checker_linearizability(valid)['status'] == 'PASS'
    assert checker_linearizability(stale)['status'] == 'FAIL'
    assert checker_linearizability(initial)['status'] == 'PASS'


def run(folder=Path('results/history')):
    folder.mkdir(parents=True, exist_ok=True)
    checker_regression()
    records = [run_verification(kind, modes, folder)
               for kind, modes in [
                   ('strong', []), ('strong', ['route', 'lag', 'partition']),
                   ('weak', []), ('weak', ['route']), ('weak', ['lag']),
                   ('weak', ['partition']),
                   ('weak', ['route', 'lag', 'partition'])]]
    for record in records:
        assert record['linear']['status'] == ('FAIL' if
            record['scenario'].startswith('weak-') and
            record['scenario'] != 'weak-none' else 'PASS'), record
    print(json.dumps(records, indent=2))
    return records


if __name__ == '__main__':
    run()
