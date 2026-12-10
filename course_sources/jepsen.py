# -*- coding: utf-8 -*-
"""
第八章课堂实践 · Mini-Jepsen 验证器（参考实现）
================================================
把讲义第八章「不要相信，要验证」落成可运行的验证流水线：

  1) History      —— 记录每个操作的调用/返回时刻与结果（Jepsen 的历史）
  2) TestableStore—— 强一致 / 弱一致两种模式的键值存储（被测系统）
  3) 线性化检查器  —— 回溯搜索是否存在合法的线性化顺序（讲义 8.4.5）
  4) 依赖图       —— wr / ww / rw 三种边 + 环检测（讲义 8.3，Elle 的核心）
  5) 不变式检查器  —— 银行转账：总额守恒、不许负余额（讲义 8.5.4）

对应讲义 8.1–8.5。

运行演示：  python demo_linear.py
          python demo_elle.py
学生自测：  python check.py --module jepsen_student
"""


class History:
    """Jepsen 风格的执行历史：每条记录含调用时刻 t0、返回时刻 t1 与返回值。"""

    def __init__(self):
        self.ops = []

    def add(self, proc, f, t0, t1, result):
        self.ops.append({"proc": proc, "f": f, "t0": t0, "t1": t1, "result": result})

    def __len__(self):
        return len(self.ops)


class TestableStore:
    """被测键值存储。

    mode="strong"：读写都经 Leader，写会同步更新副本 -> 线性一致
    mode="weak"  ：读可从 Follower 返回（副本可能滞后）-> 可能读到旧值
    """

    def __init__(self, mode="strong"):
        self.mode = mode
        self.leader = None
        self.follower = None
        self.history = History()
        self.clock = 0

    def _tick(self):
        t = self.clock
        self.clock += 1
        return t

    def write(self, proc, value, t0=None, t1=None):
        t0 = self._tick() if t0 is None else t0
        t1 = self._tick() if t1 is None else t1
        self.leader = value
        if self.mode == "strong":
            self.follower = value        # 强一致：副本立即同步
        self.history.add(proc, ("w", value), t0, t1, True)
        return True

    def read(self, proc, t0=None, t1=None):
        t0 = self._tick() if t0 is None else t0
        t1 = self._tick() if t1 is None else t1
        v = self.leader if self.mode == "strong" else self.follower
        self.history.add(proc, ("r",), t0, t1, v)
        return v

    def sync(self):
        """让 Follower 追上 Leader（模拟复制延迟结束）。"""
        self.follower = self.leader

    def linearizable(self):
        return check_register_linearizable(self.history.ops)


# ---------------------------------------------------------------------------
# 线性化检查器（单键寄存器，回溯搜索）
# ---------------------------------------------------------------------------
def check_register_linearizable(ops):
    """判断一串单键寄存器操作是否存在合法的线性化顺序。

    约束：① 尊重实时顺序（a.t1 < b.t0 则 a 必在 b 前）；
         ② 每个读返回的值必须等于当时寄存器的值。
    返回 True/False。
    """
    ops = list(ops)
    n = len(ops)

    def apply(op, reg):
        if op["f"][0] == "w":
            return True, op["f"][1]
        return (op["result"] == reg), reg      # 读：返回值必须匹配

    def rec(done, reg):
        if len(done) == n:
            return True
        remaining = [i for i in range(n) if i not in done]
        for i in remaining:
            # i 可以下一个线性化：没有“必须排在 i 前面”的剩余操作
            if all(not (ops[j]["t1"] < ops[i]["t0"]) for j in remaining if j != i):
                ok, nreg = apply(ops[i], reg)
                if ok:
                    done.add(i)
                    if rec(done, nreg):
                        return True
                    done.remove(i)
        return False

    return rec(set(), None)


# ---------------------------------------------------------------------------
# 依赖图（wr / ww / rw）与环检测
# ---------------------------------------------------------------------------
def graph_has_cycle(nodes, edges):
    """在有向图中检测环；存在环意味着该执行不可串行化。"""
    adj = {n: [] for n in nodes}
    for u, v in edges:
        adj.setdefault(u, []).append(v)
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {n: WHITE for n in adj}

    def dfs(u):
        color[u] = GRAY
        for v in adj.get(u, []):
            if color.get(v, WHITE) == GRAY:
                return True
            if color.get(v, WHITE) == WHITE and dfs(v):
                return True
        color[u] = BLACK
        return False

    for n in list(adj):
        if color[n] == WHITE and dfs(n):
            return True
    return False


def find_cycle(nodes, edges):
    """返回一个环（节点列表）；无环返回 None。"""
    adj = {n: [] for n in nodes}
    for u, v in edges:
        adj.setdefault(u, []).append(v)
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {n: WHITE for n in adj}
    stack = []

    def dfs(u):
        color[u] = GRAY
        stack.append(u)
        for v in adj.get(u, []):
            if color.get(v, WHITE) == GRAY:
                return stack[stack.index(v):] + [v]
            if color.get(v, WHITE) == WHITE:
                r = dfs(v)
                if r:
                    return r
        stack.pop()
        color[u] = BLACK
        return None

    for n in list(adj):
        if color[n] == WHITE:
            r = dfs(n)
            if r:
                return r
    return None


def lost_update_edges():
    """丢失更新：两个事务都读旧值再写回，形成 rw-rw 环。

    T1 读 x(旧) → T2 写 x  => 边 T1→T2
    T2 读 x(旧) → T1 写 x  => 边 T2→T1
    """
    return ["T1", "T2"], [("T1", "T2"), ("T2", "T1")]


def write_skew_edges():
    """写偏差：T1 读 B 写 A，T2 读 A 写 B，形成 rw 环（不同行，无写-写冲突）。"""
    return ["T1", "T2"], [("T1", "T2"), ("T2", "T1")]


def serial_edges():
    """一个可串行化的历史：只有单向依赖，无环。"""
    return ["T1", "T2", "T3"], [("T1", "T2"), ("T2", "T3")]


# ---------------------------------------------------------------------------
# 不变式检查器（银行）
# ---------------------------------------------------------------------------
class BankChecker:
    """银行转账不变式：总额守恒、任何时刻余额非负。"""

    def __init__(self, initial):
        self.initial = dict(initial)

    def replay(self, transfers):
        """按顺序应用转账，返回每一步之后的账户快照列表。"""
        accts = dict(self.initial)
        steps = [dict(accts)]
        for frm, to, amt in transfers:
            accts[frm] -= amt
            accts[to] += amt
            steps.append(dict(accts))
        return steps

    def check_conservation(self, transfers):
        """总额守恒：任一步的余额之和都等于初始总额。"""
        total0 = sum(self.initial.values())
        return all(sum(s.values()) == total0 for s in self.replay(transfers))

    def check_no_negative(self, transfers):
        """任何时刻都不允许出现负余额。"""
        return all(v >= 0 for s in self.replay(transfers) for v in s.values())


def conserved(initial, final):
    """独立的不变式检查：给定初始与最终账户，判断总额是否守恒。"""
    return sum(initial.values()) == sum(final.values())
