# -*- coding: utf-8 -*-
"""
第四章课堂实践 · 学生骨架（填空版）
====================================
基础设施已经写好，你只需要补全 6 个 TODO。

完成后运行自测（每完成一两个 TODO 就跑一次）：

    python check.py --module shard_student

参考实现见 shard.py（请先自己想清楚“为什么”，再对照）。
"""
import bisect
import hashlib
from collections import Counter

RING_SIZE = 1 << 16


class TodoError(Exception):
    """未完成的 TODO 抛出这个异常，自测脚本会给出友好提示。"""


def _todo(name, hint):
    raise TodoError("【%s】未完成。提示：%s" % (name, hint))


def h(key):
    """稳定哈希：任意对象 -> [0, RING_SIZE)。已写好，请勿修改。"""
    return int(hashlib.md5(str(key).encode("utf-8")).hexdigest(), 16) % RING_SIZE


# ---------------------------------------------------------------------------
class RangeRouter:
    """Range 分片：把有序键空间按连续区间 [start, end) 切成若干分片。"""

    def __init__(self, ranges):
        self.ranges = sorted(ranges, key=lambda r: r[0])

    def route(self, key):
        # TODO-1：顺序扫描 self.ranges，返回满足 lo <= key < hi 的 shard_id；
        #         都不满足则返回 None。
        for lo, hi, sid in self.ranges:
            if lo <= key < hi:
                return sid
        return None

    def split(self, shard_id, split_key, new_shard_id):
        # TODO-2：把 shard_id 从 split_key 处一分为二。
        #   对每个 (lo, hi, sid)：若 sid == shard_id 且 lo < split_key < hi，
        #   产出 (lo, split_key, shard_id) 与 (split_key, hi, new_shard_id) 两条；
        #   否则原样保留。最后重新按左端点排序并写回 self.ranges。
        out = []
        found = False
        for lo, hi, sid in self.ranges:
            if sid == shard_id and lo < split_key < hi:
                out.extend(((lo, split_key, sid),
                            (split_key, hi, new_shard_id)))
                found = True
            else:
                out.append((lo, hi, sid))
        if not found:
            raise ValueError("split_key 必须严格落在分片 %r 的区间内部" % shard_id)
        self.ranges = sorted(out, key=lambda r: r[0])
        return self

    def shards(self):
        return [sid for _, _, sid in self.ranges]

    def distribution(self, keys):
        return dict(Counter(self.route(k) for k in keys))


# ---------------------------------------------------------------------------
class HashRouter:
    """一致性哈希：每个物理节点对应 vnodes 个虚拟节点，均匀撒在哈希环上。"""

    def __init__(self, nodes, vnodes=64):
        self.vnodes = vnodes
        self.ring = []
        self._positions = []
        self._build(nodes)

    def _build(self, nodes):
        # TODO-3：为每个节点生成 vnodes 个虚拟节点，位置为 h("%s-vnode-%d" % (node, i))。
        #   把 (位置, 节点) 全部放进 self.ring 并按位置升序排序；
        #   再把所有位置抽出来存进 self._positions（供 bisect 用）。
        self.ring = [
            (h("%s-vnode-%d" % (node, i)), node)
            for node in nodes for i in range(self.vnodes)
        ]
        self.ring.sort(key=lambda item: item[0])
        self._positions = [pos for pos, _ in self.ring]

    def route(self, key):
        # TODO-4：沿环顺时针找到第一个 pos >= h(key) 的虚拟节点，返回它的物理节点。
        #   用 bisect.bisect_left(self._positions, h(key))；若结果越界则回到下标 0（环绕）。
        idx = bisect.bisect_left(self._positions, h(key))
        if idx == len(self.ring):
            idx = 0
        return self.ring[idx][1]

    def add_node(self, node):
        # TODO-5：把 node 的 vnodes 个虚拟节点并入环并重新排序（别忘了更新 _positions）。
        self.ring.extend(
            (h("%s-vnode-%d" % (node, i)), node)
            for i in range(self.vnodes)
        )
        self.ring.sort(key=lambda item: item[0])
        self._positions = [pos for pos, _ in self.ring]

    def remove_node(self, node):
        self.ring = [(p, n) for p, n in self.ring if n != node]
        self._positions = [p for p, _ in self.ring]

    def nodes(self):
        return sorted({n for _, n in self.ring})

    def distribution(self, keys):
        return dict(Counter(self.route(k) for k in keys))


# ---------------------------------------------------------------------------
class ModRouter:
    """传统取模哈希（对比用）。"""

    def __init__(self, n):
        self.n = n

    def route(self, key):
        # TODO-6：返回 h(key) % self.n。
        return h(key) % self.n

    def nodes(self):
        return list(range(self.n))


def count_remapped(router_before, router_after, keys):
    return sum(1 for k in keys if router_before.route(k) != router_after.route(k))


def imbalance(distribution, nodes):
    vals = [distribution.get(n, 0) for n in nodes]
    total = sum(vals)
    if not total or not vals:
        return 0.0
    return (max(vals) - min(vals)) / (total / len(vals))
