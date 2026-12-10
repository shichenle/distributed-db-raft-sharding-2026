# -*- coding: utf-8 -*-
"""
第六章课堂实践 · 分布式查询执行器（参考实现）
==============================================
把讲义第六章「移动计算而非移动数据」落成可运行、可比较的代码：

  1) Table / Coordinator —— 分片表 + 协调者
  2) 三种 JOIN 策略       —— 本地化 / 广播 / 重分区，并给出网络代价
  3) choose_join          —— 代价驱动的策略选择（讲义 6.2.4）
  4) aggregate            —— 部分聚合：先局部再全局（讲义 6.3.3）
  5) scan                 —— 谓词下推：在源头过滤（讲义 6.3.1）

对应讲义 6.1–6.4。

运行演示：  python demo_query.py
学生自测：  python check.py --module dquery_student
"""
import hashlib


def h(key):
    """跨进程稳定的哈希（不要用内置 hash()，它带随机盐）。"""
    return int(hashlib.md5(str(key).encode("utf-8")).hexdigest(), 16)


class Table:
    """按 shard_key 做哈希分片的表。"""

    def __init__(self, name, shard_key, n_shards=3):
        self.name = name
        self.shard_key = shard_key
        self.n = n_shards
        self.shards = {i: [] for i in range(n_shards)}

    def insert(self, row):
        sid = h(row[self.shard_key]) % self.n
        self.shards[sid].append(row)
        return sid

    def size(self):
        return sum(len(v) for v in self.shards.values())

    def rows(self):
        return [r for i in range(self.n) for r in self.shards[i]]


class Coordinator:
    """协调者：生成执行计划、分发子任务、汇总结果，并统计网络代价。"""

    def __init__(self):
        self.net_cost = 0          # 本次操作搬运的“行数”（作为网络代价的度量）
        self.transferred = 0

    # ---------------------------------------------------------------- 扫描
    def scan(self, table, predicate=None, pushdown=True):
        """谓词下推：pushdown=True 时在分片内先过滤，只把命中的行搬上来。"""
        if pushdown:
            rows = [r for sid in range(table.n) for r in table.shards[sid]
                    if predicate is None or predicate(r)]
            self.transferred = len(rows)
        else:
            allrows = table.rows()
            self.transferred = len(allrows)          # 全量上浮
            rows = [r for r in allrows if predicate is None or predicate(r)]
        self.net_cost = self.transferred
        return rows

    # ------------------------------------------------------------ 本地化 JOIN
    def local_join(self, A, B, ka, kb):
        """两表分片键相同：每个分片独立 JOIN，零跨节点传输。"""
        if A.shard_key != B.shard_key:
            raise ValueError("本地化 JOIN 要求两表分片键相同（%s vs %s）" % (A.shard_key, B.shard_key))
        res = []
        for sid in range(A.n):
            idx = {}
            for r in B.shards[sid]:
                idx.setdefault(r[kb], []).append(r)
            for r in A.shards[sid]:
                for r2 in idx.get(r[ka], []):
                    res.append(dict(r, **r2))
        self.net_cost = 0
        self.transferred = 0
        return res

    # -------------------------------------------------------------- 广播 JOIN
    def broadcast_join(self, big, small, kb_big, kb_small):
        """把小表广播到持有大表的每个分片，再在分片内做本地 JOIN。"""
        cost = small.size() * big.n
        self.net_cost = cost
        self.transferred = cost
        small_rows = small.rows()
        res = []
        for sid in range(big.n):
            idx = {}
            for r in small_rows:
                idx.setdefault(r[kb_small], []).append(r)
            for r in big.shards[sid]:
                for r2 in idx.get(r[kb_big], []):
                    res.append(dict(r, **r2))
        return res

    # ------------------------------------------------------------ 重分区 JOIN
    def repartition_join(self, A, B, ka, kb, n=None):
        """两表都按 JOIN 键重新分区，使匹配的行落到同一目标分区。"""
        n = n or max(A.n, B.n)
        cost = A.size() + B.size()
        self.net_cost = cost
        self.transferred = cost
        pa = {i: [] for i in range(n)}
        pb = {i: [] for i in range(n)}
        for r in A.rows():
            pa[h(r[ka]) % n].append(r)
        for r in B.rows():
            pb[h(r[kb]) % n].append(r)
        res = []
        for i in range(n):
            idx = {}
            for r in pb[i]:
                idx.setdefault(r[kb], []).append(r)
            for r in pa[i]:
                for r2 in idx.get(r[ka], []):
                    res.append(dict(r, **r2))
        return res

    # ---------------------------------------------------------- 代价驱动选择
    def choose_join(self, A, B, ka, kb):
        """返回 (策略名, 预估代价, 理由)。"""
        if A.shard_key == B.shard_key and A.shard_key in (ka, kb):
            return ("本地化 JOIN", 0, "两表分片键相同且 JOIN 键含分片键")
        small, big = (A, B) if A.size() <= B.size() else (B, A)
        cost_b = small.size() * big.n
        cost_r = A.size() + B.size()
        if cost_b < cost_r:
            return ("广播 JOIN", cost_b,
                    "小表 %s(%d 行) × %d 分片 = %d < 重分区 %d"
                    % (small.name, small.size(), big.n, cost_b, cost_r))
        return ("重分区 JOIN", cost_r, "两表都大且不对齐：%d + %d = %d" % (A.size(), B.size(), cost_r))

    # ---------------------------------------------------------- 部分聚合
    def aggregate(self, table, group_key, func, value_key=None):
        """先在每个分片做局部聚合，再全局汇总；只搬运“分组结果”而非全量行。"""
        merged = {}
        moved = 0
        for sid in range(table.n):
            part = {}
            for r in table.shards[sid]:
                g = r[group_key]
                v = r[value_key] if value_key else 1
                if func == "COUNT":
                    part[g] = part.get(g, 0) + 1
                elif func == "SUM":
                    part[g] = part.get(g, 0) + v
                elif func == "MIN":
                    part[g] = min(part[g], v) if g in part else v
                elif func == "MAX":
                    part[g] = max(part[g], v) if g in part else v
                elif func == "AVG":
                    s, c = part.get(g, (0, 0))
                    part[g] = (s + v, c + 1)
            moved += len(part)               # 每个分片只把分组结果搬上来
            for g, val in part.items():
                if func in ("COUNT", "SUM"):
                    merged[g] = merged.get(g, 0) + val
                elif func == "MIN":
                    merged[g] = min(merged[g], val) if g in merged else val
                elif func == "MAX":
                    merged[g] = max(merged[g], val) if g in merged else val
                elif func == "AVG":
                    s, c = merged.get(g, (0, 0))
                    ss, cc = val
                    merged[g] = (s + ss, c + cc)
        if func == "AVG":
            merged = {g: round(s / float(c), 6) for g, (s, c) in merged.items()}
        self.net_cost = moved
        self.transferred = moved
        return merged
