# 基于 Raft 复制的分片存储与跨分片查询

本项目将既有课程实验与课堂参考实现接入同一联合工程。组长：石晨乐（24030522，方向二分片查询）；成员：马牧原（24030518，方向一 Raft 复制存储）；成员：万宸睿（24030525，历史验证与联合验收）。分工是模块与验收责任，来源见 course_sources/sources.json 和 AI_USAGE.md。

课程代码仓库为 [shichenle/distributed-db-raft-sharding-2026](https://github.com/shichenle/distributed-db-raft-sharding-2026)（公开）。报告放在 [报告](报告/) 目录（docx 与 pdf 同版），运行证据放在 [evidence](evidence/) 目录，证据清单见 [evidence/README.md](evidence/README.md)。

## 运行

使用 Python 3.10 或以上版本，在解压目录执行。运行代码仅依赖标准库。2026 年 12 月 7 日在 Windows 11、Python 3.13.7 全套复跑通过。Raft 的 XML-RPC 服务绑定 127.0.0.1 的动态端口，每次运行创建独立的证据及节点数据目录。

| 入口 | 命令 | 输出 |
| --- | --- | --- |
| 全部复跑 | `python -X utf8 -B one_click.py` | 三次五节点故障与恢复、默认及范围查询、正反例、联调、查询实验和独立对拍 |
| A 独立存储 | `python -X utf8 -B team_run.py raft` | 3–2 分区、少数派读写、多数派选主、宕机接管和新进程恢复 |
| B 独立查询 | `python -X utf8 -B run.py --demo --shards 4 --routing range --min-amount 60` | 分片分布、两种 JOIN、成本选择、SQLite 对照明细与聚合 |
| B 独立实验 | `python -X utf8 -B team_run.py experiments` | 三种 JOIN、下推、策略翻转、实际离线重分片、热点轨迹与 CSV |
| C 独立验证 | `python -X utf8 -B team_run.py verify` | 正确与违规样例、强弱寄存器并发工作负载及原始历史 |
| 联合演示 | `python -X utf8 -B team_run.py integrated` | 三个分片各含三个 Raft 节点，写入订单、切主、重查，并检查客户端历史 |
| 按编号单跑 | `python -X utf8 -B team_run.py --exp A1` | 支持按报告实验编号（`A1/A2/B1/B2/B3/C1/I1`）直接复现对应模块 |

C 可以执行 `python -X utf8 -B team_run.py verify --history 文件路径`，直接读取联调生成的 output.log。每次运行分别保存到 evidence/ 下的时间戳目录。suite 目录内的 index.json 将不同阶段关联在一起。

## 目录结构

```text
.
├─ README.md                  项目说明、复现入口与目录结构
├─ TEAM_README.md             小组分工包同版说明（内容与 README 基本一致）
├─ 分工与复现.md               三人分工、实验编号与复现命令
├─ EXPERIMENT_MATRIX.md       方向二验收矩阵（F1–F5、B1–B3、D2-F01）
├─ 验收结果.md                 小组验收观测记录与复跑说明
├─ AI_USAGE.md                AI 使用留痕，与报告附录 C 一致
├─ LAB_HANDOFF.md             实验准备、输入约定与交接说明
├─ REFERENCE_JOIN_FLOWS.md    三种 JOIN 的参考流程与失效边界
├─ course_sources/            课程既有参考源码，sources.json 记录 SHA-256
├─ evidence/                  运行证据，按 <阶段>-<时间戳> 归档（清单见其 README）
├─ 报告/                      最终提交版报告：docx 与 pdf
├─ one_click.py               一键复跑全部入口并生成套件索引
├─ team_run.py                按模块 / 编号运行 raft、experiments、verify、integrated
├─ run.py                     分片存储与 SQLite 基线演示
├─ lab_check.py               对 SQLite 基线逐用例对拍
└─ *.py                       复制存储、路由、查询、实验与对拍的实现模块
```

代码模块之间按文件名直接 import，因此 `.py` 文件统一放在仓库根目录，未再分层；文档、证据与报告各自成目录。

## 架构与统计口径

节点通过本机 XML-RPC 交换投票与日志。同一进程承载多个端点，宿主线程串行化同一分片的客户端请求。故障场景开关控制指定节点或节点间链路。节点逐个保存任期、投票、日志和提交索引，落盘使用临时文件、fsync 和替换。独立恢复测试从新 Python 解释器加载五个节点文件。读取先确认当前任期的多数派响应，再检查本地应用位置是否覆盖读索引。

查询按客户号或订单号定位数据，范围路由将边界键交给右侧区间，模哈希使用第四章已有的稳定哈希函数。广播按每个目标分片收到的每一行计数，重分区按每一条进入重新分发的记录计数，包含同址逻辑投递。局部聚合另外记录分组数。query_trials.csv 给出每次运行的估算行数、迭代计数与本地耗时。查询代价排除最终结果回传。热点的 FIFO 队列每个分片每次服务耗时三个模拟时钟单位。关联查询在写入静止时对拍，多键并发快照未验证。

## 验收边界

查询对拍通过与迁移比例的统计判据分别计分。固定种子样本中迁移了 927/1200 行，原准备矩阵要求相对 75% 的理论值绝对误差不超过 1 个百分点，本样本实测值比理论值高 2.25 个百分点，超出该容差。详见实验输出里的 migration_one_percentage_point_criterion。系统正常返回表示脚本完成计算和正确性断言。

C 对本次成功完成的单键历史逐键检查。报告 UNKNOWN 表示历史含未确认操作，不能直接判定。在五节点实验中少数派的未确认写入另行记录，C 的通过结论仅覆盖已记录的成功历史。联合运行使用本机实际 RPC；交换记录计数、故障开关和模型长尾的适用范围请在答辩时说明。

最新复跑索引见 [index.json](evidence/suite-20261207T174511.049965+0800/index.json)。角色入口与报告实验编号见 [分工与复现](分工与复现.md)。
