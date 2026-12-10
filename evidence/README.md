# 运行证据索引

本目录归档全部运行证据。每次执行入口都会新建一个以 `<阶段>-<开始时间戳>+0800` 命名的目录，时间戳为运行开始时间（Asia/Shanghai）。目录内文件均为程序直接输出，未做人工改写：`command.txt` 为实际命令行，`meta.txt` 为时间戳/操作系统/Python 版本/随机种子，`output.log` 为标准输出，其余为 JSON、CSV、JSONL 或节点状态文件。

权威的完整复跑以 `suite-<时间戳>/index.json` 为准，它把本次各阶段映射到具体证据目录：

| suite 目录 | 说明 | index.json |
| --- | --- | --- |
| `suite-20261207T174511.049965+0800` | **最终完整复跑**，报告与《验收结果》引用此轮 | 有 |
| `suite-20261204T211543.071746+0800` | 首次完整复跑，另含实际终端截图 `terminal.png` | 有 |
| `suite-20261207T174430.051066+0800` | 受限环境下的中断轮次（本机环回端口被拦截，`raft1` 失败），完整复跑在 `174511` 轮通过 | 无 |

## 目录命名与内容

| 目录 | 对应实验 | 关键文件 | 文件数 |
| --- | --- | --- | --- |
| `raft-20261204T211543.491986+0800` | A1/A2 五节点复制、3–2 分区与恢复（第 1 轮） | `output.log`、`nodes/node-0..4.json` | 8 |
| `raft-20261204T211550.853891+0800` | A1/A2（第 2 轮） | 同上 | 8 |
| `raft-20261204T211558.315872+0800` | A1/A2（第 3 轮） | 同上 | 8 |
| `raft-20261207T174431.657064+0800` | 受限环境中断的 A1 轮次，无 `output.log` | 节点文件为空占位 | 7 |
| `raft-20261207T174512.145382+0800` | A1/A2（最终复跑第 1 轮） | `output.log`、节点状态 | 8 |
| `raft-20261207T174545.393820+0800` | A1/A2（最终复跑第 2 轮） | 同上 | 8 |
| `raft-20261207T174604.639518+0800` | A1/A2（最终复跑第 3 轮） | 同上 | 8 |
| `verify-20261204T211605.721448+0800` | C1 正例/旧读反例与强弱寄存器并发历史 | `output.log`、`strong-none.jsonl`、`weak-route+lag.jsonl` | 5 |
| `verify-20261207T174630.257677+0800` | C1（最终复跑） | 同上 | 5 |
| `verify-20261204T211609.124703+0800` | 用 `verify --history` 复核联调产生的 `output.log` | `output.log`（逐键判定） | 3 |
| `verify-20261207T174638.428257+0800` | 同上（最终复跑） | `output.log` | 3 |
| `integrated-20261204T211606.149964+0800` | I1 三复制组切主前后联调 | `output.log`、`shard-{0,1,2}/node-{0,1,2}.json` | 12 |
| `integrated-20261207T174632.392354+0800` | I1（最终复跑） | 同上 | 12 |
| `integrated-20261207T184605.462013+0800` | I1 补充轮次 | 同上 | 12 |
| `experiments-20261204T211421.021196+0800` | 关闭下推初版失败的留档（`len(Stream)` 缺失） | `failure.txt` | 3 |
| `experiments-20261204T211609.441529+0800` | B1/B2/B3/D2-F01 实验（修复后重跑） | `output.log`、`crossover.csv`、`migration.csv`、`hot_trace.csv`、`query_trials.csv`、`candidate.json` | 8 |
| `experiments-20261204T212138.919745+0800` | 同上，增设模 12 分层对照 | 另含 `migration_balanced_control.csv` | 9 |
| `experiments-20261207T174639.739804+0800` | B1/B2/B3/D2-F01（最终复跑） | 同上 | 9 |
| `validation-20261204T211610.158688+0800` | `lab_check.py` 对 SQLite 基线的对拍（D2-T01/E01/E02/E03/S00） | 各用例 `input.json`、`sqlite_reference.json`、`baseline.csv`、`candidate_comparison.csv`、`output.log` | 36 |
| `validation-20261207T174646.979634+0800` | 同上（最终复跑，报告基线数据来源） | 同上 | 36 |
| `suite-20261204T211543.071746+0800` | 首次一键复跑的套件目录 | `index.json`、各阶段日志、`terminal.png` | 22 |
| `suite-20261207T174430.051066+0800` | 受限环境中途退出的套件目录 | `query.log`、`range.log`、`raft1.log` | 6 |
| `suite-20261207T174511.049965+0800` | 最终一键复跑的套件目录 | `index.json`、各阶段日志 | 21 |

## 复跑与校验

- 一键复跑：`python -X utf8 -B one_click.py`，结束后在 `evidence/` 下生成新的 `suite-*` 目录并打印各阶段状态与输出 SHA-256。
- 单项复现：`python -X utf8 -B team_run.py --exp A1|A2|B1|B2|B3|C1|I1`。
- 单次对拍：`python -X utf8 -B lab_check.py`（默认种子 `20261026`，可用 `--seed` 覆盖）。
- 证据文件按原始字节保存（见根目录 `.gitattributes` 中 `evidence/** -text`），以便按 `meta.txt`、`output.log` 原样复核。
- `experiments-20261204T211421.021196+0800/failure.txt` 为如实保留的失败留档，不计入通过结论；对应修复后的运行见后续 `experiments-*` 目录。