# AI 使用记录

本记录与《分布式数据库大作业报告》附录 C 保持一致，经全体成员（组长：石晨乐 24030522；成员：马牧原 24030518；成员：万宸睿 24030525）逐项复核确认。课程既有参考代码原样保留于 `course_sources/` 并在 `course_sources/sources.json` 记录 SHA-256 哈希，未将课堂原码或 AI 输出冒充个人原创。

| 序号 | 工具与版本 | 使用环节 | 输入摘要 | 是否采纳 | 人工复核与验证方式 | 对应提交内容 |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Codex（GPT-5） | 工程脚手架与适配层 | 课程实验原码（`course_sources/`）、项目目标与接口约定 | 部分采纳（经人工修改与并发加固） | 逐行审查 `node_io.py`、`raft_backend.py`、`query_project.py`，补充并发落盘锁与 RPC 异常兜底，执行三轮五节点故障与新解释器恢复实测 | `node_io.py`、`raft_backend.py`、`query_project.py`、`run.py` |
| 2 | Codex（GPT-5） | 实验脚本与基线对拍 | 方向一/二验收判据、固定种子 `20261026` 与 SQLite 基线口径 | 部分采纳（保留失败留档与超差结果） | 运行 `python -X utf8 -B one_click.py` 与 `lab_check.py`，逐行核对 198 次 SQLite 对拍结果、迁移 CSV（如实保留 77.25% 超差）及 `failure.txt` 失败留档 | `raft_experiments.py`、`query_experiments.py`、`lab_check.py`、`team_run.py`、`one_click.py` |
| 3 | Codex（GPT-5） | 报告结构核对与排版辅助 | 实验原始日志（`evidence/suite-20261207...`）与 2026 版报告模板 | 仅采纳排版规范与数据汇总格式，正文分析经组员逐章核实 | 逐项核对图表数值与 `output.log` / CSV 原始记录一致性，按模板核查字体、行距、图题表题、目录页码及附录 A–D 全部条目 | `报告/`、`README.md`、`分工与复现.md` |
