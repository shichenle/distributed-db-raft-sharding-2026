"""Prepare reproducible fixtures and check student query output against SQLite."""

import argparse
from collections import Counter
import csv
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import platform
import sqlite3
import subprocess
import sys
from time import perf_counter
from typing import Any

from lab_fixtures import InputGroup, make_input_groups
from sqlite_reference import query_reference

ROOT = Path(__file__).resolve().parent
CHINA_TIME = timezone(timedelta(hours=8))


def write_json(path: Path, data: Any) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if rows:
        with path.open("w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def projected_rows(details: list[tuple]) -> Counter:
    return Counter((customer_id, name, amount) for customer_id, name, _, amount in details)


def diff(reference: Counter, candidate: Counter) -> dict:
    return {
        "missing": [{"row": row, "count": count} for row, count in (reference - candidate).items()],
        "unexpected": [{"row": row, "count": count} for row, count in (candidate - reference).items()],
    }


def read_rows(run: dict, key: str, types: tuple[type, ...]) -> list[tuple]:
    rows = run.get(key)
    if not isinstance(rows, list):
        raise ValueError(f"{key} 应为行数组")
    for row in rows:
        if (
            not isinstance(row, list)
            or len(row) != len(types)
            or any(type(value) is not expected for value, expected in zip(row, types))
        ):
            raise ValueError(f"{key} 含无效的行 {row!r}")
    return [tuple(row) for row in rows]


def read_optional_metric(run: dict, key: str, types: tuple[type, ...]):
    value = run.get(key)
    if value is not None and (
        type(value) not in types or (type(value) is float and not math.isfinite(value)) or value < 0
    ):
        raise ValueError(f"{key} 应为非负数")
    return value


def load_candidate(path: Path, seed: int, inputs: dict[str, InputGroup]) -> list[dict]:
    payload = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(payload, dict) or type(payload.get("seed")) is not int or payload["seed"] != seed:
        raise ValueError("候选结果的 seed 必须与本次输入一致")
    runs = payload.get("query_runs")
    if not isinstance(runs, list) or not runs:
        raise ValueError("query_runs 须包含至少一条结果")

    indexes = {
        (case_id, variant.name): variant
        for case_id, group in inputs.items()
        for variant in group.variants
    }
    for index, run in enumerate(runs, 1):
        if not isinstance(run, dict):
            raise ValueError(f"第 {index} 条结果应为对象")
        case = run.get("case")
        variant = run.get("variant")
        if not isinstance(case, str) or not isinstance(variant, str) or (case, variant) not in indexes:
            raise ValueError(f"第 {index} 条结果的 case/variant 不存在")
        strategy = run.get("strategy")
        if not isinstance(strategy, str) or not strategy.strip():
            raise ValueError(f"第 {index} 条结果缺少策略名")
        minimum = run.get("minimum_amount")
        if type(minimum) is not int or minimum != indexes[(case, variant)].minimum_amount:
            raise ValueError(f"第 {index} 条结果的 minimum_amount 与输入不符")
        read_rows(run, "details", (int, str, int, int))
        read_rows(run, "totals", (int, int, int))
        read_optional_metric(run, "estimated_transfer_rows", (int, float))
        read_optional_metric(run, "simulated_transfer_rows", (int,))
        read_optional_metric(run, "elapsed_ms", (int, float))
    return runs


def check_variant(
    variant, reference_details: list[tuple], reference_totals: list[tuple], runs: list[dict]
) -> tuple[list[dict], list[dict]]:
    rows = []
    differences = []
    for run in runs:
        actual_details = read_rows(run, "details", (int, str, int, int))
        actual_totals = read_rows(run, "totals", (int, int, int))
        details_diff = diff(Counter(reference_details), Counter(actual_details))
        projection_diff = diff(projected_rows(reference_details), projected_rows(actual_details))
        totals_diff = diff(Counter(reference_totals), Counter(actual_totals))
        matches = not any(
            delta["missing"] or delta["unexpected"]
            for delta in (details_diff, projection_diff, totals_diff)
        )
        rows.append(
            {
                "variant": variant.name,
                "strategy": run["strategy"],
                "minimum_amount": variant.minimum_amount,
                "status": "match" if matches else "mismatch",
                "estimated_transfer_rows": run.get("estimated_transfer_rows"),
                "simulated_transfer_rows": run.get("simulated_transfer_rows"),
                "elapsed_ms": run.get("elapsed_ms"),
            }
        )
        if not matches:
            differences.append(
                {
                    "variant": variant.name,
                    "strategy": run["strategy"],
                    "details": details_diff,
                    "projected_details": projection_diff,
                    "totals": totals_diff,
                }
            )
    return rows, differences


def record_group(
    folder: Path, case_id: str, group: InputGroup, seed: int, runs: list[dict], command: str
) -> tuple[int, int]:
    folder.mkdir()
    input_data = {"case": case_id, "seed": seed, "parameters": group.parameters}
    input_data["variants"] = [asdict(variant) for variant in group.variants]
    write_json(folder / "input.json", input_data)
    (folder / "command.txt").write_text(command + "\n", encoding="utf-8")

    baseline_rows = []
    baseline_details = {}
    comparison_rows = []
    differences = []
    timer = perf_counter()
    for variant in group.variants:
        started = perf_counter()
        details, totals = query_reference(variant.customers, variant.orders, variant.minimum_amount)
        sqlite_elapsed_ms = (perf_counter() - started) * 1000
        projected = projected_rows(details)
        baseline_rows.append(
            {
                "variant": variant.name,
                "minimum_amount": variant.minimum_amount,
                "customers": len(variant.customers),
                "orders": len(variant.orders),
                "sqlite_detail_rows": len(details),
                "sqlite_group_rows": len(totals),
                "projected_duplicate_excess": sum(projected.values()) - len(projected),
                "sqlite_reference_elapsed_ms": round(sqlite_elapsed_ms, 6),
            }
        )
        baseline_details[variant.name] = {"details": details, "totals": totals}
        compared, mismatches = check_variant(
            variant, details, totals, [run for run in runs if run["variant"] == variant.name]
        )
        comparison_rows.extend(compared)
        differences.extend(mismatches)

    write_csv(folder / "baseline.csv", baseline_rows)
    write_json(folder / "sqlite_reference.json", baseline_details)
    write_csv(folder / "candidate_comparison.csv", comparison_rows)
    if comparison_rows:
        write_json(folder / "candidate_differences.json", differences)
    log_lines = [
        f"{case_id} {group.title}",
        f"SQLite 基线 {len(baseline_rows)} 组，候选实现结果 {len(comparison_rows)} 组",
        f"候选差异 {len(differences)} 组",
        *(json.dumps(row, ensure_ascii=False) for row in baseline_rows),
        *(json.dumps(row, ensure_ascii=False) for row in comparison_rows),
    ]
    (folder / "output.log").write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    write_json(
        folder / "meta.txt",
        {
            "timestamp": datetime.now(CHINA_TIME).isoformat(timespec="seconds"),
            "seed": seed,
            "environment": platform.platform(),
            "architecture": platform.machine(),
            "logical_cpu_count": os.cpu_count(),
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "backend": "sqlite3 :memory:，另可核对外部候选输出",
            "elapsed_seconds_for_fixture_validation": round(perf_counter() - timer, 6),
            "timing_scope": "SQLite 参考查询与本地对拍工具耗时。候选 elapsed_ms 由候选文件提供。",
            "traffic_scope": "候选传输量只保留申报的估算行数和模拟传输行数。实网流量须另采集。",
        },
    )
    print(log_lines[0] + " | " + log_lines[1] + " | " + log_lines[2], flush=True)
    return len(comparison_rows), len(differences)


def main() -> int:
    parser = argparse.ArgumentParser(description="方向二实验脚手架与 SQLite 对拍")
    parser.add_argument("--seed", type=int, default=20261026)
    parser.add_argument("--candidate-results", type=Path, help="学生实现的查询结果 JSON")
    parser.add_argument("--evidence-dir", type=Path, default=ROOT / "evidence")
    args = parser.parse_args()
    evidence_root = (ROOT / args.evidence_dir).resolve()
    if not evidence_root.is_relative_to(ROOT):
        parser.error("证据目录必须位于本项目内")
    inputs = make_input_groups(args.seed)
    try:
        runs = load_candidate(args.candidate_results, args.seed, inputs) if args.candidate_results else []
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    stamp = datetime.now(CHINA_TIME).strftime("%Y%m%dT%H%M%S.%f%z")
    evidence = evidence_root / f"validation-{stamp}"
    evidence.mkdir(parents=True)
    command = subprocess.list2cmdline([sys.executable, *sys.orig_argv[1:]])
    if args.candidate_results:
        (evidence / "candidate_input.json").write_bytes(args.candidate_results.read_bytes())
    demo_folder = evidence / "D2-S00"
    demo_folder.mkdir()
    demo_command = [sys.executable, "-X", "utf8", "-B", "run.py", "--demo"]
    demo = subprocess.run(demo_command, cwd=ROOT, capture_output=True, encoding="utf-8")
    (demo_folder / "command.txt").write_text(subprocess.list2cmdline(demo_command) + "\n", encoding="utf-8")
    (demo_folder / "output.log").write_text(demo.stdout + demo.stderr, encoding="utf-8")
    write_json(
        demo_folder / "meta.txt",
        {
            "timestamp": datetime.now(CHINA_TIME).isoformat(timespec="seconds"),
            "exit_code": demo.returncode,
            "environment": platform.platform(),
            "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version,
            "dataset": "固定样例，未使用随机种子",
        },
    )

    hit_count = mismatch_count = 0
    for case_id, group in inputs.items():
        actual_count, actual_mismatches = record_group(
            evidence / case_id, case_id, group, args.seed,
            [run for run in runs if run["case"] == case_id], command,
        )
        hit_count += actual_count
        mismatch_count += actual_mismatches
    print(f"原脚手架演示退出码 {demo.returncode}", flush=True)
    print(f"候选对拍记录 {hit_count} 组，差异 {mismatch_count} 组", flush=True)
    print(f"证据目录 {evidence}", flush=True)
    return 1 if demo.returncode or mismatch_count else 0


if __name__ == "__main__":
    raise SystemExit(main())
