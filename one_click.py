"""Run each public entry point, preserve raw output, then replay candidates independently."""
from datetime import datetime
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import sys

ROOT = Path(__file__).resolve().parent

STAGE_EXPS = {
    "query": "demo-hash",
    "range": "demo-range",
    "raft1": "A1,A2 (run 1)",
    "raft2": "A1,A2 (run 2)",
    "raft3": "A1,A2 (run 3)",
    "verify": "C1",
    "integrated": "I1",
    "history": "I1-history-recheck",
    "experiments": "B1,B2,B3,D2-F01",
    "baseline": "SQLite-oracle-recheck",
}


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    folder = ROOT / "evidence" / ("suite-" + datetime.now().astimezone().strftime("%Y%m%dT%H%M%S.%f%z"))
    folder.mkdir(parents=True)
    results = {}
    summary_rows = []

    def run(name, script, *args):
        command = [sys.executable, "-B", "-X", "utf8", script, *args]
        (folder / f"{name}-command.txt").write_text(subprocess.list2cmdline(command), encoding="utf-8")
        p = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding="utf-8")
        log_path = folder / f"{name}.log"
        log_path.write_text(p.stdout, encoding="utf-8")
        status = "PASS" if p.returncode == 0 else "FAIL"
        print(name, status, flush=True)
        if p.returncode:
            raise RuntimeError(p.stdout)
        dest_name = log_path.name
        hash_target = log_path
        if script == "team_run.py":
            dest = Path(p.stdout.strip().splitlines()[-1].split(" ", 2)[2])
            results[name] = dest.name
            dest_name = dest.name
            out_log = dest / "output.log"
            if out_log.exists():
                hash_target = out_log
            summary_rows.append(dict(
                stage=name, exp=STAGE_EXPS.get(name, name), status=status,
                evidence=dest_name, output_sha256=sha256_file(hash_target)
            ))
            return dest
        summary_rows.append(dict(
            stage=name, exp=STAGE_EXPS.get(name, name), status=status,
            evidence=dest_name, output_sha256=sha256_file(hash_target)
        ))
        return p.stdout

    run("query", "run.py", "--demo")
    run("range", "run.py", "--demo", "--routing", "range", "--shards", "4", "--min-amount", "60")
    for i in range(1, 4):
        run(f"raft{i}", "team_run.py", "raft")
    run("verify", "team_run.py", "verify")
    integration = run("integrated", "team_run.py", "integrated")
    run("history", "team_run.py", "verify", "--history", str(integration / "output.log"))
    experiments = run("experiments", "team_run.py", "experiments")
    checked = run("baseline", "lab_check.py", "--candidate-results", str(experiments / "candidate.json"))
    results["baseline"] = Path(checked.strip().splitlines()[-1].split(" ", 1)[1]).name
    results["env"] = {"python": sys.version, "os": platform.platform(), "seed": 20261026}
    (folder / "index.json").write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    summary_payload = {"env": results["env"], "stages": summary_rows}
    (folder / "summary.json").write_text(json.dumps(summary_payload, ensure_ascii=False, indent=2), encoding="utf-8")

    print("\n=== 实验验收汇总 ===", flush=True)
    print(f"{'阶段':<13} {'实验编号':<22} {'状态':<6} {'SHA-256(前12位)':<16} {'证据文件/目录'}", flush=True)
    for row in summary_rows:
        print(f"{row['stage']:<13} {row['exp']:<22} {row['status']:<6} {row['output_sha256'][:12]:<16} {row['evidence']}", flush=True)
    print("\n证据索引:", folder / "index.json", flush=True)
    print("汇总清单:", folder / "summary.json", flush=True)
    print("迁移率误差验收见 experiments/output.log 中的 migration_one_percentage_point_criterion。", flush=True)


if __name__ == "__main__":
    main()
