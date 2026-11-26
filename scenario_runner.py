#!/usr/bin/env python3
"""JSONL 场景重放入口：python3 scenario_runner.py examples/old-write-blocks-reset.jsonl"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from blocklayer.report import format_report
from blocklayer.replay import ReplayEngine


def run_one(path: Path, verbose: bool = False) -> tuple[ReplayEngine, list]:
    engine = ReplayEngine()
    inspections = engine.run_file(path)
    return engine, inspections


def main() -> int:
    parser = argparse.ArgumentParser(description="重放存储演练消息并打印 inspect 报告")
    parser.add_argument("scenario", help="JSONL 文件，或包含 JSONL 的目录")
    parser.add_argument("--json", action="store_true", help="只输出 inspect 报告 JSON")
    parser.add_argument("--verbose", action="store_true", help="额外打印 reset/collect/moved/restart 响应")
    args = parser.parse_args()

    path = Path(args.scenario)
    paths = sorted(path.glob("*.jsonl")) if path.is_dir() else [path]
    if not paths:
        parser.error(f"没有找到 JSONL 场景：{path}")

    if args.json:
        if len(paths) == 1:
            _, inspections = run_one(paths[0])
            print(json.dumps(inspections, ensure_ascii=False, indent=2))
        else:
            all_reports = {}
            for candidate in paths:
                _, inspections = run_one(candidate)
                all_reports[candidate.name] = inspections
            print(json.dumps(all_reports, ensure_ascii=False, indent=2))
        return 0

    for file_index, candidate in enumerate(paths):
        if len(paths) > 1:
            print(f"########## {candidate.name} ##########")
        engine, inspections = run_one(candidate, args.verbose)
        if not inspections:
            print(format_report(engine.layer.inspect()))
        for index, report in enumerate(inspections, 1):
            print(f"===== {candidate.name} inspect #{index} =====")
            print(format_report(report))
        if args.verbose:
            print("\n===== 关键操作响应 =====")
            for item in engine.responses:
                if item["kind"] in {"reset", "collect", "moved", "restart"}:
                    print(json.dumps(item, ensure_ascii=False, indent=2))
        if file_index != len(paths) - 1:
            print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
