"""命令行：演练 JSONL、验收检查、合成仿真、HTTP 服务。

用法（在仓库根目录）::

    python3 -m idempotent_gateway drill examples
    python3 -m idempotent_gateway verify
    python3 -m idempotent_gateway sim --seeds 50
    python3 -m idempotent_gateway serve --port 8080 --store /tmp/gw.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Optional

from .acceptance import verify_all
from .drill import run_file


def _compact_command(response: dict[str, Any]) -> str:
    parts: list[str] = []
    command = response.get("command")
    if command:
        parts.append(f"status={command.get('status')}")
        attempts = command.get("attempts")
        if isinstance(attempts, list):
            parts.append(f"attempts={len(attempts)}")
        result = command.get("result")
        if result:
            parts.append(f"result=v{result.get('version')}/{result.get('value')}")
        if command.get("details_purged"):
            parts.append("purged=tombstone")
    resource = response.get("resource")
    if resource:
        parts.append(f"resource=v{resource.get('version')}/{resource.get('value')}")
    report = response.get("report")
    if report:
        parts.append(f"counts={json.dumps(report.get('counts'), ensure_ascii=False)}")
    return " ".join(parts)


def cmd_drill(paths: list[Path], as_json: bool, data_dir: Optional[Path]) -> int:
    files: list[Path] = []
    for path in paths:
        if path.is_dir():
            files.extend(sorted(path.glob("*.jsonl")))
        else:
            files.append(path)
    if not files:
        print("没有找到 .jsonl 演练文件", file=sys.stderr)
        return 2

    json_payloads: list[dict[str, Any]] = []
    for index, file in enumerate(files):
        # 每个文件独立数据目录，避免场景间身份串扰。
        file_data_dir = data_dir / file.stem if data_dir else None
        result = run_file(file, data_dir=file_data_dir)
        if as_json:
            json_payloads.append({
                "file": str(file),
                "trace": result.trace,
                "reconcile": result.report,
            })
            continue

        print("=" * 78)
        print(f"演练文件：{file}")
        print("-" * 78)
        for entry in result.trace:
            response = entry["response"]
            print(
                f"at={entry['at']:>2} {entry['kind']:<9} -> "
                f"{response.get('code'):<26} HTTP {response.get('http_status')}  "
                f"{_compact_command(response)}"
            )
            message = response.get("message")
            if message and response.get("code") in (
                "idempotency_conflict",
                "attempt_blocked",
                "result_expired",
                "stale_message_ignored",
            ):
                print(f"      · {message}")
        print("-" * 78)
        counts = result.report["counts"]
        print(
            "对账：成功 {succeeded}，前提不成立 {precondition_failed}，"
            "尚不明 {in_doubt}，待派发 {pending}，已过期 {expired}".format(**counts)
        )
        if index < len(files) - 1:
            print()

    if as_json:
        payload: Any = json_payloads[0] if len(json_payloads) == 1 else json_payloads
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def cmd_verify() -> int:
    report = verify_all()
    exit_code = 0
    for name, suite in report.items():
        if name == "all_passed":
            continue
        print(f"\n【{name}】")
        for check in suite["checks"]:
            mark = "PASS" if check["passed"] else "FAIL"
            line = f"  [{mark}] {check['name']}"
            if check["detail"] and not check["passed"]:
                line += f"  ({check['detail']})"
            print(line)
            if not check["passed"]:
                exit_code = 1
    print("\n总体验收：", "全部通过 ✅" if report["all_passed"] else "存在失败 ❌")
    return exit_code


def cmd_sim(seeds: int) -> int:
    from .demo import run_chaos_suite, run_race_stories

    print("== 关键竞态小故事 ==")
    story_ok = run_race_stories(verbose=True)
    print(f"\n== 两节点混沌仿真（{seeds} 个固定种子）==")
    stats = run_chaos_suite(seeds, verbose=True)
    print(json.dumps(stats, ensure_ascii=False, indent=2))
    return 0 if story_ok and stats["failures"] == 0 else 1


def cmd_serve(host: str, port: int, store: Optional[str],
              retention_seconds: Optional[int]) -> int:
    from .api import serve

    serve(host, port, store_path=store, retention_seconds=retention_seconds)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="idempotent_gateway")
    sub = parser.add_subparsers(dest="command", required=True)

    drill = sub.add_parser("drill", help="运行 JSONL 演练文件/目录")
    drill.add_argument("paths", nargs="+", type=Path)
    drill.add_argument("--json", action="store_true", help="输出完整 JSON 轨迹")
    drill.add_argument("--data-dir", type=Path, default=None)

    sub.add_parser("verify", help="对自带两个演练做逐拍验收")

    sim = sub.add_parser("sim", help="运行合成命令 + 仿真节点的可复用演练")
    sim.add_argument("--seeds", type=int, default=50)

    serve = sub.add_parser("serve", help="启动 HTTP JSON 网关")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument("--store", default=None, help="快照 JSON 文件路径")
    serve.add_argument("--retention-seconds", type=int, default=None)
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "drill":
        return cmd_drill(args.paths, args.json, args.data_dir)
    if args.command == "verify":
        return cmd_verify()
    if args.command == "sim":
        return cmd_sim(args.seeds)
    if args.command == "serve":
        return cmd_serve(args.host, args.port, args.store,
                         args.retention_seconds)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
