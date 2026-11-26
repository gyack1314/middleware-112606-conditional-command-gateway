#!/usr/bin/env python3
"""一键验收：跑通两个自带演练的逐拍不变量检查。

    python3 run_drills.py

退出码 0 表示全部关键行为符合要求。完整单元测试用：

    python3 -m unittest discover -v
"""

from __future__ import annotations

import sys

from idempotent_gateway.acceptance import verify_all
from idempotent_gateway.cli import cmd_drill
from pathlib import Path


def main() -> int:
    root = Path(__file__).resolve().parent
    # 先打印人类可读轨迹（路径相对脚本所在仓库根解析）。
    cmd_drill([root / "examples"], as_json=False, data_dir=None)
    print("\n")
    report = verify_all()
    failed = 0
    for name, suite in report.items():
        if name == "all_passed":
            continue
        print(f"【{name}】")
        for check in suite["checks"]:
            mark = "PASS" if check["passed"] else "FAIL"
            print(f"  [{mark}] {check['name']}")
            if not check["passed"]:
                failed += 1
    print(
        "\n验收结果：",
        "全部通过 ✅" if report["all_passed"] else f"{failed} 条失败 ❌",
    )
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
