"""对仓库自带两个演练文件的逐拍验收。

被 ``run_drills.py`` 与单元测试共同使用：每条检查都是一个
``(名称, 是否通过, 说明)``，方便值班/评审直接看到哪些不变量成立。
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .drill import run_file


EXAMPLES_DIR = Path(__file__).resolve().parent.parent / "examples"


@dataclass
class Check:
    name: str
    passed: bool
    detail: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {"name": self.name, "passed": self.passed, "detail": self.detail}


def _check(name: str, condition: bool, detail: str = "") -> Check:
    return Check(name, bool(condition), detail)


def verify_lost_success(data_dir: "str | Path | None" = None) -> tuple[list[Check], Any]:
    result = run_file(
        EXAMPLES_DIR / "lost-success-and-new-current-version.jsonl",
        data_dir=data_dir,
    )
    at = result.at
    checks: list[Check] = []

    r1 = at(1)["response"]
    checks.append(_check("首次接收建立幂等身份", r1["code"] == "accepted"))
    checks.append(
        _check(
            "首次接收明确钉住作用版本 expected=2",
            r1["command"]["target_version"] == 2
            and r1["command"]["fingerprint"].startswith("sha256:"),
        )
    )

    r3 = at(3)["response"]
    checks.append(
        _check("节点 unknown 后命令保持尚不明", r3["command"]["status"] == "in_doubt")
    )

    r4 = at(4)["response"]
    checks.append(
        _check(
            "权威 committed 回执给出提交版本 3 / closed",
            r4["code"] == "succeeded"
            and r4["command"]["result"]["version"] == 3
            and r4["command"]["result"]["value"] == "closed",
        )
    )

    r6 = at(6)["response"]
    checks.append(_check("模拟网关重启", r6["code"] == "restarted"))

    r7 = at(7)["response"]
    checks.append(
        _check(
            "重启后同语义重发拿回原提交 v3，且不新增尝试",
            r7["code"] == "succeeded"
            and r7["command"]["result"]["version"] == 3
            and len(r7["command"]["attempts"]) == 1,
            detail=f"attempts={len(r7['command']['attempts'])}",
        )
    )

    r8 = at(8)["response"]
    checks.append(
        _check(
            "同键改期望版本(4)报幂等冲突 409",
            r8["code"] == "idempotency_conflict"
            and r8["http_status"] == 409,
        )
    )

    r9 = at(9)["response"]
    checks.append(
        _check(
            "原键查询仍返回曾提交的 v3/closed",
            r9["code"] == "succeeded"
            and r9["command"]["result"]["version"] == 3
            and r9["command"]["result"]["value"] == "closed",
        )
    )

    r10 = at(10)["response"]
    checks.append(
        _check(
            "资源当前版本读到管理端新写 v4/reopened",
            r10["code"] == "resource_current"
            and r10["resource"]["version"] == 4
            and r10["resource"]["value"] == "reopened",
        )
    )
    return checks, result


def verify_fence_race(data_dir: "str | Path | None" = None) -> tuple[list[Check], Any]:
    result = run_file(
        EXAMPLES_DIR / "fence-before-retry-and-racing-update.jsonl",
        data_dir=data_dir,
    )
    at = result.at
    checks: list[Check] = []

    checks.append(
        _check(
            "首次接收钉住 expected=8 / seal",
            at(1)["response"]["command"]["target_version"] == 8,
        )
    )
    checks.append(
        _check(
            "尝试 p 派给节点 let",
            at(2)["response"]["attempt"]["lease"] == "p"
            and at(2)["response"]["attempt"]["worker"] == "let",
        )
    )
    checks.append(
        _check("p 报 unknown 后进入尚不明", at(3)["response"]["command"]["status"] == "in_doubt")
    )

    e4 = at(4)["response"]["report"]["counts"]
    checks.append(
        _check(
            "cutoff=4 的清理保留带未明尝试的身份",
            e4["expired"] == 0 and e4["retained_in_doubt"] == 1,
            detail=str(e4),
        )
    )

    r5 = at(5)["response"]
    checks.append(
        _check(
            "同语义重发只拿回 in_doubt 进度，不产生第二个尝试",
            r5["code"] == "in_doubt" and len(r5["command"]["attempts"]) == 1,
        )
    )

    r6 = at(6)["response"]
    checks.append(
        _check(
            "权威对 p 给出 fenced（确认未提交并关闭执行期）",
            r6["code"] == "fence_applied"
            and r6["receipt"]["outcome"] == "fenced"
            and r6["attempt"]["state"] == "fenced",
        )
    )

    r7 = at(7)["response"]
    checks.append(
        _check(
            "fence 之后才允许改派节点 right / 新 lease q",
            r7["code"] == "attempt_started"
            and r7["attempt"]["lease"] == "q"
            and r7["attempt"]["worker"] == "right"
            and r7["attempt"]["epoch"] == 2,
        )
    )

    r8 = at(8)["response"]
    checks.append(
        _check(
            "q 的 prepared 只是准备承诺，命令仍非成功",
            r8["attempt"]["state"] == "prepared"
            and r8["command"]["status"] == "in_doubt",
        )
    )

    r9 = at(9)["response"]
    checks.append(
        _check(
            "旧 lease p 迟到的 prepared 被忽略，p 保持 fenced",
            r9["code"] == "stale_message_ignored"
            and r9["attempt"]["state"] == "fenced",
        )
    )

    checks.append(
        _check(
            "独立写入把资源推进到 v9/new-note",
            at(10)["response"]["resource"]["version"] == 9,
        )
    )

    r11 = at(11)["response"]
    checks.append(
        _check(
            "权威条件提交证明 q failed_precondition（expected8 已被越过）",
            r11["code"] == "precondition_failed"
            and r11["http_status"] == 412
            and r11["command"]["status"] == "precondition_failed",
        )
    )

    r12 = at(12)["response"]
    states = {a["lease"]: a["state"] for a in r12["command"]["attempts"]}
    checks.append(
        _check(
            "原键查询给出前提不成立，并能找到 p(fenced)/q(failed_precondition) 实际尝试",
            r12["code"] == "precondition_failed"
            and states == {"p": "fenced", "q": "failed_precondition"},
            detail=str(states),
        )
    )

    e13 = at(13)["response"]["report"]["counts"]
    checks.append(
        _check(
            "结清后 cutoff=13 缩减为过期墓碑",
            e13["expired"] == 1 and e13["retained_in_doubt"] == 0,
            detail=str(e13),
        )
    )

    r14 = at(14)["response"]
    checks.append(
        _check(
            "过期后同键重发得到 result_expired/410，绝不静默执行成新命令",
            r14["code"] == "result_expired"
            and r14["http_status"] == 410
            and r14["command"]["status"] == "expired",
        )
    )
    return checks, result


def verify_all() -> dict[str, Any]:
    suites: dict[str, Callable] = {
        "lost-success-and-new-current-version": verify_lost_success,
        "fence-before-retry-and-racing-update": verify_fence_race,
    }
    report: dict[str, Any] = {}
    all_passed = True
    for name, verifier in suites.items():
        checks, _ = verifier()
        passed = all(c.passed for c in checks)
        all_passed &= passed
        report[name] = {
            "passed": passed,
            "checks": [c.as_dict() for c in checks],
        }
    report["all_passed"] = all_passed
    return report
