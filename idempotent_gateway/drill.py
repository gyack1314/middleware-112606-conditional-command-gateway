"""把 JSONL 演练记录按到达顺序喂给网关的真实接口。

这不是另一套实现：每类消息都调用 :class:`IdempotentGateway` /
:class:`ExecutionAuthority` 上的正式用例方法，因此示例同时是
接口级验收脚本。``restart`` 会用同一个原子 JSON 快照文件构造一个
全新网关实例，验证身份与已结清结果确实跨重启存活。
"""

from __future__ import annotations

import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

# 复用仓库根目录既有的、带行号错误的读取器。
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from scenario_reader import iter_messages  # noqa: E402

from .authority import ExecutionAuthority  # noqa: E402
from .commands import CommandRegistry  # noqa: E402
from .gateway import IdempotentGateway  # noqa: E402
from .models import Code, GatewayError, Outcome  # noqa: E402
from .store import JsonFileStore  # noqa: E402


SUPPORTED_KINDS = {
    "state",
    "request",
    "attempt",
    "worker",
    "authority",
    "lookup",
    "expire",
    "restart",
}


@dataclass
class DrillResult:
    path: Optional[Path]
    trace: list[dict[str, Any]]
    report: dict[str, Any]
    store_path: Optional[Path] = None
    data_dir: Optional[Path] = None
    gateway: Optional[IdempotentGateway] = None
    extra: dict[str, Any] = field(default_factory=dict)

    def at(self, timestamp: int) -> dict[str, Any]:
        """按文件中唯一的 at 秒点取处理轨迹。"""
        matches = [row for row in self.trace if row["at"] == timestamp]
        if len(matches) != 1:
            raise KeyError(f"at={timestamp} 匹配到 {len(matches)} 条轨迹")
        return matches[0]

    def responses(self, kind: Optional[str] = None) -> list[dict[str, Any]]:
        rows = self.trace if kind is None else [r for r in self.trace if r["kind"] == kind]
        return [r["response"] for r in rows]


class Drill:
    """有序消息模拟器；可对同一个实例追加消息。"""

    def __init__(
        self,
        *,
        data_dir: "Optional[str | Path]" = None,
        retention_seconds: Optional[int] = None,
        secret: str = "drill-authority-secret",
    ) -> None:
        self._temp_dir: Optional[tempfile.TemporaryDirectory] = None
        if data_dir is None:
            self._temp_dir = tempfile.TemporaryDirectory(prefix="gw-drill-")
            data_dir = Path(self._temp_dir.name)
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.store_path = self.data_dir / "gateway-snapshot.json"
        self.retention_seconds = retention_seconds

        self.registry = CommandRegistry()
        # 共享权威独立于网关重启而存活（restart 只重启网关）。
        from .authority import ReceiptSigner

        self.secret = secret
        self.authority = ExecutionAuthority(
            registry=self.registry, signer=ReceiptSigner(secret)
        )

        self.gateway = self._new_gateway()
        self.trace: list[dict[str, Any]] = []

    def _new_gateway(self) -> IdempotentGateway:
        return IdempotentGateway(
            JsonFileStore(self.store_path),
            authority=self.authority,
            registry=self.registry,
            secret=self.secret,
            result_retention_seconds=self.retention_seconds,
        )

    def close(self) -> None:
        if self._temp_dir is not None:
            self._temp_dir.cleanup()
            self._temp_dir = None

    # -- 输入处理 -----------------------------------------------------------

    def handle(self, row: dict[str, Any], index: int = -1) -> dict[str, Any]:
        kind = row["kind"]
        at = row["at"]
        record = row["record"]
        try:
            response = self._dispatch(kind, record, at)
            if isinstance(response, Outcome):
                response_body: Any = response.to_dict()
            else:
                response_body = response
        except GatewayError as error:
            response_body = error.to_dict()

        entry = {
            "index": index,
            "at": at,
            "kind": kind,
            "record": record,
            "response": response_body,
        }
        self.trace.append(entry)
        return entry

    def _dispatch(self, kind: str, rec: dict[str, Any], at: int):
        gw = self.gateway

        if kind == "state":
            return gw.observe_state(
                rec["resource"], rec["version"], rec["value"], at=at
            )

        if kind == "request":
            return gw.submit(
                rec["scope"],
                rec["key"],
                rec["resource"],
                rec["expected"],
                rec["body"],
                at=at,
            )

        if kind == "attempt":
            return gw.start_attempt(
                rec["scope"],
                rec["key"],
                rec["worker"],
                rec["lease"],
                at=at,
            )

        if kind == "worker":
            details = {
                k: v for k, v in rec.items() if k not in ("lease", "outcome")
            }
            return gw.worker_report(
                rec["lease"], rec["outcome"], at=at, **details
            )

        if kind == "authority":
            # JSONL authority 行 = 权威自身作出的事实；由权威签名后投递网关。
            signed = self.authority.receipt_from_scenario(rec)
            return gw.accept_receipt(signed, at=at)

        if kind == "lookup":
            if "key" in rec:
                return gw.get_result(rec["scope"], rec["key"])
            return gw.get_resource(rec["resource"])

        if kind == "expire":
            return gw.expire(rec.get("expires_before"), at=at)

        if kind == "restart":
            # 真正丢弃当前网关对象，从同一快照文件重建。
            self.gateway = self._new_gateway()
            return Outcome(
                Code.RESTARTED,
                message="网关已从持久化快照重启；幂等身份与已结清结果保持",
                extra={"store_path": str(self.store_path)},
            )

        raise ValueError(f"未处理的消息类型：{kind}")

    # -- 运行整个文件 -------------------------------------------------------

    def run_path(self, path: "str | Path") -> DrillResult:
        path = Path(path)
        registry_path = path.parent / "message_types.json"
        if registry_path.exists():
            import json

            supported = set(json.loads(registry_path.read_text(encoding="utf-8")))
        else:
            supported = set(SUPPORTED_KINDS)

        for index, row in enumerate(iter_messages(path, supported)):
            self.handle(row, index)

        report_outcome = self.gateway.reconcile()
        return DrillResult(
            path=path,
            trace=list(self.trace),
            report=report_outcome.report or {},
            store_path=self.store_path,
            data_dir=self.data_dir,
            gateway=self.gateway,
        )


def run_file(
    path: "str | Path",
    *,
    data_dir: "Optional[str | Path]" = None,
    retention_seconds: Optional[int] = None,
) -> DrillResult:
    """函数式快捷入口：跑完一个 JSONL 文件并返回完整轨迹与对账报告。"""
    drill = Drill(data_dir=data_dir, retention_seconds=retention_seconds)
    try:
        return drill.run_path(path)
    finally:
        # 若调用方未指定保留目录，DrillResult.gateway 仍持有内存快照，
        # 临时目录删除不影响随后对 result 的断言。
        if data_dir is None:
            drill.close()
