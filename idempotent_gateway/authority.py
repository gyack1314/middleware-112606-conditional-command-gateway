"""共享执行权威（shared execution authority）。

职责：

1. 维护按 resource 单调递增的已提交版本（条件提交的唯一裁判）；
2. 给网关签发可用 HMAC 核实的条件回执：
   ``committed`` / ``failed_precondition`` / ``fenced``；
3.原子地“查不到结论就关闭执行期”（:meth:`ExecutionAuthority.fence_lease`）：
   - 若该 lease 已有结论，返回原结论（可能其实已经提交），不能 fence；
   - 否则关闭该 lease，之后它的条件提交/准备承诺一律失效；
4. 按 ``(scope, key)`` 也能查到权威已知、但尚未送达网关的结论，
   支撑“权威先看到结果”的对账。

真实部署中它是独立服务；本进程实现同时用于确定性演练与仿真节点。
"""

from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass, field
from typing import Any, Optional

from .commands import CommandRegistry, CommandNotApplicable
from .models import AttemptState


RECEIPT_OUTCOMES = {"committed", "failed_precondition", "fenced"}

# 签发/核实时不参与签名的字段（sig 自身）以及允许的附加字段
_SIGN_OMIT = {"sig"}


class ReceiptSigner:
    """HMAC-SHA256 回执签名与核实（标准库，共享密钥部署模型）。"""

    def __init__(self, secret: "str | bytes" = "drill-authority-secret") -> None:
        if isinstance(secret, str):
            secret = secret.encode("utf-8")
        self._secret = secret

    def _canonical(self, fields: dict[str, Any]) -> bytes:
        payload = {k: v for k, v in fields.items() if k not in _SIGN_OMIT}
        return json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    def sign(self, fields: dict[str, Any]) -> dict[str, Any]:
        body = dict(fields)
        body["sig"] = hmac.new(
            self._secret, self._canonical(body), hashlib.sha256
        ).hexdigest()
        return body

    def verify(self, receipt: dict[str, Any]) -> bool:
        sig = receipt.get("sig")
        if not isinstance(sig, str):
            return False
        expected = hmac.new(
            self._secret, self._canonical(receipt), hashlib.sha256
        ).hexdigest()
        return hmac.compare_digest(sig, expected)


@dataclass
class LeaseBinding:
    lease: str
    scope: str
    key: str
    resource: str
    expected: int
    epoch: int
    worker: str
    body: Any = None
    closed: bool = False
    prepared: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "lease": self.lease,
            "scope": self.scope,
            "key": self.key,
            "resource": self.resource,
            "expected": self.expected,
            "epoch": self.epoch,
            "worker": self.worker,
            "body": self.body,
            "closed": self.closed,
            "prepared": self.prepared,
        }


class LeaseFencedError(Exception):
    """节点尝试用已关闭的 lease 提交；携带权威签发的 fenced 回执。"""

    def __init__(self, receipt: dict[str, Any]):
        super().__init__(f"lease {receipt.get('lease')} 已被权威关闭")
        self.receipt = receipt


class ExecutionAuthority:
    def __init__(
        self,
        signer: Optional[ReceiptSigner] = None,
        registry: Optional[CommandRegistry] = None,
    ) -> None:
        self.signer = signer or ReceiptSigner()
        self.registry = registry or CommandRegistry()
        # resource -> {"version": int, "value": Any}
        self._resources: dict[str, dict[str, Any]] = {}
        self._leases: dict[str, LeaseBinding] = {}
        # lease -> 已签发的权威回执（决定一旦产生不可更改）
        self._decisions: dict[str, dict[str, Any]] = {}
        # (scope,key) -> 最近一次有结论的 lease（含 fenced）
        self._command_leases: dict[tuple[str, str], list[str]] = {}

    # -- 签名转发 -----------------------------------------------------------

    def verify(self, receipt: dict[str, Any]) -> bool:
        return self.signer.verify(receipt)

    # -- 资源事实（初态 / 其他调用的已确认写入） -----------------------------

    def observe_confirmed_write(
        self, resource: str, version: int, value: Any
    ) -> dict[str, Any]:
        current = self._resources.get(resource)
        if current is not None:
            if version < current["version"]:
                return {"applied": False, "reason": "stale", **current}
            if version == current["version"]:
                if current["value"] != value:
                    return {
                        "applied": False,
                        "reason": "version_value_conflict",
                        **current,
                    }
                return {"applied": False, "reason": "duplicate", **current}
        self._resources[resource] = {"version": version, "value": value}
        return {"applied": True, "version": version, "value": value}

    def current(self, resource: str) -> Optional[dict[str, Any]]:
        state = self._resources.get(resource)
        return None if state is None else dict(state)

    # -- lease / 执行期 -----------------------------------------------------

    def register_lease(
        self,
        *,
        lease: str,
        scope: str,
        key: str,
        resource: str,
        expected: int,
        epoch: int,
        worker: str,
        body: Any = None,
    ) -> LeaseBinding:
        existing = self._leases.get(lease)
        if existing is not None:
            # 同一 lease 的重复登记必须语义一致。
            if (
                existing.scope != scope
                or existing.key != key
                or existing.resource != resource
                or existing.expected != expected
                or existing.epoch != epoch
            ):
                raise ValueError(f"lease {lease} 已绑定到不同的执行语义")
            return existing
        binding = LeaseBinding(
            lease=lease,
            scope=scope,
            key=key,
            resource=resource,
            expected=expected,
            epoch=epoch,
            worker=worker,
            body=body,
        )
        self._leases[lease] = binding
        self._command_leases.setdefault((scope, key), []).append(lease)
        return binding

    def get_binding(self, lease: str) -> Optional[LeaseBinding]:
        return self._leases.get(lease)

    def prepare(self, lease: str) -> dict[str, Any]:
        """节点准备阶段向权威备案（可选）。准备承诺本身不是提交证明。"""
        binding = self._require_lease(lease)
        if lease in self._decisions:
            return self._decisions[lease]
        if binding.closed:
            receipt = self._decisions.get(lease) or self._make_fenced(binding)
            raise LeaseFencedError(receipt)
        binding.prepared = True
        return {"lease": lease, "prepared": True}

    # -- 条件提交 -----------------------------------------------------------

    def conditional_commit(self, lease: str) -> dict[str, Any]:
        """节点在准备后/直接发起的权威条件提交。

        返回经签名的 committed / failed_precondition 回执；
        lease 已被 fence 时抛 :class:`LeaseFencedError`（带 fenced 回执）。
        同一 lease 重复调用幂等返回原回执。
        """
        binding = self._require_lease(lease)

        # 决定不可变 + 提交幂等
        if lease in self._decisions:
            decision = self._decisions[lease]
            if decision["outcome"] == "fenced":
                raise LeaseFencedError(decision)
            return decision

        if binding.closed:
            raise LeaseFencedError(self._make_fenced(binding))

        state = self._resources.get(binding.resource)
        current_version = None if state is None else state["version"]

        if current_version != binding.expected:
            receipt = self.signer.sign(
                {
                    "outcome": "failed_precondition",
                    "lease": lease,
                    "resource": binding.resource,
                    "expected": binding.expected,
                    "current_version": current_version,
                    "reason": "version_mismatch",
                }
            )
            return self._store_decision(binding, receipt)

        # 版本前提成立：由命令处理器纯函数式计算新值。
        current_value = state["value"] if state is not None else None
        try:
            handler = self.registry.handler_for(binding.body)
            new_value = handler.next_value(
                binding.resource, current_value, binding.body
            )
        except CommandNotApplicable as error:
            receipt = self.signer.sign(
                {
                    "outcome": "failed_precondition",
                    "lease": lease,
                    "resource": binding.resource,
                    "expected": binding.expected,
                    "current_version": current_version,
                    "reason": str(error) or "not_applicable",
                }
            )
            return self._store_decision(binding, receipt)

        new_version = binding.expected + 1
        self._resources[binding.resource] = {
            "version": new_version,
            "value": new_value,
        }
        receipt = self.signer.sign(
            {
                "outcome": "committed",
                "lease": lease,
                "resource": binding.resource,
                "expected": binding.expected,
                "version": new_version,
                "value": new_value,
            }
        )
        return self._store_decision(binding, receipt)

    # -- fence / 对账 -------------------------------------------------------

    def fence_lease(self, lease: str) -> dict[str, Any]:
        """原子操作：有结论返回结论；无结论则关闭执行期并签发 fenced。"""
        binding = self._require_lease(lease)
        if lease in self._decisions:
            return self._decisions[lease]
        return self._make_fenced(binding)

    def get_decision(self, lease: str) -> Optional[dict[str, Any]]:
        return self._decisions.get(lease)

    def query_command(self, scope: str, key: str) -> Optional[dict[str, Any]]:
        """按命令身份查权威已知的、最有价值的结论。

        优先返回终局结论（committed/failed_precondition），
        否则返回最近一张 fenced，再否则 None（权威也尚无结论=真不明）。
        """
        leases = self._command_leases.get((scope, key), [])
        latest_fenced: Optional[dict[str, Any]] = None
        for lease in leases:
            decision = self._decisions.get(lease)
            if not decision:
                continue
            if decision["outcome"] in ("committed", "failed_precondition"):
                return decision
            if decision["outcome"] == "fenced":
                latest_fenced = decision
        return latest_fenced

    # -- 演练资料的脚本化权威回执 -------------------------------------------

    def receipt_from_scenario(self, record: dict[str, Any]) -> dict[str, Any]:
        """把 JSONL 中权威给出的记录视为权威自身账本内容，签名并入账。

        这是演练/外部权威消息的适配入口：资料里的 authority 行代表
        “真实来自权威的事实”，因此由本权威签名后交给网关核实接收。
        """
        outcome = record.get("outcome")
        if outcome not in RECEIPT_OUTCOMES:
            raise ValueError(f"未知 authority outcome：{outcome!r}")
        lease = record["lease"]
        binding = self._leases.get(lease)

        fields: dict[str, Any] = {
            "outcome": outcome,
            "lease": lease,
            "resource": record["resource"],
            "expected": record["expected"],
        }
        for optional in ("version", "value", "current_version", "reason"):
            if optional in record:
                fields[optional] = record[optional]
        receipt = self.signer.sign(fields)

        if outcome == "committed":
            version = record["version"]
            value = record["value"]
            # 权威账本以回执为准（脚本化提交事实）。
            self._resources[record["resource"]] = {
                "version": version,
                "value": value,
            }
        if binding is not None and outcome == "fenced":
            binding.closed = True
        if binding is not None:
            self._store_decision(binding, receipt)
        else:
            # 即使本网关没有预登记（例如权威独立重启过），权威仍保存决定。
            self._decisions[lease] = receipt
        return receipt

    # -- 内部 ---------------------------------------------------------------

    def _require_lease(self, lease: str) -> LeaseBinding:
        binding = self._leases.get(lease)
        if binding is None:
            from .models import GatewayError, Code

            raise GatewayError(
                Code.UNKNOWN_LEASE, f"权威不认识 lease：{lease}", details={"lease": lease}
            )
        return binding

    def _make_fenced(self, binding: LeaseBinding) -> dict[str, Any]:
        binding.closed = True
        receipt = self.signer.sign(
            {
                "outcome": "fenced",
                "lease": binding.lease,
                "resource": binding.resource,
                "expected": binding.expected,
                "epoch": binding.epoch,
            }
        )
        self._decisions[binding.lease] = receipt
        return receipt

    def _store_decision(
        self, binding: LeaseBinding, receipt: dict[str, Any]
    ) -> dict[str, Any]:
        outcome = receipt["outcome"]
        if outcome == "fenced":
            binding.closed = True
        self._decisions[binding.lease] = receipt
        return receipt
