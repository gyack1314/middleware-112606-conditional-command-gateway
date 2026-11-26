"""幂等条件命令网关的领域模型、稳定状态码与指纹。

只使用 Python 标准库。所有持久化结构都是 JSON 可序列化的普通字典，
dataclass 只在代码侧提供类型与构造便利。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Optional


# ---------------------------------------------------------------------------
# 命令的对外状态（值班对账三分类 + 接收/过期）
# ---------------------------------------------------------------------------

class CommandStatus:
    #: 身份已建立、语义已钉住，但还没有任何终局结论（可能尚无尝试，
    #: 或旧尝试已被 no_effect / fenced 安全关闭，可以重新发起）。
    RECEIVED = "received"
    #: 存在一个可能已经执行、但没有任何一方给出确证的尝试。
    IN_DOUBT = "in_doubt"
    #: 权威已提交，result 是该键不可更改的原始结果。
    SUCCEEDED = "succeeded"
    #: 权威的条件决定：期望版本不成立（或命令处理器判定不可应用）。
    PRECONDITION_FAILED = "precondition_failed"
    #: 已过保存期，详细结果已缩减为墓碑身份，绝不能再被执行。
    EXPIRED = "expired"


TERMINAL_STATUSES = {
    CommandStatus.SUCCEEDED,
    CommandStatus.PRECONDITION_FAILED,
    CommandStatus.EXPIRED,
}

# 值班对账的三个核心分类
RECONCILE_BUCKETS = (
    CommandStatus.PRECONDITION_FAILED,
    CommandStatus.IN_DOUBT,
    CommandStatus.SUCCEEDED,
)


# ---------------------------------------------------------------------------
# 尝试（一次带 lease 执行资格的派发）状态
# ---------------------------------------------------------------------------

class AttemptState:
    DISPATCHED = "dispatched"   # 已交给节点，尚无回音（超时同样落入不明）
    UNKNOWN = "unknown"         # 节点/超时明确报告结果不明
    PREPARED = "prepared"       # 短暂准备承诺，不等于提交证明
    NO_EFFECT = "no_effect"     # 绑定本次 lease 的“未执行”证明
    FENCED = "fenced"           # 权威已确认未提交并关闭该执行期
    COMMITTED = "committed"                 # 权威回执：已提交
    FAILED_PRECONDITION = "failed_precondition"  # 权威回执：前提不成立


# 仍可能在未来产生执行后果的尝试：没有安全关闭，也没有终局回执。
LIVE_ATTEMPT_STATES = {
    AttemptState.DISPATCHED,
    AttemptState.UNKNOWN,
    AttemptState.PREPARED,
}

# 非终局但已安全关闭、不会再提交的尝试，可以在其后安全发起新尝试。
SAFELY_CLOSED_STATES = {
    AttemptState.NO_EFFECT,
    AttemptState.FENCED,
}

TERMINAL_ATTEMPT_STATES = {
    AttemptState.COMMITTED,
    AttemptState.FAILED_PRECONDITION,
}


# ---------------------------------------------------------------------------
# 稳定机器码与 HTTP 映射
# ---------------------------------------------------------------------------

class Code:
    ACCEPTED = "accepted"
    DUPLICATE_IN_PROGRESS = "duplicate_in_progress"
    IN_DOUBT = "in_doubt"
    RETRY_READY = "retry_ready"
    SUCCEEDED = "succeeded"
    PRECONDITION_FAILED = "precondition_failed"
    IDEMPOTENCY_CONFLICT = "idempotency_conflict"
    RESULT_EXPIRED = "result_expired"
    ATTEMPT_STARTED = "attempt_started"
    ATTEMPT_BLOCKED = "attempt_blocked"
    ATTEMPT_DUPLICATE = "attempt_duplicate"
    FENCE_APPLIED = "fence_applied"
    STALE_MESSAGE_IGNORED = "stale_message_ignored"
    ATTEMPT_UPDATED = "attempt_updated"
    RECEIPT_APPLIED = "receipt_applied"
    RECEIPT_DUPLICATE = "receipt_duplicate"
    STATE_OBSERVED = "state_observed"
    STALE_STATE_IGNORED = "stale_state_ignored"
    STATE_CONFLICT = "state_conflict"
    RESOURCE_CURRENT = "resource_current"
    EXPIRE_REPORT = "expire_report"
    RECONCILE_REPORT = "reconcile_report"
    RESTARTED = "restarted"
    UNKNOWN_KEY = "unknown_key"
    UNKNOWN_LEASE = "unknown_lease"
    INVALID_REQUEST = "invalid_request"
    INVALID_RECEIPT = "invalid_receipt"
    NOT_FOUND = "not_found"


DEFAULT_HTTP_STATUS = {
    Code.ACCEPTED: 202,
    Code.DUPLICATE_IN_PROGRESS: 200,
    Code.IN_DOUBT: 200,
    Code.RETRY_READY: 200,
    Code.SUCCEEDED: 200,
    Code.PRECONDITION_FAILED: 412,
    Code.IDEMPOTENCY_CONFLICT: 409,
    Code.RESULT_EXPIRED: 410,
    Code.ATTEMPT_STARTED: 201,
    Code.ATTEMPT_BLOCKED: 409,
    Code.ATTEMPT_DUPLICATE: 200,
    Code.FENCE_APPLIED: 200,
    Code.STALE_MESSAGE_IGNORED: 200,
    Code.ATTEMPT_UPDATED: 200,
    Code.RECEIPT_APPLIED: 200,
    Code.RECEIPT_DUPLICATE: 200,
    Code.STATE_OBSERVED: 200,
    Code.STALE_STATE_IGNORED: 200,
    Code.STATE_CONFLICT: 409,
    Code.RESOURCE_CURRENT: 200,
    Code.EXPIRE_REPORT: 200,
    Code.RECONCILE_REPORT: 200,
    Code.RESTARTED: 200,
    Code.UNKNOWN_KEY: 404,
    Code.UNKNOWN_LEASE: 404,
    Code.INVALID_REQUEST: 400,
    Code.INVALID_RECEIPT: 422,
    Code.NOT_FOUND: 404,
}


class GatewayError(Exception):
    """接口误用 / 输入不合法 / 引用不存在等“调用方需要修正”的错误。"""

    def __init__(self, code: str, message: str, *, details: Optional[dict] = None):
        super().__init__(message)
        self.code = code
        self.http_status = DEFAULT_HTTP_STATUS.get(code, 400)
        self.message = message
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        body = {
            "ok": False,
            "code": self.code,
            "http_status": self.http_status,
            "message": self.message,
        }
        if self.details:
            body["details"] = self.details
        return body


# ---------------------------------------------------------------------------
# 语义指纹
# ---------------------------------------------------------------------------

def canonical_semantics(resource: str, expected: int, body: Any) -> str:
    """同一幂等键下不允许变化的全部前提与内容。

    覆盖 resource、expected（期望版本/前提）和 body（实际内容）。
    """
    payload = {
        "resource": resource,
        "expected": expected,
        "body": body,
    }
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def fingerprint(resource: str, expected: int, body: Any) -> str:
    digest = hashlib.sha256(canonical_semantics(resource, expected, body).encode("utf-8"))
    return "sha256:" + digest.hexdigest()


# ---------------------------------------------------------------------------
# 结果对象
# ---------------------------------------------------------------------------

@dataclass
class Outcome:
    """所有网关用例的统一返回；正常的业务拒绝（冲突/不明/过期）也是 Outcome。"""

    code: str
    message: str = ""
    ok: bool = True
    command: Optional[dict[str, Any]] = None
    attempt: Optional[dict[str, Any]] = None
    receipt: Optional[dict[str, Any]] = None
    resource: Optional[dict[str, Any]] = None
    report: Optional[dict[str, Any]] = None
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def http_status(self) -> int:
        return DEFAULT_HTTP_STATUS.get(self.code, 200 if self.ok else 400)

    def to_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {
            "ok": self.ok,
            "code": self.code,
            "http_status": self.http_status,
            "message": self.message,
        }
        if self.command is not None:
            body["command"] = self.command
        if self.attempt is not None:
            body["attempt"] = self.attempt
        if self.receipt is not None:
            body["receipt"] = self.receipt
        if self.resource is not None:
            body["resource"] = self.resource
        if self.report is not None:
            body["report"] = self.report
        if self.extra:
            body.update(self.extra)
        return body


# ---------------------------------------------------------------------------
# 记录（持久化单元）
# ---------------------------------------------------------------------------

@dataclass
class AttemptRecord:
    attempt_id: str
    lease: str
    worker: str
    epoch: int
    state: str = AttemptState.DISPATCHED
    created_at: Optional[int] = None
    updated_at: Optional[int] = None
    reports: list[dict[str, Any]] = field(default_factory=list)
    proof: Optional[dict[str, Any]] = None
    receipt: Optional[dict[str, Any]] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "attempt_id": self.attempt_id,
            "lease": self.lease,
            "worker": self.worker,
            "epoch": self.epoch,
            "state": self.state,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "reports": list(self.reports),
            "proof": self.proof,
            "receipt": self.receipt,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "AttemptRecord":
        return cls(
            attempt_id=raw["attempt_id"],
            lease=raw["lease"],
            worker=raw["worker"],
            epoch=raw["epoch"],
            state=raw.get("state", AttemptState.DISPATCHED),
            created_at=raw.get("created_at"),
            updated_at=raw.get("updated_at"),
            reports=list(raw.get("reports", [])),
            proof=raw.get("proof"),
            receipt=raw.get("receipt"),
        )

    def view(self) -> dict[str, Any]:
        """对外/对账视图：保留找到实际尝试所需的全部引用。"""
        return {
            "attempt_id": self.attempt_id,
            "lease": self.lease,
            "worker": self.worker,
            "epoch": self.epoch,
            "state": self.state,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "proof": self.proof,
            "receipt": _receipt_ref(self.receipt),
            "reports": list(self.reports),
        }


def _receipt_ref(receipt: Optional[dict[str, Any]]) -> Optional[dict[str, Any]]:
    if not receipt:
        return None
    ref = {
        "outcome": receipt.get("outcome"),
        "lease": receipt.get("lease"),
        "resource": receipt.get("resource"),
        "expected": receipt.get("expected"),
    }
    if "version" in receipt:
        ref["version"] = receipt["version"]
    if "value" in receipt:
        ref["value"] = receipt["value"]
    if "current_version" in receipt:
        ref["current_version"] = receipt["current_version"]
    return ref


@dataclass
class CommandRecord:
    scope: str
    key: str
    resource: str
    #: 首次接收时钉住的期望版本——“本命令作用的那一版”。
    expected: int
    body: Any
    fingerprint: str
    status: str = CommandStatus.RECEIVED
    created_at: Optional[int] = None
    updated_at: Optional[int] = None
    settled_at: Optional[int] = None
    #: 首次实际提交后的不可变结果：{version, value}。
    result: Optional[dict[str, Any]] = None
    failure: Optional[dict[str, Any]] = None
    canonical_receipt: Optional[dict[str, Any]] = None
    attempts: list[AttemptRecord] = field(default_factory=list)
    #: 首次接收时资源读取模型的当前版本（仅信息用途，不参与提前拒绝）。
    observed_current_at_receipt: Optional[int] = None
    expired_at: Optional[int] = None
    details_purged: bool = False
    #: 缩减后保留的极简审计引用（lease/worker/终态），不含详细结果。
    audit_refs: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "key": self.key,
            "resource": self.resource,
            "expected": self.expected,
            "body": self.body,
            "fingerprint": self.fingerprint,
            "status": self.status,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "settled_at": self.settled_at,
            "result": self.result,
            "failure": self.failure,
            "canonical_receipt": self.canonical_receipt,
            "attempts": [a.to_dict() for a in self.attempts],
            "observed_current_at_receipt": self.observed_current_at_receipt,
            "expired_at": self.expired_at,
            "details_purged": self.details_purged,
            "audit_refs": list(self.audit_refs),
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "CommandRecord":
        return cls(
            scope=raw["scope"],
            key=raw["key"],
            resource=raw["resource"],
            expected=raw["expected"],
            body=raw.get("body"),
            fingerprint=raw["fingerprint"],
            status=raw.get("status", CommandStatus.RECEIVED),
            created_at=raw.get("created_at"),
            updated_at=raw.get("updated_at"),
            settled_at=raw.get("settled_at"),
            result=raw.get("result"),
            failure=raw.get("failure"),
            canonical_receipt=raw.get("canonical_receipt"),
            attempts=[AttemptRecord.from_dict(a) for a in raw.get("attempts", [])],
            observed_current_at_receipt=raw.get("observed_current_at_receipt"),
            expired_at=raw.get("expired_at"),
            details_purged=raw.get("details_purged", False),
            audit_refs=list(raw.get("audit_refs", [])),
        )

    # -- 尝试查询 -----------------------------------------------------------

    def active_blocker(self) -> Optional[AttemptRecord]:
        """返回仍可能执行、阻止重新发起的尝试（取最后一个 live 尝试）。"""
        for attempt in reversed(self.attempts):
            if attempt.state in LIVE_ATTEMPT_STATES:
                return attempt
        return None

    def find_attempt(self, lease: str) -> Optional[AttemptRecord]:
        for attempt in self.attempts:
            if attempt.lease == lease:
                return attempt
        return None

    def view(self, *, include_attempts: bool = True) -> dict[str, Any]:
        """对外的命令身份与已知进度视图。"""
        data: dict[str, Any] = {
            "scope": self.scope,
            "key": self.key,
            "resource": self.resource,
            "target_version": self.expected,
            "expected": self.expected,
            "fingerprint": self.fingerprint,
            "status": self.status,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "settled_at": self.settled_at,
            "observed_current_at_receipt": self.observed_current_at_receipt,
        }
        if not self.details_purged:
            data["body"] = self.body
        else:
            data["body"] = None
            data["details_purged"] = True
            data["expired_at"] = self.expired_at
        if self.result is not None:
            data["result"] = self.result
        if self.failure is not None:
            data["failure"] = self.failure
        if include_attempts:
            data["attempts"] = [a.view() for a in self.attempts]
        elif self.audit_refs:
            data["audit_refs"] = list(self.audit_refs)
        blocker = self.active_blocker()
        if blocker is not None:
            data["blocking_lease"] = blocker.lease
            data["blocking_attempt_id"] = blocker.attempt_id
        return data


@dataclass
class ResourceState:
    name: str
    version: int
    value: Any
    updated_at: Optional[int] = None
    source: str = "state"

    def to_dict(self) -> dict[str, Any]:
        return {
            "resource": self.name,
            "version": self.version,
            "value": self.value,
            "updated_at": self.updated_at,
            "source": self.source,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ResourceState":
        return cls(
            name=raw["resource"],
            version=raw["version"],
            value=raw.get("value"),
            updated_at=raw.get("updated_at"),
            source=raw.get("source", "state"),
        )
