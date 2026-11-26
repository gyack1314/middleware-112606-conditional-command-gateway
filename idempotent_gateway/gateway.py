"""幂等条件命令网关核心。

四条对外实际接口族：

- :meth:`IdempotentGateway.submit` —— 命令提交（首次钉住语义，重发拿回进度）；
- :meth:`IdempotentGateway.start_attempt` / :meth:`worker_report` /
  :meth:`accept_receipt` —— 尝试、节点证明与权威回执；
- :meth:`IdempotentGateway.get_result` / :meth:`get_resource` ——
  按原键查确切结果 / 查资源当前版本；
- :meth:`IdempotentGateway.reconcile` / :meth:`expire` —— 值班对账与保存期。

所有方法都返回 :class:`~idempotent_gateway.models.Outcome`；
引用不存在或输入不合法时抛 :class:`~idempotent_gateway.models.GatewayError`。
"""

from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any, Optional, Union

from .authority import ExecutionAuthority, ReceiptSigner
from .commands import CommandRegistry, CommandValidationError
from .models import (
    AttemptRecord,
    AttemptState,
    Code,
    CommandRecord,
    CommandStatus,
    DEFAULT_HTTP_STATUS,  # noqa: F401  (保留给外部映射查询)
    GatewayError,
    LIVE_ATTEMPT_STATES,
    Outcome,
    ResourceState,
    fingerprint,
)
from .store import MemoryStore, JsonFileStore


class IdempotentGateway:
    def __init__(
        self,
        store: "Optional[Union[str, Path, Any]]" = None,
        *,
        authority: Optional[ExecutionAuthority] = None,
        registry: Optional[CommandRegistry] = None,
        secret: "str | bytes" = "drill-authority-secret",
        result_retention_seconds: Optional[int] = None,
    ) -> None:
        if store is None:
            self.store: Any = MemoryStore()
        elif isinstance(store, (str, Path)):
            self.store = JsonFileStore(store)
        else:
            self.store = store

        self.registry = registry or CommandRegistry()
        self.authority = authority or ExecutionAuthority(
            signer=ReceiptSigner(secret), registry=self.registry
        )
        self.result_retention_seconds = result_retention_seconds
        self._lock = threading.RLock()
        self.snapshot: dict[str, Any] = self.store.load()

    # =======================================================================
    # 1) 命令提交
    # =======================================================================

    def submit(
        self,
        scope: str,
        key: str,
        resource: str,
        expected: int,
        body: Any,
        *,
        at: Optional[int] = None,
    ) -> Outcome:
        now = self._normal_time(at)
        self._validate_command(scope, key, resource, expected, body)
        fp = fingerprint(resource, expected, body)

        with self._lock:
            scopes = self.snapshot["commands"].setdefault(scope, {})
            raw = scopes.get(key)

            if raw is None:
                # 内容不合法直接 400，不建立幂等身份。
                try:
                    self.registry.validate_body(body)
                except CommandValidationError as error:
                    raise GatewayError(Code.INVALID_REQUEST, str(error)) from error

                current = self.snapshot["resources"].get(resource)
                record = CommandRecord(
                    scope=scope,
                    key=key,
                    resource=resource,
                    expected=expected,
                    body=body,
                    fingerprint=fp,
                    status=CommandStatus.RECEIVED,
                    created_at=now,
                    updated_at=now,
                    observed_current_at_receipt=(
                        current["version"] if current else None
                    ),
                )
                scopes[key] = record.to_dict()
                self._save()
                return Outcome(
                    code=Code.ACCEPTED,
                    message=(
                        f"已接收，幂等身份 ({scope},{key}) 钉住作用于 "
                        f"{resource} 的第 {expected} 版"
                    ),
                    command=record.view(),
                )

            record = CommandRecord.from_dict(raw)

            # 相同键但语义（资源/期望版本/内容）不同 —— 永远报告冲突，不执行。
            if record.fingerprint != fp:
                return self._conflict_outcome(record, resource, expected, body)

            # 相同语义：先尝试吸收权威可能已知但未送达的结论。
            adopted = self._poll_authority(record)
            self._write_record(record)
            # 若吸收了权威先行结论，必须在向客户确认前持久化；
            # 无吸收时重写一次快照也是幂等无害的。
            self._save()

            if record.status == CommandStatus.EXPIRED:
                return Outcome(
                    code=Code.RESULT_EXPIRED,
                    ok=False,
                    message=(
                        "该幂等键的已结清结果已过保存期并缩减为身份墓碑；"
                        "不会重新执行，请使用新键与新的期望版本重新提交"
                    ),
                    command=record.view(),
                    extra={"adopted": adopted},
                )

            return self._progress_outcome(record, duplicate=True, adopted=adopted)

    # =======================================================================
    # 2) 尝试派发、节点证明、权威回执
    # =======================================================================

    def start_attempt(
        self,
        scope: str,
        key: str,
        worker: str,
        lease: str,
        *,
        at: Optional[int] = None,
    ) -> Outcome:
        now = self._normal_time(at)
        if not isinstance(worker, str) or not worker:
            raise GatewayError(Code.INVALID_REQUEST, "worker 必须是非空字符串")
        if not isinstance(lease, str) or not lease:
            raise GatewayError(Code.INVALID_REQUEST, "lease 必须是非空字符串")

        with self._lock:
            record = self._require_command(scope, key)

            if record.status == CommandStatus.EXPIRED:
                return Outcome(
                    Code.RESULT_EXPIRED,
                    ok=False,
                    message="幂等身份已过期为墓碑，不能再发起尝试；请使用新键",
                    command=record.view(),
                )

            # 终局已定时，派发请求幂等返回已知结论，绝不新增尝试。
            settled = self._terminal_outcome_if_any(record)
            if settled is not None:
                settled.message = "命令已有权威终局，派发请求不产生新尝试"
                return settled

            # lease 全局唯一索引
            lease_ref = self.snapshot["leases"].get(lease)
            if lease_ref is not None:
                if (
                    lease_ref["scope"] == scope
                    and lease_ref["key"] == key
                ):
                    existing = record.find_attempt(lease)
                    return Outcome(
                        Code.ATTEMPT_DUPLICATE,
                        message="同一 lease 的派发重复到达，返回已登记尝试",
                        attempt=existing.view() if existing else None,
                        command=record.view(),
                    )
                raise GatewayError(
                    Code.IDEMPOTENCY_CONFLICT,
                    f"lease {lease} 已绑定到另一条命令",
                    details={"lease": lease, "bound": lease_ref},
                )

            # 关键安全闸：存在未被 no_effect / fenced 证明关闭的尝试时，
            # 超时/不明绝不允许换节点重发成第二次执行。
            blocker = record.active_blocker()
            if blocker is not None:
                return Outcome(
                    Code.ATTEMPT_BLOCKED,
                    ok=False,
                    message=(
                        f"尝试 {blocker.lease}（节点 {blocker.worker}，"
                        f"状态 {blocker.state}）尚无未执行证明或权威 fence；"
                        "不能证明它没有执行，禁止重新发起"
                    ),
                    command=record.view(),
                    attempt=blocker.view(),
                    extra={
                        "blocking_lease": blocker.lease,
                        "acceptable_proofs": [
                            "绑定该 lease 的 worker no_effect 证明",
                            "权威对该 lease 的 fenced 回执（确认未提交并关闭执行期）",
                            "权威对该 lease 的 committed/failed_precondition 回执",
                        ],
                    },
                )

            self.snapshot["seq"] += 1
            attempt_id = f"att-{self.snapshot['seq']}"
            epoch = len(record.attempts) + 1
            attempt = AttemptRecord(
                attempt_id=attempt_id,
                lease=lease,
                worker=worker,
                epoch=epoch,
                state=AttemptState.DISPATCHED,
                created_at=now,
                updated_at=now,
            )
            record.attempts.append(attempt)
            record.status = CommandStatus.IN_DOUBT
            record.updated_at = now

            self.snapshot["leases"][lease] = {
                "scope": scope,
                "key": key,
                "attempt_id": attempt_id,
            }
            # 在共享执行权威处登记执行期与条件语义。
            self.authority.register_lease(
                lease=lease,
                scope=scope,
                key=key,
                resource=record.resource,
                expected=record.expected,
                epoch=epoch,
                worker=worker,
                body=record.body,
            )

            self._write_record(record)
            self._save()
            return Outcome(
                Code.ATTEMPT_STARTED,
                message=f"第 {epoch} 次执行资格 {lease} 已派给节点 {worker}",
                attempt=attempt.view(),
                command=record.view(),
            )

    def worker_report(
        self,
        lease: str,
        outcome: str,
        *,
        at: Optional[int] = None,
        **details: Any,
    ) -> Outcome:
        now = self._normal_time(at)
        if outcome not in ("prepared", "unknown", "no_effect"):
            raise GatewayError(
                Code.INVALID_REQUEST,
                "worker outcome 只能是 prepared / unknown / no_effect",
                details={"outcome": outcome},
            )

        with self._lock:
            record, attempt = self._require_lease(lease)

            # 先吸收权威可能已经作出的决定（防止权威先行、回执迟到）。
            self._poll_authority(record, only_lease=lease)
            attempt = record.find_attempt(lease) or attempt

            report_row = {"outcome": outcome, "at": now, "details": details or {}}

            # 已被安全关闭/终局的尝试，迟到的节点消息不能让状态倒退或覆盖。
            if (
                attempt.state in TERMINAL_OR_CLOSED
                or attempt.state == AttemptState.FENCED
            ):
                report_row["ignored"] = True
                report_row["reason"] = f"attempt 已处于 {attempt.state}，迟到消息被忽略"
                attempt.reports.append(report_row)
                self._write_record(record)
                self._save()
                return Outcome(
                    Code.STALE_MESSAGE_IGNORED,
                    message=report_row["reason"],
                    attempt=attempt.view(),
                    command=record.view(),
                    extra={"ignored_report": report_row},
                )

            if outcome == "no_effect":
                # lease 定位本身就把证明绑定到了“本次执行”。
                attempt.state = AttemptState.NO_EFFECT
                attempt.proof = {
                    "type": "worker_no_effect",
                    "lease": lease,
                    "epoch": attempt.epoch,
                    "worker": attempt.worker,
                    "at": now,
                    **details,
                }
                message = "收到绑定本次执行的未执行证明，可以安全重新发起"
            elif outcome == "prepared":
                attempt.state = AttemptState.PREPARED
                message = "仅为短暂准备承诺；在权威条件提交回执前不得向客户确认成功"
            else:
                attempt.state = AttemptState.UNKNOWN
                message = "结果不明：超时/unknown 不能证明节点未执行，保持在不明分类"

            attempt.updated_at = now
            attempt.reports.append(report_row)
            self._refresh_open_status(record)
            record.updated_at = now
            self._write_record(record)
            self._save()
            return Outcome(
                Code.ATTEMPT_UPDATED,
                message=message,
                attempt=attempt.view(),
                command=record.view(),
            )

    def accept_receipt(
        self, receipt: dict[str, Any], *, at: Optional[int] = None
    ) -> Outcome:
        now = self._normal_time(at)
        if not isinstance(receipt, dict):
            raise GatewayError(Code.INVALID_RECEIPT, "回执必须是 JSON 对象")
        if not self.authority.verify(receipt):
            raise GatewayError(
                Code.INVALID_RECEIPT, "回执签名无法由共享权威密钥核实，拒绝接受"
            )
        outcome_name = receipt.get("outcome")
        lease = receipt.get("lease")
        if outcome_name not in ("committed", "failed_precondition", "fenced"):
            raise GatewayError(Code.INVALID_RECEIPT, "回执 outcome 非法")
        if not isinstance(lease, str):
            raise GatewayError(Code.INVALID_RECEIPT, "回执缺少 lease")

        with self._lock:
            located = self._find_by_lease(lease)
            if located is None:
                raise GatewayError(
                    Code.UNKNOWN_LEASE,
                    f"回执引用了未知 lease：{lease}",
                    details={"lease": lease},
                )
            record, attempt = located

            # 绑定校验：权威回执必须对应本键首次钉住的资源与期望版本。
            if (
                receipt.get("resource") != record.resource
                or receipt.get("expected") != record.expected
            ):
                raise GatewayError(
                    Code.INVALID_RECEIPT,
                    "回执的 resource/expected 与幂等身份钉住的语义不一致",
                    details={
                        "stored": {
                            "resource": record.resource,
                            "expected": record.expected,
                        },
                        "receipt": {
                            "resource": receipt.get("resource"),
                            "expected": receipt.get("expected"),
                        },
                    },
                )

            # 同一回执重复投递：幂等返回，不产生任何新效果。
            if (
                attempt.receipt is not None
                and attempt.receipt.get("sig") == receipt.get("sig")
            ):
                return Outcome(
                    Code.RECEIPT_DUPLICATE,
                    message="同一权威回执重复到达，返回已知结论",
                    receipt=receipt,
                    attempt=attempt.view(),
                    command=record.view(),
                )

            # 权威决定不可自相矛盾。
            if attempt.receipt is not None:
                raise GatewayError(
                    Code.INVALID_RECEIPT,
                    "同一 lease 已存在不同的权威决定，拒绝相互冲突的回执",
                    details={"first": attempt.receipt, "again": receipt},
                )

            adopted = self._apply_receipt(record, attempt, receipt, now)
            record.updated_at = now
            self._write_record(record)
            self._save()

            if outcome_name == "committed":
                return Outcome(
                    Code.SUCCEEDED,
                    message=(
                        f"权威条件提交证明：{record.resource} 已到第 "
                        f"{receipt.get('version')} 版；该结果永久绑定原幂等键"
                    ),
                    receipt=receipt,
                    attempt=attempt.view(),
                    command=record.view(),
                    extra={"adopted": adopted},
                )
            if outcome_name == "failed_precondition":
                return Outcome(
                    Code.PRECONDITION_FAILED,
                    ok=False,
                    message="权威条件决定：期望版本前提不成立，原键结算为 precondition_failed",
                    receipt=receipt,
                    attempt=attempt.view(),
                    command=record.view(),
                    extra={"adopted": adopted},
                )
            return Outcome(
                Code.FENCE_APPLIED,
                message="权威已确认原命令未提交并关闭该执行期，可以用新 lease 重新发起",
                receipt=receipt,
                attempt=attempt.view(),
                command=record.view(),
                extra={"adopted": adopted},
            )

    # =======================================================================
    # 3) 资源事实与读取
    # =======================================================================

    def observe_state(
        self,
        resource: str,
        version: int,
        value: Any,
        *,
        at: Optional[int] = None,
        source: str = "state",
    ) -> Outcome:
        now = self._normal_time(at)
        if not isinstance(resource, str) or not resource:
            raise GatewayError(Code.INVALID_REQUEST, "resource 必须是非空字符串")
        if not isinstance(version, int) or isinstance(version, bool) or version < 0:
            raise GatewayError(Code.INVALID_REQUEST, "version 必须是非负整数")

        with self._lock:
            # 先作为“其他已确认写入事实”通知共享权威。
            authority_result = self.authority.observe_confirmed_write(
                resource, version, value
            )
            current = self.snapshot["resources"].get(resource)

            if current is not None and version < current["version"]:
                return Outcome(
                    Code.STALE_STATE_IGNORED,
                    message=(
                        f"迟到的状态事实 v{version} 旧于当前 v{current['version']}，忽略"
                    ),
                    resource=ResourceState.from_dict(current).to_dict(),
                    extra={"authority": authority_result},
                )
            if (
                current is not None
                and version == current["version"]
                and current.get("value") != value
            ):
                raise GatewayError(
                    Code.STATE_CONFLICT,
                    f"资源 {resource} 第 {version} 版出现两个不同的已确认值",
                    details={"current": current, "incoming_value": value},
                )

            state = ResourceState(
                name=resource, version=version, value=value, updated_at=now, source=source
            )
            self.snapshot["resources"][resource] = state.to_dict()
            self._save()
            return Outcome(
                Code.STATE_OBSERVED,
                message=f"资源 {resource} 当前确认版本 v{version}",
                resource=state.to_dict(),
            )

    def get_resource(self, resource: str) -> Outcome:
        if not isinstance(resource, str) or not resource:
            raise GatewayError(Code.INVALID_REQUEST, "resource 必须是非空字符串")
        with self._lock:
            raw = self.snapshot["resources"].get(resource)
            if raw is None:
                raise GatewayError(
                    Code.NOT_FOUND,
                    f"尚不知道资源 {resource} 的任何已确认版本",
                    details={"resource": resource},
                )
            return Outcome(
                Code.RESOURCE_CURRENT,
                message=f"资源 {resource} 当前版本 v{raw['version']}",
                resource=ResourceState.from_dict(raw).to_dict(),
            )

    # =======================================================================
    # 4) 按原键查询 / 权威对账
    # =======================================================================

    def get_result(self, scope: str, key: str) -> Outcome:
        with self._lock:
            record = self._require_command(scope, key)
            adopted = self._poll_authority(record)
            if adopted:
                self._write_record(record)
                self._save()

            if record.status == CommandStatus.EXPIRED:
                return Outcome(
                    Code.RESULT_EXPIRED,
                    ok=False,
                    message="原键身份仍在，但确切结果已过保存期被缩减；不会重新执行",
                    command=record.view(),
                    extra={"adopted": adopted},
                )
            return self._progress_outcome(record, duplicate=False, adopted=adopted)

    def reconcile_key(
        self, scope: str, key: str, *, at: Optional[int] = None
    ) -> Outcome:
        with self._lock:
            record = self._require_command(scope, key)
            adopted = self._poll_authority(record, at=at)
            if adopted:
                self._write_record(record)
                self._save()
            if record.status == CommandStatus.EXPIRED:
                return Outcome(
                    Code.RESULT_EXPIRED,
                    ok=False,
                    command=record.view(),
                    extra={"adopted": adopted},
                )
            outcome = self._progress_outcome(record, duplicate=True, adopted=adopted)
            outcome.extra["reconciled"] = True
            return outcome

    def reconcile(self) -> Outcome:
        """值班对账：成功 / 前提不成立 / 尚不明，各自带得到实际尝试的引用。"""
        with self._lock:
            succeeded: list[dict[str, Any]] = []
            failed: list[dict[str, Any]] = []
            in_doubt: list[dict[str, Any]] = []
            pending: list[dict[str, Any]] = []
            expired: list[dict[str, Any]] = []

            for scope, scopes in self.snapshot["commands"].items():
                for key, raw in scopes.items():
                    record = CommandRecord.from_dict(raw)
                    entry = record.view()
                    entry["identity"] = {"scope": scope, "key": key}
                    if record.status == CommandStatus.SUCCEEDED:
                        succeeded.append(entry)
                    elif record.status == CommandStatus.PRECONDITION_FAILED:
                        failed.append(entry)
                    elif record.status == CommandStatus.IN_DOUBT:
                        in_doubt.append(entry)
                    elif record.status == CommandStatus.EXPIRED:
                        expired.append(
                            {
                                "identity": {"scope": scope, "key": key},
                                "status": record.status,
                                "expired_at": record.expired_at,
                                "audit_refs": list(record.audit_refs),
                            }
                        )
                    else:
                        pending.append(entry)

            report = {
                "succeeded": succeeded,
                "precondition_failed": failed,
                "in_doubt": in_doubt,
                "pending": pending,
                "expired": expired,
                "counts": {
                    "succeeded": len(succeeded),
                    "precondition_failed": len(failed),
                    "in_doubt": len(in_doubt),
                    "pending": len(pending),
                    "expired": len(expired),
                    "total_identities": len(succeeded)
                    + len(failed)
                    + len(in_doubt)
                    + len(pending)
                    + len(expired),
                },
                "guidance": {
                    "in_doubt": (
                        "用条目里的 lease/worker 找到实际尝试；可向权威轮询，"
                        "或取得绑定 lease 的 no_effect / fenced 证明后再换节点"
                    ),
                    "precondition_failed": "前提已被其他写入改变；调用方应以新键+新期望版本提交",
                    "succeeded": "原键永久返回该提交版本与结果，后续资源新写不影响此记录",
                },
            }
            return Outcome(Code.RECONCILE_REPORT, report=report, message="对账报告")

    def find_attempt(self, lease: str) -> tuple[CommandRecord, AttemptRecord]:
        with self._lock:
            return self._require_lease(lease)

    # =======================================================================
    # 5) 保存期 / 过期缩减
    # =======================================================================

    def expire(
        self,
        expires_before: Optional[int] = None,
        *,
        now: Optional[int] = None,
        at: Optional[int] = None,
    ) -> Outcome:
        reference = now if now is not None else at
        if expires_before is None:
            if self.result_retention_seconds is None or reference is None:
                raise GatewayError(
                    Code.INVALID_REQUEST,
                    "必须显式提供 expires_before，或配置 result_retention_seconds "
                    "并给出 now/at",
                )
            # 整数秒点下，让 settled_at <= reference - ttl 的记录满足 < cutoff。
            expires_before = reference - self.result_retention_seconds + 1

        with self._lock:
            purged: list[dict[str, Any]] = []
            retained_doubt: list[dict[str, Any]] = []
            skipped_unsettled: list[dict[str, Any]] = []
            retained_period: list[dict[str, Any]] = []

            for scope, scopes in self.snapshot["commands"].items():
                for key, raw in list(scopes.items()):
                    record = CommandRecord.from_dict(raw)
                    identity = {"scope": scope, "key": key}

                    if record.status == CommandStatus.EXPIRED:
                        continue

                    if record.status in (
                        CommandStatus.SUCCEEDED,
                        CommandStatus.PRECONDITION_FAILED,
                    ):
                        assert record.settled_at is not None
                        # 仍可能有未明尝试时，绝不清除身份/详情。
                        if record.active_blocker() is not None:
                            retained_doubt.append(
                                {
                                    "identity": identity,
                                    "reason": "settled 记录仍带未关闭的 live 尝试",
                                    "blocking_lease": record.active_blocker().lease,  # type: ignore[union-attr]
                                }
                            )
                            continue
                        if record.settled_at >= expires_before:
                            retained_period.append(
                                {
                                    "identity": identity,
                                    "settled_at": record.settled_at,
                                }
                            )
                            continue

                        audit_refs = [
                            {
                                "attempt_id": a.attempt_id,
                                "lease": a.lease,
                                "worker": a.worker,
                                "epoch": a.epoch,
                                "state": a.state,
                                "receipt": (
                                    {
                                        "outcome": a.receipt.get("outcome"),
                                        "version": a.receipt.get("version"),
                                    }
                                    if a.receipt
                                    else None
                                ),
                            }
                            for a in record.attempts
                        ]
                        record.audit_refs = audit_refs
                        record.body = None
                        record.result = None
                        record.failure = None
                        record.canonical_receipt = None
                        record.attempts = []
                        record.status = CommandStatus.EXPIRED
                        record.details_purged = True
                        record.expired_at = reference
                        scopes[key] = record.to_dict()
                        purged.append(
                            {
                                "identity": identity,
                                "settled_at": record.settled_at,
                                "expired_at": record.expired_at,
                                "audit_refs": audit_refs,
                            }
                        )
                        continue

                    # received / in_doubt：未结清，不属于“已结清结果缩减”。
                    blocker = record.active_blocker()
                    if blocker is not None:
                        retained_doubt.append(
                            {
                                "identity": identity,
                                "status": record.status,
                                "blocking_lease": blocker.lease,
                                "worker": blocker.worker,
                                "attempt_state": blocker.state,
                                "reason": "仍可能存在未明执行，身份必须保留且不得过期成可重发",
                            }
                        )
                    else:
                        skipped_unsettled.append(
                            {"identity": identity, "status": record.status}
                        )

            self._save()
            report = {
                "expires_before": expires_before,
                "expired": purged,
                "retained_in_doubt": retained_doubt,
                "skipped_unsettled": skipped_unsettled,
                "retained_within_period": retained_period,
                "counts": {
                    "expired": len(purged),
                    "retained_in_doubt": len(retained_doubt),
                    "skipped_unsettled": len(skipped_unsettled),
                    "retained_within_period": len(retained_period),
                },
            }
            return Outcome(Code.EXPIRE_REPORT, report=report, message="保存期缩减完成")

    # =======================================================================
    # 内部工具
    # =======================================================================

    def _poll_authority(
        self,
        record: CommandRecord,
        *,
        only_lease: Optional[str] = None,
        at: Optional[int] = None,
    ) -> list[dict[str, str]]:
        """把权威已知但网关尚未处理的决定吸收进记录。返回吸收清单。"""
        adopted: list[dict[str, str]] = []
        candidates = record.attempts
        for attempt in candidates:
            if only_lease is not None and attempt.lease != only_lease:
                continue
            if attempt.receipt is not None:
                continue
            decision = self.authority.get_decision(attempt.lease)
            if decision and self.authority.verify(decision):
                self._apply_receipt(record, attempt, decision, at)
                adopted.append({"lease": attempt.lease, "outcome": decision["outcome"]})

        # 命令级兜底（权威可能先按 (scope,key) 看到结论）。
        if only_lease is None and record.status not in (
            CommandStatus.SUCCEEDED,
            CommandStatus.PRECONDITION_FAILED,
        ):
            decision = self.authority.query_command(record.scope, record.key)
            if decision and self.authority.verify(decision):
                located = record.find_attempt(decision["lease"])
                if located is not None and located.receipt is None:
                    self._apply_receipt(record, located, decision, at)
                    adopted.append(
                        {"lease": decision["lease"], "outcome": decision["outcome"]}
                    )
        if adopted:
            self._refresh_open_status(record)
            if at is not None:
                record.updated_at = at
        return adopted

    def _apply_receipt(
        self,
        record: CommandRecord,
        attempt: AttemptRecord,
        receipt: dict[str, Any],
        at: Optional[int],
    ) -> list[dict[str, str]]:
        outcome_name = receipt["outcome"]
        attempt.receipt = receipt
        attempt.updated_at = at

        if outcome_name == "committed":
            attempt.state = AttemptState.COMMITTED
            record.status = CommandStatus.SUCCEEDED
            record.settled_at = at if at is not None else record.updated_at
            record.result = {
                "version": receipt["version"],
                "value": receipt["value"],
                "lease": attempt.lease,
                "worker": attempt.worker,
                "attempt_id": attempt.attempt_id,
            }
            record.canonical_receipt = receipt
            # 资源读模型严格单调前进；迟到/同版/回放的提交不能覆盖当前版本。
            version = receipt["version"]
            current = self.snapshot["resources"].get(record.resource)
            if current is None or version > current["version"]:
                state = ResourceState(
                    name=record.resource,
                    version=version,
                    value=receipt["value"],
                    updated_at=at,
                    source="authority_receipt",
                )
                self.snapshot["resources"][record.resource] = state.to_dict()
            return [{"lease": attempt.lease, "outcome": outcome_name}]

        if outcome_name == "failed_precondition":
            attempt.state = AttemptState.FAILED_PRECONDITION
            record.status = CommandStatus.PRECONDITION_FAILED
            record.settled_at = at if at is not None else record.updated_at
            record.failure = {
                "expected": receipt.get("expected", record.expected),
                "current_version": receipt.get("current_version"),
                "reason": receipt.get("reason", "version_mismatch"),
                "lease": attempt.lease,
                "worker": attempt.worker,
            }
            record.canonical_receipt = receipt
            return [{"lease": attempt.lease, "outcome": outcome_name}]

        # fenced
        attempt.state = AttemptState.FENCED
        self._refresh_open_status(record)
        return [{"lease": attempt.lease, "outcome": outcome_name}]

    def _refresh_open_status(self, record: CommandRecord) -> None:
        if record.status in (
            CommandStatus.SUCCEEDED,
            CommandStatus.PRECONDITION_FAILED,
            CommandStatus.EXPIRED,
        ):
            return
        record.status = (
            CommandStatus.IN_DOUBT
            if record.active_blocker() is not None
            else CommandStatus.RECEIVED
        )
        record.updated_at = record.updated_at

    def _terminal_outcome_if_any(self, record: CommandRecord) -> Optional[Outcome]:
        if record.status == CommandStatus.SUCCEEDED:
            return Outcome(Code.SUCCEEDED, command=record.view())
        if record.status == CommandStatus.PRECONDITION_FAILED:
            return Outcome(
                Code.PRECONDITION_FAILED, ok=False, command=record.view()
            )
        return None

    def _progress_outcome(
        self, record: CommandRecord, *, duplicate: bool, adopted: list
    ) -> Outcome:
        extra: dict[str, Any] = {"duplicate": duplicate}
        if adopted:
            extra["adopted"] = adopted
        if record.status == CommandStatus.SUCCEEDED:
            return Outcome(
                Code.SUCCEEDED,
                message="返回原键绑定的已提交版本与结果（不会再次执行）",
                command=record.view(),
                receipt=record.canonical_receipt,
                extra=extra,
            )
        if record.status == CommandStatus.PRECONDITION_FAILED:
            return Outcome(
                Code.PRECONDITION_FAILED,
                ok=False,
                message="该键已结算为前提不成立；请用新键与新期望版本重新提交",
                command=record.view(),
                receipt=record.canonical_receipt,
                extra=extra,
            )
        blocker = record.active_blocker()
        if record.status == CommandStatus.IN_DOUBT or blocker is not None:
            return Outcome(
                Code.IN_DOUBT,
                message=(
                    "已知进度：存在尚不明的实际尝试 "
                    f"{blocker.lease if blocker else '?'}；"
                    "重发不会制造新写入，可对账权威或等待安全关闭证明"
                ),
                command=record.view(),
                attempt=blocker.view() if blocker else None,
                extra=extra,
            )
        return Outcome(
            Code.RETRY_READY,
            message=(
                "相同语义的命令已接收且没有未关闭尝试；"
                "可以登记新的 attempt/lease（仍不会因重发本身重复执行）"
            ),
            command=record.view(),
            extra=extra,
        )

    def _conflict_outcome(
        self,
        record: CommandRecord,
        resource: str,
        expected: int,
        body: Any,
    ) -> Outcome:
        return Outcome(
            Code.IDEMPOTENCY_CONFLICT,
            ok=False,
            message=(
                "幂等键已绑定不同的资源/期望版本/内容；"
                "相同键换语义必须报告冲突，禁止覆盖原命令"
            ),
            command=record.view(),
            extra={
                "stored_semantics": {
                    "resource": record.resource,
                    "expected": record.expected,
                    "body": None if record.details_purged else record.body,
                    "fingerprint": record.fingerprint,
                },
                "incoming_semantics": {
                    "resource": resource,
                    "expected": expected,
                    "body": body,
                },
            },
        )

    # -- 存取/校验 ----------------------------------------------------------

    def _require_command(self, scope: str, key: str) -> CommandRecord:
        scopes = self.snapshot["commands"].get(scope)
        raw = scopes.get(key) if scopes else None
        if raw is None:
            raise GatewayError(
                Code.UNKNOWN_KEY,
                f"未见过幂等身份 ({scope},{key})；查询不会把旧键静默当成新命令执行",
                details={"scope": scope, "key": key},
            )
        return CommandRecord.from_dict(raw)

    def _find_by_lease(
        self, lease: str
    ) -> Optional[tuple[CommandRecord, AttemptRecord]]:
        ref = self.snapshot["leases"].get(lease)
        if ref is None:
            return None
        scopes = self.snapshot["commands"].get(ref["scope"], {})
        raw = scopes.get(ref["key"])
        if raw is None:
            return None
        record = CommandRecord.from_dict(raw)
        attempt = record.find_attempt(lease)
        if attempt is None:
            return None
        return record, attempt

    def _require_lease(
        self, lease: str
    ) -> tuple[CommandRecord, AttemptRecord]:
        located = self._find_by_lease(lease)
        if located is None:
            raise GatewayError(
                Code.UNKNOWN_LEASE,
                f"未知 lease：{lease}（证明/回执必须绑定一次真实尝试）",
                details={"lease": lease},
            )
        return located

    def _write_record(self, record: CommandRecord) -> None:
        self.snapshot["commands"].setdefault(record.scope, {})[record.key] = (
            record.to_dict()
        )

    def _save(self) -> None:
        self.store.save(self.snapshot)

    @staticmethod
    def _normal_time(at: Optional[int]) -> int:
        if at is None:
            return int(time.time())
        if not isinstance(at, int) or isinstance(at, bool) or at < 0:
            raise GatewayError(Code.INVALID_REQUEST, "at 必须是非负整数秒点")
        return at

    @staticmethod
    def _validate_command(
        scope: Any, key: Any, resource: Any, expected: Any, body: Any
    ) -> None:
        for name, value in (("scope", scope), ("key", key), ("resource", resource)):
            if not isinstance(value, str) or not value:
                raise GatewayError(
                    Code.INVALID_REQUEST, f"{name} 必须是非空字符串"
                )
        if not isinstance(expected, int) or isinstance(expected, bool) or expected < 0:
            raise GatewayError(
                Code.INVALID_REQUEST, "expected 必须是非负整数（最后读到的版本）"
            )
        try:
            fingerprint(resource, expected, body)
        except (TypeError, ValueError) as error:
            raise GatewayError(
                Code.INVALID_REQUEST, "body 必须是 JSON 可序列化内容"
            ) from error


# 尝试的终局/安全关闭状态集合，worker 迟到消息不得使其倒退。
TERMINAL_OR_CLOSED = {
    AttemptState.NO_EFFECT,
    AttemptState.FENCED,
    AttemptState.COMMITTED,
    AttemptState.FAILED_PRECONDITION,
}
