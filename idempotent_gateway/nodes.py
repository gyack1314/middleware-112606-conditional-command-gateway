"""可复用的仿真处理节点与“安全重试直到终局”执行器。

新的合成命令只需在 :class:`~idempotent_gateway.commands.CommandRegistry`
注册；新的节点行为可通过 :class:`NodeScript` 或继承
:class:`SimulatedNode` 接入。执行器严格遵守网关不变量：

- 重发先查原键/权威，绝不直接新写；
- 有 live 尝试时先向权威要结论或 fence，拿到安全证明后才换新 lease；
- 只有权威 committed/failed_precondition 回执才算终局。
"""

from __future__ import annotations

import itertools
import random
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .authority import ExecutionAuthority, LeaseFencedError
from .gateway import IdempotentGateway
from .models import Code, Outcome
from .store import MemoryStore


# 脚本里可选用的“首声”节点表现
REPORT_UNKNOWN = "unknown"
REPORT_PREPARED = "prepared"
REPORT_NO_EFFECT = "no_effect"


@dataclass
class NodeScript:
    """一次尝试内节点如何行动的确定性脚本。"""

    name: str = "default"
    first_report: Optional[str] = None
    authority_prepare: bool = False
    commit: bool = False
    deliver_receipt: bool = True
    #: 提交前由“另一个独立写入”推进资源：(version, value)
    race_write: Optional[tuple[int, Any]] = None
    tags: dict[str, Any] = field(default_factory=dict)


# 常用脚本集合（混沌仿真从中随机抽取）
CHAOS_SCRIPTS = [
    NodeScript(name="crash_no_effect", first_report=REPORT_NO_EFFECT),
    NodeScript(name="timeout_unknown", first_report=REPORT_UNKNOWN),
    NodeScript(
        name="prepare_then_go_silent",
        first_report=REPORT_PREPARED,
        authority_prepare=True,
    ),
    NodeScript(
        name="happy_prepare_commit",
        first_report=REPORT_PREPARED,
        authority_prepare=True,
        commit=True,
        deliver_receipt=True,
    ),
    NodeScript(
        name="commit_but_lose_receipt",
        first_report=REPORT_UNKNOWN,
        commit=True,
        deliver_receipt=False,
    ),
    NodeScript(
        name="direct_commit_reply_ok",
        commit=True,
        deliver_receipt=True,
    ),
]


class SimulatedNode:
    """能为若干资源兑现命令的仿真处理节点。"""

    def __init__(
        self,
        node_id: str,
        gateway: IdempotentGateway,
        authority: ExecutionAuthority,
        *,
        serves: Optional[set[str]] = None,
    ) -> None:
        self.id = node_id
        self.gateway = gateway
        self.authority = authority
        self.serves = serves  # None 表示可为所有资源兑现
        self.actions: list[dict[str, Any]] = []

    def can_serve(self, resource: str) -> bool:
        return self.serves is None or resource in self.serves

    def _record(self, action: str, **detail: Any) -> None:
        self.actions.append({"node": self.id, "action": action, **detail})

    def worker_report(self, lease: str, outcome: str, at: int) -> Outcome:
        self._record("worker_report", lease=lease, outcome=outcome)
        return self.gateway.worker_report(lease, outcome, at=at)

    def send_prepared_late(self, lease: str, at: int) -> Outcome:
        """fence 之后迟到的准备承诺。"""
        self._record("late_prepared", lease=lease)
        return self.gateway.worker_report(lease, "prepared", at=at)

    def authority_commit(self, lease: str) -> dict[str, Any]:
        self._record("authority_commit_request", lease=lease)
        return self.authority.conditional_commit(lease)

    def commit_and_deliver(
        self, lease: str, at: int, *, deliver: bool = True
    ) -> dict[str, Any]:
        try:
            receipt = self.authority_commit(lease)
        except LeaseFencedError as fenced:
            # 权威在提交瞬间判定该执行期已关闭：把 fenced 证明交回网关。
            self._record("commit_rejected_fenced", lease=lease)
            outcome = self.gateway.accept_receipt(fenced.receipt, at=at)
            return fenced.receipt

        self._record(
            "committed_at_authority"
            if receipt["outcome"] == "committed"
            else "authority_precondition_failed",
            lease=lease,
            version=receipt.get("version"),
        )
        if deliver:
            self.gateway.accept_receipt(receipt, at=at)
        else:
            self._record("receipt_dropped", lease=lease)
        return receipt

    def run_script(self, lease: str, script: NodeScript, at: int) -> dict[str, Any]:
        summary: dict[str, Any] = {"script": script.name, "lease": lease}

        if script.first_report == REPORT_NO_EFFECT:
            self.worker_report(lease, REPORT_NO_EFFECT, at)
            summary["no_effect"] = True
            return summary

        if script.first_report is not None:
            self.worker_report(lease, script.first_report, at)

        if script.authority_prepare:
            try:
                self.authority.prepare(lease)
            except LeaseFencedError:
                summary["prepare_fenced"] = True
                return summary

        if script.race_write is not None:
            version, value = script.race_write
            # “另一个独立命令/管理员”的已确认写入，同时进权威与读模型。
            self.gateway.observe_state(
                self._resource_of(lease), version, value, at=at, source="racing_writer"
            )
            summary["race_write"] = {"version": version, "value": value}

        if script.commit:
            receipt = self.commit_and_deliver(
                lease, at, deliver=script.deliver_receipt
            )
            summary["authority_outcome"] = receipt["outcome"]
            summary["receipt_delivered"] = script.deliver_receipt
            summary["version"] = receipt.get("version")
        return summary

    def _resource_of(self, lease: str) -> str:
        binding = self.authority.get_binding(lease)
        if binding is None:
            raise RuntimeError(f"节点不认识 lease {lease}")
        return binding.resource


@dataclass
class Simulation:
    """组装网关、共享权威与两个（或多个）可互换节点。"""

    gateway: IdempotentGateway
    authority: ExecutionAuthority
    nodes: dict[str, SimulatedNode]
    registry: Any
    _clock: itertools.count
    rng: random.Random

    @classmethod
    def create(
        cls,
        node_ids: tuple[str, ...] = ("let", "right"),
        *,
        seed: Optional[int] = None,
        retention_seconds: Optional[int] = None,
    ) -> "Simulation":
        from .commands import CommandRegistry

        registry = CommandRegistry()
        authority = ExecutionAuthority(registry=registry)
        gateway = IdempotentGateway(
            MemoryStore(),
            authority=authority,
            registry=registry,
            result_retention_seconds=retention_seconds,
        )
        nodes = {
            node_id: SimulatedNode(node_id, gateway, authority)
            for node_id in node_ids
        }
        return cls(
            gateway=gateway,
            authority=authority,
            nodes=nodes,
            registry=registry,
            _clock=itertools.count(1),
            rng=random.Random(seed),
        )

    def tick(self) -> int:
        return next(self._clock)

    def seed_resource(self, resource: str, version: int, value: Any) -> None:
        at = self.tick()
        self.gateway.observe_state(resource, version, value, at=at, source="initial")

    def pick_node(self, resource: str) -> SimulatedNode:
        candidates = [n for n in self.nodes.values() if n.can_serve(resource)]
        if not candidates:
            raise RuntimeError(f"没有节点能服务资源 {resource}")
        return self.rng.choice(candidates)


class ReliableExecutor:
    """演示正确的超时恢复协议；混沌测试用它验证恰好一次。"""

    def __init__(
        self,
        simulation: Simulation,
        *,
        script_for_new_attempt: Optional[
            Callable[[int, str, int], NodeScript]
        ] = None,
        lease_prefix: str = "L",
    ) -> None:
        self.sim = simulation
        self.gw = simulation.gateway
        self.authority = simulation.authority
        self._script_for = script_for_new_attempt or (
            lambda round_index, lease, attempt_no: simulation.rng.choice(CHAOS_SCRIPTS)
        )
        self.lease_prefix = lease_prefix
        self.dispatches: list[dict[str, Any]] = []

    def execute(
        self,
        scope: str,
        key: str,
        resource: str,
        expected: int,
        body: Any,
        *,
        max_rounds: int = 20,
        preferred_nodes: Optional[list[str]] = None,
    ) -> Outcome:
        submitted = self.gw.submit(
            scope, key, resource, expected, body, at=self.sim.tick()
        )
        if submitted.code not in (Code.ACCEPTED,):
            # 调用方可能在重跑同一个 execute；同语义已知进度也允许继续恢复。
            if submitted.code in (
                Code.IDEMPOTENCY_CONFLICT,
                Code.RESULT_EXPIRED,
            ):
                return submitted

        attempt_no = 0
        rr = 0
        for _ in range(max_rounds):
            at = self.sim.tick()

            # 客户重发 + 主动与共享权威对账（权威可能先看到结果）。
            self.gw.reconcile_key(scope, key)
            outcome = self.gw.submit(
                scope, key, resource, expected, body, at=at
            )

            if outcome.code in (
                Code.SUCCEEDED,
                Code.PRECONDITION_FAILED,
                Code.IDEMPOTENCY_CONFLICT,
                Code.RESULT_EXPIRED,
            ):
                return outcome

            blocker_lease = outcome.command.get("blocking_lease") if outcome.command else None

            if blocker_lease:
                # 超时恢复的唯一安全动作：让权威给结论，或确认未提交并 fence。
                decision = self.authority.fence_lease(blocker_lease)
                outcome = self.gw.accept_receipt(decision, at=self.sim.tick())
                if outcome.code in (Code.SUCCEEDED, Code.PRECONDITION_FAILED):
                    return outcome
                # fenced -> 下一轮无 blocker，可安全改派
                continue

            # 没有 live 尝试：可以派发给任意能服务该资源的节点。
            attempt_no += 1
            lease = f"{self.lease_prefix}-{key}-{attempt_no}"
            if preferred_nodes:
                node_id = preferred_nodes[(rr) % len(preferred_nodes)]
                rr += 1
                node = self.sim.nodes[node_id]
            else:
                node = self.sim.pick_node(resource)

            started = self.gw.start_attempt(
                scope, key, node.id, lease, at=self.sim.tick()
            )
            if started.code != Code.ATTEMPT_STARTED:
                # 并发/状态变化导致被阻止：回到循环重新对账。
                continue

            self.dispatches.append(
                {"round_attempt": attempt_no, "lease": lease, "node": node.id}
            )
            script = self._script_for(attempt_no - 1, lease, attempt_no)
            node.run_script(lease, script, at=self.sim.tick())

        raise RuntimeError(f"命令 {scope}/{key} 在 {max_rounds} 轮内未结清")
