"""合成命令 + 仿真节点的可复用演练与确定性混沌核对。

这里同时是“接入方式”的示例：

- 新命令：实现 ``CommandHandler`` 并 ``registry.register(...)``；
- 新节点行为：组合 :class:`~idempotent_gateway.nodes.SimulatedNode`
  的原语，或提供自定义 ``NodeScript`` 供给 ReliableExecutor。
"""

from __future__ import annotations

from typing import Any

from .models import Code
from .nodes import NodeScript, ReliableExecutor, Simulation


def run_race_stories(*, verbose: bool = False) -> bool:
    errors: list[str] = []

    def expect(condition: bool, label: str) -> None:
        if verbose:
            print(("  PASS " if condition else "  FAIL ") + label)
        if not condition:
            errors.append(label)

    # -- 故事一：权威先看到提交，网关回执丢失；中间的新派发必须被挡住 --------
    sim = Simulation.create(seed=1)
    sim.seed_resource("run", 8, "trial")
    gw, auth = sim.gateway, sim.authority
    node_a = sim.nodes["let"]

    gw.submit("desk", "k", "run", 8, "seal", at=10)
    gw.start_attempt("desk", "k", "let", "p", at=11)
    node_a.worker_report("p", "unknown", 12)

    # 节点实际上在权威处提交成功，但回执在到网关的路上丢了。
    receipt = auth.conditional_commit("p")
    expect(receipt["outcome"] == "committed", "权威先行提交 p -> committed v9")
    expect(receipt["version"] == 9, "提交版本为 expected+1 = 9")

    # 网关尚不知情：任何换节点新尝试都必须被“不明尝试 p”挡住。
    blocked = gw.start_attempt("desk", "k", "right", "q", at=13)
    expect(blocked.code == Code.ATTEMPT_BLOCKED, "权威结论送达前禁止把旧重试改派成新写")

    # 客户重发同语义请求：网关向权威对账，吸收先行结果，而不是再写一次。
    retry = gw.submit("desk", "k", "run", 8, "seal", at=14)
    expect(retry.code == Code.SUCCEEDED, "重发通过权威对账拿回已提交结果")
    expect(retry.command["result"]["version"] == 9, "原键结果锁定 v9")
    expect(len(retry.command["attempts"]) == 1, "全程只有 p 一个实际尝试")

    # 随后管理员又写 v10，不影响原键的确切结果。
    gw.observe_state("run", 10, "reopened", at=15)
    expect(gw.get_result("desk", "k").command["result"]["version"] == 9,
           "资源新写后原键仍给 v9")
    expect(gw.get_resource("run").resource["version"] == 10, "资源当前版本为 v10")

    # -- 故事二：fence 后迟到准备/提交无效，安全改派到第二个节点 -------------
    sim2 = Simulation.create(seed=2)
    sim2.seed_resource("run", 8, "trial")
    gw2, auth2 = sim2.gateway, sim2.authority
    old_node, new_node = sim2.nodes["let"], sim2.nodes["right"]

    gw2.submit("desk", "k2", "run", 8, "seal", at=20)
    gw2.start_attempt("desk", "k2", "let", "p", at=21)
    old_node.worker_report("p", "prepared", 22)

    fenced = auth2.fence_lease("p")
    gw2.accept_receipt(fenced, at=23)

    late = old_node.send_prepared_late("p", at=24)
    expect(late.code == Code.STALE_MESSAGE_IGNORED, "fence 后迟到的 prepared 被忽略")

    fenced_again = None
    try:
        old_node.authority_commit("p")
    except Exception as error:  # LeaseFencedError
        fenced_again = getattr(error, "receipt", None)
    expect(fenced_again is not None and fenced_again["outcome"] == "fenced",
           "旧执行期的迟到提交被权威 fence 拒绝，不能覆盖资源")

    started = gw2.start_attempt("desk", "k2", "right", "q", at=25)
    expect(started.code == Code.ATTEMPT_STARTED and started.attempt["epoch"] == 2,
           "取得权威 fence 后可改派 right / q(epoch2)")
    new_node.run_script(
        "q",
        NodeScript(name="commit", first_report="prepared", commit=True),
        at=26,
    )
    final = gw2.get_result("desk", "k2")
    expect(final.code == Code.SUCCEEDED
           and final.command["result"]["version"] == 9
           and final.command["result"]["value"] == "sealed",
           "新尝试条件提交成功且只产生这一次效果")

    # -- 故事三：no_effect 绑定本次执行，可不经 fence 立即安全重试 -----------
    sim3 = Simulation.create(seed=3)
    sim3.seed_resource("run", 5, "open")
    gw3 = sim3.gateway
    gw3.submit("desk", "k3", "run", 5, "close", at=30)
    gw3.start_attempt("desk", "k3", "let", "a", at=31)
    proof = gw3.worker_report("a", "no_effect", at=32)
    expect(proof.attempt["state"] == "no_effect" and proof.attempt["proof"]["lease"] == "a",
           "no_effect 证明绑定 lease a 本次执行")
    second = gw3.start_attempt("desk", "k3", "right", "b", at=33)
    expect(second.code == Code.ATTEMPT_STARTED, "有未执行证明后可立即重新发起")

    if verbose and not errors:
        print("  三个竞态小故事全部符合预期")
    return not errors


def run_chaos_suite(seeds: int = 50, *, verbose: bool = False) -> dict[str, Any]:
    failures: list[dict[str, Any]] = []
    total_dispatches = 0
    total_switches = 0
    multi_attempt = 0
    max_attempts = 0

    for seed in range(seeds):
        try:
            sim = Simulation.create(seed=1000 + seed)
            sim.seed_resource("counter", 1, 0)
            executor = ReliableExecutor(sim)
            outcome = executor.execute(
                "desk", f"k-{seed}", "counter", 1,
                {"type": "increment", "amount": 1},
            )
            if outcome.code != Code.SUCCEEDED:
                raise AssertionError(f"未成功：{outcome.code} {outcome.message}")

            resource = sim.gateway.get_resource("counter").resource
            if (resource["version"], resource["value"]) != (2, 1):
                raise AssertionError(f"资源终态错误：{resource}")

            applications = sim.registry.get("increment").application_count()
            if applications != 1:
                raise AssertionError(f"合成命令副作用次数={applications}，应为 1")

            # 追加独立新写后，原键结果依旧。
            sim.gateway.observe_state("counter", 99, 41, at=10_000 + seed)
            locked = sim.gateway.get_result("desk", f"k-{seed}")
            if locked.command["result"]["version"] != 2:
                raise AssertionError("原键提交版本未被保留")

            dispatches = executor.dispatches
            total_dispatches += len(dispatches)
            max_attempts = max(max_attempts, len(dispatches))
            if len(dispatches) > 1:
                multi_attempt += 1
            for prev, nxt in zip(dispatches, dispatches[1:]):
                if prev["node"] != nxt["node"]:
                    total_switches += 1

            # 每个键至多一个 committed 尝试。
            committed = [
                a for a in locked.command["attempts"] if a["state"] == "committed"
            ]
            if len(committed) != 1:
                raise AssertionError(f"committed 尝试数={len(committed)}")
        except Exception as error:  # 收集种子而非中断，便于定位
            failures.append({"seed": seed, "error": repr(error)})

    stats = {
        "seeds": seeds,
        "failures": len(failures),
        "failure_details": failures[:10],
        "total_dispatches": total_dispatches,
        "multi_attempt_cases": multi_attempt,
        "node_switches_between_attempts": total_switches,
        "max_attempts_for_one_key": max_attempts,
        "exactly_once_effect": len(failures) == 0,
    }
    if verbose:
        print(
            f"种子 {seeds} 个；失败 {len(failures)}；总派发 {total_dispatches}；"
            f"多次尝试用例 {multi_attempt}；节点改派 {total_switches}；"
            f"单键最多尝试 {max_attempts}"
        )
        for failure in failures[:5]:
            print("  FAIL", failure)
    return stats


def main() -> int:
    ok = run_race_stories(verbose=True)
    stats = run_chaos_suite(50, verbose=True)
    return 0 if ok and stats["failures"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
