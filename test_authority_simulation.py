"""共享权威、签名回执、fence 竞态、仿真节点与可复用混沌核对。"""

import unittest

from idempotent_gateway import (
    Code,
    CommandRegistry,
    IdempotentGateway,
    LambdaCommandHandler,
    MemoryStore,
)
from idempotent_gateway.authority import (
    ExecutionAuthority,
    LeaseFencedError,
    ReceiptSigner,
)
from idempotent_gateway.demo import run_chaos_suite, run_race_stories
from idempotent_gateway.nodes import (
    NodeScript,
    ReliableExecutor,
    Simulation,
)


class ReceiptSignatureTests(unittest.TestCase):
    def test_tampered_receipt_rejected_by_gateway(self):
        gw = IdempotentGateway(MemoryStore())
        gw.submit("s", "k", "r", 2, "close", at=1)
        gw.start_attempt("s", "k", "a", "l", at=2)
        good = gw.authority.signer.sign(
            {"outcome": "committed", "lease": "l", "resource": "r",
             "expected": 2, "version": 3, "value": "closed"}
        )
        bad = dict(good)
        bad["version"] = 4
        with self.assertRaises(Exception):
            gw.accept_receipt(bad, at=3)
        # 正确回执可以被接受。
        self.assertEqual(gw.accept_receipt(good, at=3).code, Code.SUCCEEDED)

    def test_receipt_bound_to_wrong_semantics_rejected(self):
        gw = IdempotentGateway(MemoryStore())
        gw.submit("s", "k", "r", 2, "close", at=1)
        gw.start_attempt("s", "k", "a", "l", at=2)
        # 权威用同一把密钥签了与本键 expected 不一致的回执（绑定校验）。
        rogue = gw.authority.signer.sign(
            {"outcome": "committed", "lease": "l", "resource": "r",
             "expected": 7, "version": 8, "value": "x"}
        )
        with self.assertRaises(Exception):
            gw.accept_receipt(rogue, at=3)


class AuthoritySemanticsTests(unittest.TestCase):
    def setUp(self):
        self.auth = ExecutionAuthority()
        self.auth.observe_confirmed_write("r", 2, "open")
        self.auth.register_lease(
            lease="p", scope="s", key="k", resource="r",
            expected=2, epoch=1, worker="a", body="close",
        )

    def test_conditional_commit_increments_version_and_is_idempotent(self):
        first = self.auth.conditional_commit("p")
        self.assertEqual(first["outcome"], "committed")
        self.assertEqual(first["version"], 3)
        self.assertEqual(first["value"], "closed")
        second = self.auth.conditional_commit("p")
        self.assertEqual(second["sig"], first["sig"])
        self.assertEqual(self.auth.current("r")["version"], 3)

    def test_version_mismatch_produces_failed_precondition(self):
        self.auth.observe_confirmed_write("r", 9, "moved")
        receipt = self.auth.conditional_commit("p")
        self.assertEqual(receipt["outcome"], "failed_precondition")
        self.assertEqual(receipt["current_version"], 9)
        # 资源没有被本次命令改写。
        self.assertEqual(self.auth.current("r")["value"], "moved")

    def test_fence_is_atomic_and_blocks_later_commit(self):
        fenced = self.auth.fence_lease("p")
        self.assertEqual(fenced["outcome"], "fenced")
        with self.assertRaises(LeaseFencedError) as ctx:
            self.auth.conditional_commit("p")
        self.assertEqual(ctx.exception.receipt["outcome"], "fenced")
        # fence 后资源版本未动。
        self.assertEqual(self.auth.current("r")["version"], 2)

    def test_fence_after_commit_returns_existing_decision(self):
        committed = self.auth.conditional_commit("p")
        result = self.auth.fence_lease("p")
        self.assertEqual(result["outcome"], "committed")
        self.assertEqual(result["sig"], committed["sig"])

    def test_query_command_finds_decision_before_gateway_notification(self):
        self.assertIsNone(self.auth.query_command("s", "k"))
        self.auth.conditional_commit("p")
        decision = self.auth.query_command("s", "k")
        self.assertEqual(decision["outcome"], "committed")


class SimulationStoryTests(unittest.TestCase):
    def test_race_stories(self):
        self.assertTrue(run_race_stories(verbose=False))

    def test_chaos_suite_exactly_once(self):
        stats = run_chaos_suite(60, verbose=False)
        self.assertEqual(stats["failures"], 0, stats["failure_details"])
        self.assertTrue(stats["exactly_once_effect"])
        # 60 个随机种子中应确实出现过多次尝试与节点改派，否则仿真强度不足。
        self.assertGreater(stats["multi_attempt_cases"], 0)
        self.assertGreater(stats["node_switches_between_attempts"], 0)


class PluggabilityTests(unittest.TestCase):
    def test_new_command_handler_can_be_registered_and_executed_by_authority(self):
        registry = CommandRegistry()
        applications = {"n": 0}

        def double(resource, value, body):
            applications["n"] += 1
            base = value if isinstance(value, int) else 0
            return base * 2 if body.get("twice") else base + 10

        registry.register(
            LambdaCommandHandler(
                name="add_bonus",
                validator=lambda body: None,
                apply=double,
            )
        )
        auth = ExecutionAuthority(registry=registry)
        auth.observe_confirmed_write("score", 4, 5)
        auth.register_lease(
            lease="l", scope="s", key="k", resource="score",
            expected=4, epoch=1, worker="a",
            body={"type": "add_bonus", "twice": False},
        )
        receipt = auth.conditional_commit("l")
        self.assertEqual(receipt["outcome"], "committed")
        self.assertEqual(receipt["version"], 5)
        self.assertEqual(receipt["value"], 15)
        self.assertEqual(applications["n"], 1)

    def test_custom_node_behavior_and_two_serving_nodes(self):
        sim = Simulation.create(node_ids=("alpha", "beta"), seed=7)
        # 限制两个节点都只能服务 run，验证 can_serve 端口。
        sim.nodes["alpha"].serves = {"run"}
        sim.nodes["beta"].serves = {"run"}
        sim.seed_resource("run", 1, "trial")

        gw = sim.gateway
        gw.submit("desk", "k", "run", 1, "seal", at=1)
        gw.start_attempt("desk", "k", "alpha", "L1", at=2)
        sim.nodes["alpha"].run_script(
            "L1", NodeScript(name="crash", first_report="no_effect"), at=3
        )
        gw.start_attempt("desk", "k", "beta", "L2", at=4)
        summary = sim.nodes["beta"].run_script(
            "L2",
            NodeScript(name="commit", first_report="prepared", commit=True),
            at=5,
        )
        self.assertEqual(summary["authority_outcome"], "committed")
        result = gw.get_result("desk", "k")
        self.assertEqual(result.command["result"]["value"], "sealed")
        workers = [a["worker"] for a in result.command["attempts"]]
        self.assertEqual(workers, ["alpha", "beta"])

    def test_reliable_executor_with_scripted_receipt_loss(self):
        sim = Simulation.create(seed=3)
        sim.seed_resource("r", 0, 0)

        scripts = [
            NodeScript(name="lose", first_report="unknown",
                       commit=True, deliver_receipt=False),
        ]

        def script_for(round_index, lease, attempt_no):
            return scripts[min(round_index, len(scripts) - 1)]

        executor = ReliableExecutor(sim, script_for_new_attempt=script_for)
        outcome = executor.execute("s", "k", "r", 0,
                                  {"type": "increment", "amount": 1})
        self.assertEqual(outcome.code, Code.SUCCEEDED)
        self.assertEqual(outcome.command["result"]["version"], 1)
        # 丢回执后靠权威对账恢复，没有第二次派发。
        self.assertEqual(len(executor.dispatches), 1)


if __name__ == "__main__":
    unittest.main()
