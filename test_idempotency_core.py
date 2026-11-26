"""网关核心不变量：身份、冲突、不明尝试、fence/no_effect、保存期、对账。"""

import tempfile
import threading
import unittest
from pathlib import Path

from idempotent_gateway import (
    Code,
    GatewayError,
    IdempotentGateway,
    MemoryStore,
)


class GatewayCase(unittest.TestCase):
    def setUp(self):
        self.gw = IdempotentGateway(MemoryStore())
        self.gw.observe_state("run", 2, "open", at=0)

    # -- 身份与指纹 ---------------------------------------------------------

    def test_first_receipt_pins_target_version(self):
        out = self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.assertEqual(out.code, Code.ACCEPTED)
        self.assertEqual(out.http_status, 202)
        view = out.command
        self.assertEqual(view["target_version"], 2)
        self.assertEqual(view["expected"], 2)
        self.assertTrue(view["fingerprint"].startswith("sha256:"))
        self.assertEqual(view["observed_current_at_receipt"], 2)

    def test_same_semantics_are_idempotent_and_keep_one_identity(self):
        first = self.gw.submit("desk", "k", "run", 2, "close", at=1)
        second = self.gw.submit("desk", "k", "run", 2, "close", at=5)
        self.assertEqual(second.code, Code.RETRY_READY)
        self.assertTrue(second.extra["duplicate"])
        self.assertEqual(
            first.command["fingerprint"], second.command["fingerprint"]
        )

    def test_same_key_changed_precondition_or_body_conflicts(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)

        changed_expected = self.gw.submit("desk", "k", "run", 3, "close", at=2)
        self.assertEqual(changed_expected.code, Code.IDEMPOTENCY_CONFLICT)
        self.assertEqual(changed_expected.http_status, 409)
        self.assertEqual(
            changed_expected.extra["stored_semantics"]["expected"], 2
        )

        changed_body = self.gw.submit("desk", "k", "run", 2, "seal", at=3)
        self.assertEqual(changed_body.code, Code.IDEMPOTENCY_CONFLICT)

        changed_resource = self.gw.submit("desk", "k", "other", 2, "close", at=4)
        self.assertEqual(changed_resource.code, Code.IDEMPOTENCY_CONFLICT)

        # 冲突没有建立任何新身份/尝试。
        record = self.gw.get_result("desk", "k").command
        self.assertEqual(record["target_version"], 2)

    def test_scope_is_independent_namespace(self):
        self.gw.submit("desk-a", "k", "run", 2, "close", at=1)
        other = self.gw.submit("desk-b", "k", "run", 9, "seal", at=2)
        self.assertEqual(other.code, Code.ACCEPTED)
        self.assertEqual(other.command["target_version"], 9)

    def test_invalid_arguments_raise_and_do_not_create_identity(self):
        with self.assertRaises(GatewayError) as ctx:
            self.gw.submit("", "k", "run", 2, "close")
        self.assertEqual(ctx.exception.code, Code.INVALID_REQUEST)
        with self.assertRaises(GatewayError):
            self.gw.submit("s", "k", "run", -1, "close")
        with self.assertRaises(GatewayError):
            self.gw.submit("s", "k", "run", True, "close")  # bool 不是版本
        with self.assertRaises(GatewayError):
            self.gw.submit("s", "k", "run", 2, object())  # 不可 JSON 序列化
        with self.assertRaises(GatewayError):
            self.gw.get_result("s", "never-seen")

    # -- 尝试与安全重发 -----------------------------------------------------

    def _open_unknown_attempt(self, lease="a1", worker="node-a"):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        started = self.gw.start_attempt("desk", "k", worker, lease, at=2)
        self.assertEqual(started.code, Code.ATTEMPT_STARTED)
        self.gw.worker_report(lease, "unknown", at=3)

    def test_timeout_or_unknown_blocks_blind_retry(self):
        self._open_unknown_attempt()
        blocked = self.gw.start_attempt("desk", "k", "node-b", "b1", at=4)
        self.assertEqual(blocked.code, Code.ATTEMPT_BLOCKED)
        self.assertEqual(blocked.http_status, 409)
        self.assertEqual(blocked.extra["blocking_lease"], "a1")
        # 客户重发只拿到 in_doubt 已知进度。
        retry = self.gw.submit("desk", "k", "run", 2, "close", at=5)
        self.assertEqual(retry.code, Code.IN_DOUBT)
        self.assertEqual(len(retry.command["attempts"]), 1)

    def test_dispatched_without_reply_is_also_live_blocker(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "a1", at=2)
        blocked = self.gw.start_attempt("desk", "k", "b", "b1", at=3)
        self.assertEqual(blocked.code, Code.ATTEMPT_BLOCKED)

    def test_no_effect_proof_allows_new_attempt_on_other_node(self):
        self._open_unknown_attempt()
        proof = self.gw.worker_report("a1", "no_effect", at=4)
        self.assertEqual(proof.attempt["state"], "no_effect")
        self.assertEqual(proof.attempt["proof"]["lease"], "a1")
        self.assertEqual(proof.attempt["proof"]["type"], "worker_no_effect")

        retry_ready = self.gw.submit("desk", "k", "run", 2, "close", at=5)
        self.assertEqual(retry_ready.code, Code.RETRY_READY)
        second = self.gw.start_attempt("desk", "k", "node-b", "b1", at=6)
        self.assertEqual(second.code, Code.ATTEMPT_STARTED)
        self.assertEqual(second.attempt["epoch"], 2)

    def test_authority_fenced_receipt_allows_safe_reassignment(self):
        self._open_unknown_attempt(lease="p", worker="let")
        signed = self.gw.authority.receipt_from_scenario(
            {
                "lease": "p",
                "resource": "run",
                "expected": 2,
                "outcome": "fenced",
            }
        )
        outcome = self.gw.accept_receipt(signed, at=6)
        self.assertEqual(outcome.code, Code.FENCE_APPLIED)
        self.assertEqual(outcome.attempt["state"], "fenced")

        started = self.gw.start_attempt("desk", "k", "right", "q", at=7)
        self.assertEqual(started.code, Code.ATTEMPT_STARTED)
        self.assertEqual(started.attempt["epoch"], 2)

    def test_prepared_alone_is_not_success(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "p", at=2)
        prepared = self.gw.worker_report("p", "prepared", at=3)
        self.assertEqual(prepared.attempt["state"], "prepared")
        self.assertEqual(prepared.command["status"], Code.IN_DOUBT)
        self.assertIsNone(self.gw.get_result("desk", "k").command.get("result"))

    def test_late_prepared_after_fence_is_ignored(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "p", at=2)
        fenced = self.gw.authority.fence_lease("p")
        self.gw.accept_receipt(fenced, at=3)

        late = self.gw.worker_report("p", "prepared", at=9)
        self.assertEqual(late.code, Code.STALE_MESSAGE_IGNORED)
        record = self.gw.get_result("desk", "k").command
        self.assertEqual(record["attempts"][0]["state"], "fenced")

    def test_unknown_lease_report_is_not_accepted(self):
        with self.assertRaises(GatewayError) as ctx:
            self.gw.worker_report("ghost", "prepared")
        self.assertEqual(ctx.exception.code, Code.UNKNOWN_LEASE)

    def test_duplicate_attempt_registration_is_idempotent(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        first = self.gw.start_attempt("desk", "k", "a", "p", at=2)
        again = self.gw.start_attempt("desk", "k", "a", "p", at=3)
        self.assertEqual(again.code, Code.ATTEMPT_DUPLICATE)
        self.assertEqual(first.attempt["attempt_id"], again.attempt["attempt_id"])

    # -- 提交结果不可变 + 资源当前版本 --------------------------------------

    def test_committed_result_is_locked_under_key_despite_new_writes(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "a1", at=2)
        receipt = self.gw.authority.receipt_from_scenario(
            {
                "lease": "a1",
                "resource": "run",
                "expected": 2,
                "outcome": "committed",
                "version": 3,
                "value": "closed",
            }
        )
        accepted = self.gw.accept_receipt(receipt, at=4)
        self.assertEqual(accepted.code, Code.SUCCEEDED)

        # 管理端另一端的更正把资源推到 v4。
        self.gw.observe_state("run", 4, "reopened", at=5)

        replay = self.gw.submit("desk", "k", "run", 2, "close", at=7)
        self.assertEqual(replay.code, Code.SUCCEEDED)
        self.assertEqual(replay.command["result"]["version"], 3)
        self.assertEqual(replay.command["result"]["value"], "closed")
        self.assertEqual(len(replay.command["attempts"]), 1)

        current = self.gw.get_resource("run").resource
        self.assertEqual((current["version"], current["value"]), (4, "reopened"))

    def test_same_key_new_expected_is_conflict_not_new_write(self):
        self.test_committed_result_is_locked_under_key_despite_new_writes()
        outcome = self.gw.submit("desk", "k", "run", 4, "close", at=8)
        self.assertEqual(outcome.code, Code.IDEMPOTENCY_CONFLICT)

    def test_committed_receipt_replay_is_duplicate(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "a1", at=2)
        receipt = self.gw.authority.receipt_from_scenario(
            {"lease": "a1", "resource": "run", "expected": 2,
             "outcome": "committed", "version": 3, "value": "closed"}
        )
        self.gw.accept_receipt(receipt, at=3)
        again = self.gw.accept_receipt(receipt, at=4)
        self.assertEqual(again.code, Code.RECEIPT_DUPLICATE)

    # -- 权威先行 -----------------------------------------------------------

    def test_authority_first_decision_is_adopted_by_retry(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "p", at=2)
        self.gw.worker_report("p", "unknown", at=3)
        # 权威先有结论，但网关尚未收到回执。
        signed = self.gw.authority.conditional_commit("p")
        self.assertEqual(signed["outcome"], "committed")

        # 在网关对账之前，新派发仍被挡住。
        self.assertEqual(
            self.gw.start_attempt("desk", "k", "b", "q", at=4).code,
            Code.ATTEMPT_BLOCKED,
        )
        retry = self.gw.submit("desk", "k", "run", 2, "close", at=5)
        self.assertEqual(retry.code, Code.SUCCEEDED)
        self.assertEqual(retry.command["result"]["version"], 3)

    def test_authority_first_adoption_is_durable_before_confirm(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gw.json"
            gw = IdempotentGateway(path)
            gw.observe_state("run", 2, "open", at=0)
            gw.submit("desk", "k", "run", 2, "close", at=1)
            gw.start_attempt("desk", "k", "a", "p", at=2)
            gw.worker_report("p", "unknown", at=3)
            gw.authority.conditional_commit("p")  # 权威先提交，回执未投递
            adopted = gw.submit("desk", "k", "run", 2, "close", at=4)
            self.assertEqual(adopted.code, Code.SUCCEEDED)

            # 全新网关 + 全新内存权威（只有同密钥），仅凭快照就必须给出成功结果。
            reborn = IdempotentGateway(path)
            outcome = reborn.get_result("desk", "k")
            self.assertEqual(outcome.code, Code.SUCCEEDED)
            self.assertEqual(outcome.command["result"]["version"], 3)

    def test_precondition_failure_is_terminal_under_same_key(self):
        self.gw.submit("desk", "k", "run", 2, "seal", at=1)
        self.gw.start_attempt("desk", "k", "a", "p", at=2)
        self.gw.observe_state("run", 9, "moved", at=3)
        receipt = self._receipt(
            "p", "failed_precondition", current_version=9
        )
        self.gw.accept_receipt(receipt, at=4)

        replay = self.gw.submit("desk", "k", "run", 2, "seal", at=5)
        self.assertEqual(replay.code, Code.PRECONDITION_FAILED)
        # 重发不产生新尝试；同键不能“再试一次”。
        self.assertEqual(len(replay.command["attempts"]), 1)
        redist = self.gw.start_attempt("desk", "k", "b", "q", at=6)
        self.assertEqual(redist.code, Code.PRECONDITION_FAILED)

        # 调用方按规定换新键 + 当前期望版本 9，可以建立新身份。
        new_command = self.gw.submit("desk", "k-v2", "run", 9, "seal", at=7)
        self.assertEqual(new_command.code, Code.ACCEPTED)
        self.assertEqual(new_command.command["target_version"], 9)

    def test_delayed_committed_receipt_does_not_roll_back_newer_resource(self):
        # 资源已被独立写入推进到 v4。
        self.gw.observe_state("run", 4, "reopened", at=5)
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "a1", at=2)
        # 一张更早产生、网络迟到的 v3/closed 权威回执。
        delayed = self.gw.authority.signer.sign(
            {"outcome": "committed", "lease": "a1", "resource": "run",
             "expected": 2, "version": 3, "value": "closed"}
        )
        accepted = self.gw.accept_receipt(delayed, at=9)
        self.assertEqual(accepted.code, Code.SUCCEEDED)
        # 原键锁定 v3。
        self.assertEqual(
            self.gw.get_result("desk", "k").command["result"]["version"], 3
        )
        # 但资源当前版本绝不被迟到回执回滚。
        current = self.gw.get_resource("run").resource
        self.assertEqual((current["version"], current["value"]),
                         (4, "reopened"))

    # -- 对账 ---------------------------------------------------------------

    def test_reconcile_separates_three_categories_with_attempt_refs(self):
        # 成功键
        self.gw.submit("desk", "ok", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "ok", "a", "Lok", at=2)
        self.gw.accept_receipt(
            self._receipt("Lok", "committed", version=3, value="closed"),
            at=3,
        )
        # 前提失败键
        self.gw.submit("desk", "bad", "run", 2, "seal", at=4)
        self.gw.start_attempt("desk", "bad", "b", "Lbad", at=5)
        self.gw.observe_state("run", 9, "moved", at=6)
        self.gw.accept_receipt(
            self._receipt(
                "Lbad", "failed_precondition", current_version=9
            ),
            at=7,
        )
        # 不明键
        self.gw.submit("desk", "doubt", "run", 2, "seal", at=8)
        self.gw.start_attempt("desk", "doubt", "c", "Ldoubt", at=9)
        self.gw.worker_report("Ldoubt", "unknown", at=10)

        report = self.gw.reconcile().report
        self.assertEqual(report["counts"]["succeeded"], 1)
        self.assertEqual(report["counts"]["precondition_failed"], 1)
        self.assertEqual(report["counts"]["in_doubt"], 1)

        success_entry = report["succeeded"][0]
        self.assertEqual(success_entry["identity"]["key"], "ok")
        self.assertEqual(success_entry["attempts"][0]["lease"], "Lok")

        failed_entry = report["precondition_failed"][0]
        self.assertEqual(failed_entry["attempts"][0]["state"],
                         "failed_precondition")

        doubt_entry = report["in_doubt"][0]
        self.assertEqual(doubt_entry["blocking_lease"], "Ldoubt")
        self.assertTrue(doubt_entry["attempts"])

    def _receipt(self, lease, outcome, **fields):
        record = {"lease": lease, "resource": "run", "expected": 2,
                  "outcome": outcome, **fields}
        return self.gw.authority.receipt_from_scenario(record)

    # -- 保存期 -------------------------------------------------------------

    def test_in_doubt_identity_cannot_be_expired_even_with_huge_cutoff(self):
        self._open_unknown_attempt()
        outcome = self.gw.expire(expires_before=10_000, at=50)
        report = outcome.report
        self.assertEqual(report["counts"]["expired"], 0)
        self.assertEqual(report["counts"]["retained_in_doubt"], 1)
        # 身份与详细语义仍完整。
        view = self.gw.get_result("desk", "k").command
        self.assertEqual(view["status"], Code.IN_DOUBT)
        self.assertEqual(view["body"], "close")
        self.assertEqual(len(view["attempts"]), 1)

    def test_settled_result_expires_to_tombstone_and_never_reruns(self):
        self.gw.submit("desk", "k", "run", 2, "close", at=1)
        self.gw.start_attempt("desk", "k", "a", "a1", at=2)
        self.gw.accept_receipt(
            self._receipt("a1", "committed", version=3, value="closed"), at=3
        )
        expired = self.gw.expire(expires_before=10, at=20)
        self.assertEqual(expired.report["counts"]["expired"], 1)

        lookup = self.gw.get_result("desk", "k")
        self.assertEqual(lookup.code, Code.RESULT_EXPIRED)
        self.assertEqual(lookup.http_status, 410)
        self.assertTrue(lookup.command["details_purged"])
        self.assertNotIn("result", lookup.command)

        replay = self.gw.submit("desk", "k", "run", 2, "close", at=21)
        self.assertEqual(replay.code, Code.RESULT_EXPIRED)
        # 没有重新产生尝试。
        self.assertEqual(replay.command.get("attempts", []), [])

        # 即使内容不同，保留的指纹仍使其首先是冲突（同样绝不执行）。
        conflict = self.gw.submit("desk", "k", "run", 2, "DIFFERENT", at=22)
        self.assertEqual(conflict.code, Code.IDEMPOTENCY_CONFLICT)

        # 资源当前版本读取不受过期影响。
        self.assertEqual(self.gw.get_resource("run").resource["version"], 3)

    def test_ttl_configuration_computes_cutoff(self):
        gw = IdempotentGateway(MemoryStore(), result_retention_seconds=10)
        gw.submit("s", "k", "r", 0, "close", at=1)
        gw.start_attempt("s", "k", "a", "l", at=2)
        gw.accept_receipt(
            gw.authority.receipt_from_scenario(
                {"lease": "l", "resource": "r", "expected": 0,
                 "outcome": "committed", "version": 1, "value": "closed"}
            ),
            at=10,
        )
        # at=19：年龄 9，仍在保存期。
        kept = gw.expire(now=19)
        self.assertEqual(kept.report["counts"]["expired"], 0)
        # at=20：年龄 10，达到保存期。
        purged = gw.expire(now=20)
        self.assertEqual(purged.report["counts"]["expired"], 1)

    # -- 持久化重启 ---------------------------------------------------------

    def test_durable_store_recovers_identity_and_result(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gw.json"
            gw = IdempotentGateway(path)
            gw.submit("desk", "k", "run", 2, "close", at=1)
            gw.start_attempt("desk", "k", "a", "a1", at=2)
            gw.accept_receipt(
                gw.authority.signer.sign(
                    {"outcome": "committed", "lease": "a1", "resource": "run",
                     "expected": 2, "version": 3, "value": "closed"}
                ),
                at=4,
            )
            # 全新对象 + 同一文件（默认同密钥可核实回执）。
            reborn = IdempotentGateway(path)
            outcome = reborn.submit("desk", "k", "run", 2, "close", at=20)
            self.assertEqual(outcome.code, Code.SUCCEEDED)
            self.assertEqual(outcome.command["result"]["version"], 3)
            # lease 索引也恢复，重复回执可识别。
            self.assertIn("a1", reborn.snapshot["leases"])


class ConcurrencyTests(unittest.TestCase):
    def test_concurrent_submits_keep_snapshot_consistent(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "gw.json"
            gw = IdempotentGateway(path)
            gw.observe_state("r", 0, 0, at=0)
            errors: list[Exception] = []

            def worker(tid: int) -> None:
                try:
                    for i in range(10):
                        gw.submit(f"s{tid}", f"k{i}", "r", 0, "close")
                    for _ in range(25):
                        gw.submit("shared", "k", "r", 0, "close")
                except Exception as error:  # 跨线程收集
                    errors.append(error)

            threads = [threading.Thread(target=worker, args=(t,)) for t in range(8)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            self.assertEqual(errors, [])
            # 文件始终是合法 JSON，且新对象能完整恢复全部身份。
            reborn = IdempotentGateway(path)
            counts = reborn.reconcile().report["counts"]
            self.assertEqual(counts["total_identities"], 8 * 10 + 1)


if __name__ == "__main__":
    unittest.main()
