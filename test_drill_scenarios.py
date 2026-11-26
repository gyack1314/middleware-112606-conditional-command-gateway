"""两个自带演练文件的逐拍不变量，以及快照跨“重启”的真实性。"""

import json
import tempfile
import unittest
from pathlib import Path

from idempotent_gateway import IdempotentGateway, JsonFileStore
from idempotent_gateway.acceptance import (
    verify_fence_race,
    verify_lost_success,
    verify_all,
)
from idempotent_gateway.drill import run_file

ROOT = Path(__file__).resolve().parent
EXAMPLES = ROOT / "examples"


class AcceptanceTests(unittest.TestCase):
    def test_lost_success_scenario_beats(self):
        with tempfile.TemporaryDirectory() as directory:
            checks, result = verify_lost_success(data_dir=directory)
        failed = [c for c in checks if not c.passed]
        self.assertEqual(failed, [], "\n".join(f"{c.name}: {c.detail}" for c in failed))
        self.assertEqual(result.report["counts"]["succeeded"], 1)

    def test_fence_race_scenario_beats(self):
        with tempfile.TemporaryDirectory() as directory:
            checks, result = verify_fence_race(data_dir=directory)
        failed = [c for c in checks if not c.passed]
        self.assertEqual(failed, [], "\n".join(f"{c.name}: {c.detail}" for c in failed))
        self.assertEqual(result.report["counts"]["expired"], 1)

    def test_verify_all_entrypoint(self):
        report = verify_all()
        self.assertTrue(report["all_passed"])

    def test_snapshot_file_exists_and_is_valid_json_after_run(self):
        with tempfile.TemporaryDirectory() as directory:
            result = run_file(
                EXAMPLES / "lost-success-and-new-current-version.jsonl",
                data_dir=directory,
            )
            self.assertTrue(result.store_path.exists())
            raw = json.loads(result.store_path.read_text(encoding="utf-8"))
            self.assertIn("desk", raw["commands"])
            command = raw["commands"]["desk"]["k"]
            self.assertEqual(command["result"]["version"], 3)
            self.assertEqual(command["status"], "succeeded")

    def test_brand_new_gateway_instance_reads_snapshot(self):
        """不经过 Drill 的 restart 分支，直接 new 一个网关验证文件持久化。"""
        with tempfile.TemporaryDirectory() as directory:
            store_path = Path(directory) / "gw.json"
            r1 = run_file(
                EXAMPLES / "lost-success-and-new-current-version.jsonl",
                data_dir=directory,
            )
            self.assertTrue(store_path.exists() or r1.store_path.exists())

            # Drill 使用的文件名固定为 gateway-snapshot.json
            new_gateway = IdempotentGateway(
                JsonFileStore(r1.store_path),
                secret="drill-authority-secret",
            )
            outcome = new_gateway.get_result("desk", "k")
            self.assertEqual(outcome.code, "succeeded")
            self.assertEqual(outcome.command["result"]["version"], 3)
            resource = new_gateway.get_resource("run")
            self.assertEqual(resource.resource["version"], 4)


    def test_extra_drill_blocked_reassignment_and_new_key_resubmit(self):
        path = ROOT / "drills" / "retry-blocked-until-proof.jsonl"
        with tempfile.TemporaryDirectory() as directory:
            result = run_file(path, data_dir=directory)
        by_at = {row["at"]: row["response"] for row in result.trace}

        self.assertEqual(by_at[5]["code"], "attempt_blocked")
        self.assertEqual(by_at[6]["attempt"]["state"], "no_effect")
        self.assertEqual(by_at[7]["code"], "attempt_started")
        self.assertEqual(by_at[10]["code"], "precondition_failed")
        self.assertEqual(by_at[11]["code"], "precondition_failed")
        # 调用方按规定用“新键 + 新期望版本”重新提交。
        self.assertEqual(by_at[12]["code"], "accepted")
        self.assertEqual(by_at[12]["command"]["target_version"], 6)
        self.assertEqual(by_at[13]["resource"]["version"], 6)


if __name__ == "__main__":
    unittest.main()
