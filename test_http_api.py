"""HTTP/JSON 实际接口的端到端测试（标准库线程服务器 + urllib）。"""

import json
import threading
import unittest
import urllib.error
import urllib.request

from idempotent_gateway.api import build_server
from idempotent_gateway.authority import ReceiptSigner


class HTTPAPITests(unittest.TestCase):
    def setUp(self):
        self.httpd = build_server("127.0.0.1", 0)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)

    def call(self, method, path, body=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read().decode("utf-8"))

    def test_health(self):
        status, body = self.call("GET", "/healthz")
        self.assertEqual(status, 200)
        self.assertTrue(body["ok"])

    def test_full_idempotent_lifecycle_over_http(self):
        status, _ = self.call("POST", "/v1/state",
                              {"resource": "run", "version": 2, "value": "open"})
        self.assertEqual(status, 200)

        status, body = self.call("POST", "/v1/commands", {
            "scope": "desk", "key": "k", "resource": "run",
            "expected": 2, "body": "close", "at": 1,
        })
        self.assertEqual(status, 202)
        self.assertEqual(body["command"]["target_version"], 2)

        status, body = self.call("POST", "/v1/attempts", {
            "scope": "desk", "key": "k", "worker": "a", "lease": "a1", "at": 2,
        })
        self.assertEqual(status, 201)

        status, body = self.call("POST", "/v1/worker-reports",
                                 {"lease": "a1", "outcome": "unknown", "at": 3})
        self.assertEqual(status, 200)
        self.assertEqual(body["command"]["status"], "in_doubt")

        status, body = self.call("POST", "/v1/attempts", {
            "scope": "desk", "key": "k", "worker": "b", "lease": "b1", "at": 4,
        })
        self.assertEqual(status, 409)
        self.assertEqual(body["code"], "attempt_blocked")

        receipt = ReceiptSigner().sign({
            "outcome": "committed", "lease": "a1", "resource": "run",
            "expected": 2, "version": 3, "value": "closed",
        })
        status, body = self.call("POST", "/v1/receipts", receipt)
        self.assertEqual(status, 200)
        self.assertEqual(body["command"]["result"]["version"], 3)

        # 原键查询
        status, body = self.call("GET", "/v1/result?scope=desk&key=k")
        self.assertEqual(status, 200)
        self.assertEqual(body["code"], "succeeded")

        # 同键改前提 -> 409
        status, body = self.call("POST", "/v1/commands", {
            "scope": "desk", "key": "k", "resource": "run",
            "expected": 4, "body": "close",
        })
        self.assertEqual(status, 409)
        self.assertEqual(body["code"], "idempotency_conflict")

        # 资源当前版本
        self.call("POST", "/v1/state",
                  {"resource": "run", "version": 4, "value": "reopened"})
        status, body = self.call("GET", "/v1/resource?name=run")
        self.assertEqual(status, 200)
        self.assertEqual(body["resource"]["version"], 4)

        # 对账
        status, body = self.call("GET", "/v1/reconcile")
        self.assertEqual(status, 200)
        self.assertEqual(body["report"]["counts"]["succeeded"], 1)

    def test_authority_fence_and_commit_endpoints(self):
        self.call("POST", "/v1/state",
                  {"resource": "run", "version": 8, "value": "trial"})
        self.call("POST", "/v1/commands", {
            "scope": "desk", "key": "k", "resource": "run",
            "expected": 8, "body": "seal",
        })
        self.call("POST", "/v1/attempts", {
            "scope": "desk", "key": "k", "worker": "let", "lease": "p",
        })

        status, body = self.call("POST", "/v1/authority/fence", {"lease": "p"})
        self.assertEqual(status, 200)
        self.assertEqual(body["receipt"]["outcome"], "fenced")

        # 已 fence 的 lease 再提交 -> 409 且带回 fenced 回执。
        status, body = self.call("POST", "/v1/authority/commit", {"lease": "p"})
        self.assertEqual(status, 409)
        self.assertEqual(body["code"], "lease_fenced")
        self.assertEqual(body["receipt"]["outcome"], "fenced")

        # 把权威 fence 回执投递进网关后，可登记新 attempt。
        status, body = self.call("POST", "/v1/receipts", body["receipt"])
        self.assertEqual(status, 200)
        status, body = self.call("POST", "/v1/attempts", {
            "scope": "desk", "key": "k", "worker": "right", "lease": "q",
        })
        self.assertEqual(status, 201)

    def test_unknown_key_404_and_validation_400(self):
        status, body = self.call("GET", "/v1/result?scope=x&key=y")
        self.assertEqual(status, 404)
        self.assertEqual(body["code"], "unknown_key")

        status, body = self.call("POST", "/v1/commands", {
            "scope": "s", "key": "k", "resource": "r",
            "expected": -3, "body": "close",
        })
        self.assertEqual(status, 400)
        self.assertEqual(body["code"], "invalid_request")

    def test_expire_endpoint_and_post_reconcile_key(self):
        self.call("POST", "/v1/state",
                  {"resource": "run", "version": 0, "value": "x"})
        self.call("POST", "/v1/commands", {
            "scope": "s", "key": "k", "resource": "run",
            "expected": 0, "body": "close", "at": 1,
        })
        self.call("POST", "/v1/attempts",
                  {"scope": "s", "key": "k", "worker": "a", "lease": "l", "at": 2})
        receipt = ReceiptSigner().sign({
            "outcome": "committed", "lease": "l", "resource": "run",
            "expected": 0, "version": 1, "value": "closed",
        })
        self.call("POST", "/v1/receipts", {**receipt, "at": 3})

        status, body = self.call("POST", "/v1/expire", {"expires_before": 10})
        self.assertEqual(status, 200)
        self.assertEqual(body["report"]["counts"]["expired"], 1)

        status, body = self.call("GET", "/v1/result?scope=s&key=k")
        self.assertEqual(status, 410)
        self.assertEqual(body["code"], "result_expired")

        status, body = self.call("POST", "/v1/reconcile",
                                 {"scope": "s", "key": "k"})
        self.assertEqual(status, 410)


if __name__ == "__main__":
    unittest.main()
