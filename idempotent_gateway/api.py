"""把网关接口暴露成 JSON/HTTP（仅标准库）。

路由：

- ``POST /v1/commands``           命令提交（幂等）
- ``GET  /v1/result?scope=&key=`` 按原键查确切结果
- ``GET  /v1/resource?name=``     查资源当前版本（也兼容 ``resource=``）
- ``POST /v1/attempts``           登记一次带 lease 的实际尝试
- ``POST /v1/worker-reports``     节点 prepared/unknown/no_effect 证明
- ``POST /v1/receipts``           投递权威签名回执
- ``POST /v1/state``              注入已确认资源事实（演练/对接读模型）
- ``POST /v1/expire``             执行保存期缩减
- ``GET  /v1/reconcile``          值班对账三分类
- ``POST /v1/reconcile``          带 ``scope/key`` 时先与权威对账该键
- ``GET  /healthz``

错误码与 HTTP 状态全部来自 :class:`~idempotent_gateway.models.Outcome`
和 :class:`~idempotent_gateway.models.GatewayError`。
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

from .gateway import IdempotentGateway
from .models import GatewayError, Outcome


def _first(query: dict[str, list[str]], name: str) -> Optional[str]:
    values = query.get(name)
    return values[0] if values else None


def make_handler(gateway: IdempotentGateway):
    class GatewayHTTPHandler(BaseHTTPRequestHandler):
        server_version = "IdempotentGateway/1.0"

        # -- 基础设施 -------------------------------------------------------

        def log_message(self, fmt: str, *args: Any) -> None:  # 静默常规访问日志
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def _handle_outcome(self, outcome: Outcome) -> None:
            self._send_json(outcome.http_status, outcome.to_dict())

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            if length == 0:
                return {}
            raw = self.rfile.read(length)
            try:
                body = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as error:
                raise GatewayError("invalid_request", f"请求体不是合法 JSON：{error}")
            if not isinstance(body, dict):
                raise GatewayError("invalid_request", "请求体必须是 JSON 对象")
            return body

        # -- GET ------------------------------------------------------------

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            query = parse_qs(parsed.query)
            try:
                if path == "/healthz":
                    self._send_json(200, {"ok": True, "code": "healthy"})
                    return
                if path == "/v1/result":
                    scope = _first(query, "scope")
                    key = _first(query, "key")
                    if scope is None or key is None:
                        raise GatewayError("invalid_request", "需要 scope 与 key 查询参数")
                    self._handle_outcome(gateway.get_result(scope, key))
                    return
                if path == "/v1/resource":
                    name = _first(query, "name") or _first(query, "resource")
                    if name is None:
                        raise GatewayError("invalid_request", "需要 name/resource 查询参数")
                    self._handle_outcome(gateway.get_resource(name))
                    return
                if path == "/v1/reconcile":
                    self._handle_outcome(gateway.reconcile())
                    return
                self._send_json(404, {"ok": False, "code": "not_found", "message": path})
            except GatewayError as error:
                self._send_json(error.http_status, error.to_dict())

        # -- POST -----------------------------------------------------------

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/")
            try:
                body = self._read_json()
                if path == "/v1/commands":
                    self._handle_outcome(
                        gateway.submit(
                            body["scope"],
                            body["key"],
                            body["resource"],
                            body["expected"],
                            body["body"],
                            at=body.get("at"),
                        )
                    )
                    return
                if path == "/v1/attempts":
                    self._handle_outcome(
                        gateway.start_attempt(
                            body["scope"],
                            body["key"],
                            body["worker"],
                            body["lease"],
                            at=body.get("at"),
                        )
                    )
                    return
                if path == "/v1/worker-reports":
                    extra = {
                        k: v
                        for k, v in body.items()
                        if k not in ("lease", "outcome", "at")
                    }
                    self._handle_outcome(
                        gateway.worker_report(
                            body["lease"],
                            body["outcome"],
                            at=body.get("at"),
                            **extra,
                        )
                    )
                    return
                if path == "/v1/receipts":
                    at = body.pop("at", None)
                    self._handle_outcome(gateway.accept_receipt(body, at=at))
                    return
                if path == "/v1/state":
                    self._handle_outcome(
                        gateway.observe_state(
                            body["resource"],
                            body["version"],
                            body["value"],
                            at=body.get("at"),
                            source=body.get("source", "http"),
                        )
                    )
                    return
                if path == "/v1/expire":
                    self._handle_outcome(
                        gateway.expire(
                            body.get("expires_before"),
                            now=body.get("now"),
                            at=body.get("at"),
                        )
                    )
                    return
                if path == "/v1/reconcile":
                    if "scope" in body and "key" in body:
                        self._handle_outcome(
                            gateway.reconcile_key(
                                body["scope"], body["key"], at=body.get("at")
                            )
                        )
                    else:
                        self._handle_outcome(gateway.reconcile())
                    return
                if path == "/v1/authority/commit":
                    # 节点侧调用共享权威做条件提交；权威只签发回执，
                    # 是否/何时投递 /v1/receipts 由节点决定（可模拟丢回执）。
                    from .authority import LeaseFencedError

                    try:
                        receipt = gateway.authority.conditional_commit(body["lease"])
                    except LeaseFencedError as fenced:
                        self._send_json(
                            409,
                            {
                                "ok": False,
                                "code": "lease_fenced",
                                "message": "该执行期已被权威关闭",
                                "receipt": fenced.receipt,
                            },
                        )
                        return
                    self._send_json(
                        200,
                        {"ok": True, "code": "authority_receipt", "receipt": receipt},
                    )
                    return
                if path == "/v1/authority/fence":
                    receipt = gateway.authority.fence_lease(body["lease"])
                    self._send_json(
                        200,
                        {"ok": True, "code": "authority_receipt", "receipt": receipt},
                    )
                    return
                self._send_json(404, {"ok": False, "code": "not_found", "message": path})
            except KeyError as error:
                err = GatewayError(
                    "invalid_request", f"缺少必填字段：{error}"
                )
                self._send_json(err.http_status, err.to_dict())
            except GatewayError as error:
                self._send_json(error.http_status, error.to_dict())

    return GatewayHTTPHandler


def build_server(
    host: str = "127.0.0.1",
    port: int = 8080,
    *,
    store_path: "Optional[str]" = None,
    retention_seconds: Optional[int] = None,
) -> ThreadingHTTPServer:
    gateway = IdempotentGateway(
        store_path, result_retention_seconds=retention_seconds
    )
    httpd = ThreadingHTTPServer((host, port), make_handler(gateway))
    httpd.gateway = gateway  # type: ignore[attr-defined]
    return httpd


def serve(
    host: str = "127.0.0.1",
    port: int = 8080,
    *,
    store_path: "Optional[str]" = None,
    retention_seconds: "Optional[int]" = None,
) -> None:
    httpd = build_server(
        host, port,
        store_path=store_path,
        retention_seconds=retention_seconds,
    )
    print(f"幂等命令网关监听 http://{host}:{port}（Ctrl+C 停止）")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
