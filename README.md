# 条件命令网关的幂等身份与不明执行结算

scope 是独立调用者命名空间。version 按 resource 单调递增。authority 独立提供可核实的条件决定。lease 标识一次执行资格，封闭后原节点无权再提交。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **state**　resource/version/value 的已确认初态或其它调用写入事实。
- **request**　scope/key/resource/expected/body，at 为达到网关的秒点。
- **attempt**　scope/key 交给 worker，lease 标识本次。
- **worker**　lease 对应的 prepared、unknown 或 no_effect；no_effect 必须绑定本次执行。
- **authority**　lease 对应的 committed、failed_precondition 或 fenced，包含 resource/expected；committed 提供 version/value。
- **lookup**　查 scope/key，或按 resource 查当前版本。
- **expire**　尝试缩减 expires_before 前已结清的详细结果；仍可识别该键已用过。
- **restart**　网关重启。

## 示例

- lost-success-and-new-current-version.jsonl
- fence-before-retry-and-racing-update.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。

---

# 幂等网关实现（标准库 Python 3.11）

`idempotent_gateway/` 把上述契约实现为可直接调用的网关，并提供 JSONL 回放、
HTTP/JSON 接口、值班对账、保存期缩减，以及可接入新合成命令/仿真节点的扩展点。

```
idempotent_gateway/
  models.py      # 状态码、Outcome、命令/尝试/资源记录、语义指纹
  store.py       # MemoryStore 与原子写入、可重启恢复的 JsonFileStore
  authority.py   # 共享执行权威：HMAC 签名回执、条件提交、原子 fence
  commands.py    # 合成命令处理器协议/注册表（close/seal/increment/...）
  gateway.py     # IdempotentGateway 核心状态机（全部实际用例接口）
  nodes.py       # SimulatedNode、NodeScript、ReliableExecutor、Simulation
  drill.py       # JSONL -> 网关真实接口的有序回放（restart 真的重建网关）
  acceptance.py  # 对两个示例的逐拍不变量验收
  api.py         # 标准库 ThreadingHTTPServer 的 HTTP/JSON 接口
  cli.py         # python3 -m idempotent_gateway {drill,verify,sim,serve}
drills/          # 额外演练（提前改派被挡、no_effect、新键重提）
run_drills.py    # 一键打印两个示例轨迹并验收
```

## 立即验证

```bash
python3 scenario_reader.py examples     # 原有：清点演练消息
python3 -m unittest discover -v         # 全部单元/接口/场景测试
python3 run_drills.py                   # 打印两条给定演练轨迹并逐拍验收
python3 -m idempotent_gateway verify    # 同上，仅验收清单
python3 -m idempotent_gateway drill examples
python3 -m idempotent_gateway sim --seeds 100   # 两节点混沌：恰好一次副作用
```

## 需求 → 机制 → 验证位置

| 要求 | 实现机制 | 验证 |
| --- | --- | --- |
| 一条命令含 scope/键/资源/期望版本/内容，首次接收钉住作用版本 | `submit()` 计算 `sha256(resource,expected,body)` 指纹，记录 `target_version=expected` | `test_first_receipt_pins_target_version`、示例 at=1 |
| 同键同语义重发拿回已知进度 | 指纹相同则不新建身份/尝试，返回 received/in_doubt/succeeded/precondition_failed | 示例 at=7；`test_same_semantics_are_idempotent...` |
| 同键换内容或前提报冲突 | 指纹不同 → `409 idempotency_conflict`，并回显已存语义 | 示例 at=8；`test_same_key_changed_precondition_or_body_conflicts` |
| 可在两个都能兑现该资源的节点间改派 | `start_attempt(worker, lease)`；fence/no_effect 后放行，epoch 单调 +1；`Simulation` 内置 `let/right` 两节点 | 示例 at=7；`test_custom_node_behavior_and_two_serving_nodes` |
| 超时不能证明未执行 | `dispatched/unknown/prepared` 都是 **live blocker**，期间第二个 attempt 返回 `409 attempt_blocked` | `test_timeout_or_unknown_blocks_blind_retry`、额外演练 at=5 |
| 凭“对应尝试的未执行证明”才能重发 | 绑定 lease/epoch/worker 的 `no_effect` proof 关闭该尝试后可新派发 | 额外演练 at=6→7；`test_no_effect_proof_allows_new_attempt...` |
| 或凭权威确认未提交并关闭执行期 | `ExecutionAuthority.fence_lease` 原子：无结论才 fence；已有 committed 则返回原结论。网关见 `fenced` 回执才放行新 lease | 示例 at=6→7；`test_fence_is_atomic_and_blocks_later_commit` |
| 短暂准备承诺不等于成功 | worker `prepared` 只改尝试状态；只有权威签名回执能结算命令 | `test_prepared_alone_is_not_success` |
| 迟到准备/旧消息不能覆盖新写入 | fenced/终局尝试的后续 worker 消息 → `stale_message_ignored`；资源读模型按版本单调；权威按 `expected==current` 作条件决定 | 示例 at=9/10/11；`test_late_prepared_after_fence_is_ignored` |
| 可按原键查确切结果 / 按资源查当前版本 | `get_result(scope,key)`、`get_resource(name)`；HTTP `GET /v1/result`、`GET /v1/resource` | 示例 at=9/10 |
| 首次提交后结果与原键永久绑定，丢回复/新写/重启都不变 | `CommandRecord.result={version,value}` 不可变；JSON 原子快照可在新进程对象恢复；资源当前版本可继续前进 | 示例 at=5→7；`test_durable_store_recovers...` |
| 权威先看到结果、网关后知道 | `reconcile_key()`/重复 `submit()` 轮询 `authority.get_decision/query_command` 并吸收；吸收前新 attempt 仍被挡，旧重试不会变成对新版本的写 | `test_authority_first_decision_is_adopted_by_retry`、demo 故事一 |
| 值班区分前提不成立/尚不明/已成功并找到实际尝试 | `reconcile()` 三桶 + pending/expired，每条带 `attempts[].lease/worker/epoch/state/proof/receipt` | `test_reconcile_separates_three_categories...` |
| 已结清结果可配保存期；有未明尝试不得清除身份 | `expire(expires_before=)` 或构造 `result_retention_seconds`；live blocker 存在时整键进 `retained_in_doubt`，绝不缩减 | 示例 at=4；`test_in_doubt_identity_cannot_be_expired...` |
| 过期后旧查询不得静默执行成新命令 | 结清记录缩减为只留指纹/审计引用的 `expired` 墓碑；任何重发返回 `410 result_expired`（语义不符仍优先 409） | 示例 at=13→14；`test_settled_result_expires_to_tombstone...` |
| 调用方想重来：新键 + 新期望版本 | 新 `(scope,key)` 建立独立身份并钉住新 expected | `drills/retry-blocked-until-proof.jsonl` at=12 |

## Python 接口

```python
from idempotent_gateway import IdempotentGateway, MemoryStore

gw = IdempotentGateway("/var/lib/gateway/snapshot.json")  # 路径=持久化；None=内存

gw.submit("desk", "k", "run", expected=2, body="close", at=1)
gw.start_attempt("desk", "k", worker="right", lease="q", at=2)
gw.worker_report("q", "prepared", at=3)          # unknown / no_effect 同理
gw.accept_receipt(signed_authority_receipt, at=4) # 验 HMAC + 绑定 resource/expected

gw.get_result("desk", "k")     # 原键的确切结果/已知进度
gw.get_resource("run")         # 资源当前版本
gw.reconcile()                 # 值班三分类报告
gw.expire(expires_before=100)  # 保存期缩减
gw.reconcile_key("desk", "k")  # 主动向共享权威对账（吸收迟到结论）
```

正常的业务拒绝（冲突 409、不明 200、前提失败 412、过期 410、尝试被挡 409）
都返回 `Outcome`（含稳定 `.code` / `.http_status` / `.command` / `.report`）；
引用不存在或输入非法才抛 `GatewayError`。

### HTTP/JSON 接口

```bash
python3 -m idempotent_gateway serve --host 127.0.0.1 --port 8080 --store /tmp/gw.json

curl -s localhost:8080/v1/commands -d '{
  "scope":"desk","key":"k","resource":"run","expected":2,"body":"close"}'
curl -s localhost:8080/v1/attempts -d '{
  "scope":"desk","key":"k","worker":"right","lease":"q"}'
curl -s 'localhost:8080/v1/result?scope=desk&key=k'
curl -s 'localhost:8080/v1/resource?name=run'
curl -s localhost:8080/v1/reconcile
```

其余路由：`POST /v1/worker-reports`、`POST /v1/receipts`（须为权威 HMAC 签名回执）、
`POST /v1/state`、`POST /v1/expire`、`POST /v1/reconcile`、
`POST /v1/authority/commit`、`POST /v1/authority/fence`、`GET /healthz`。
真实部署时权威是独立服务、密钥与网关分离；demo 服务器把二者组装在同一进程，
但网关只通过“验签后的回执”信任权威，进程边界可以直接换成 HTTP 客户端。

## 接入新的合成命令

```python
from idempotent_gateway import CommandRegistry, LambdaCommandHandler
from idempotent_gateway.commands import CommandValidationError

def validate_rename(body):
    if not isinstance(body, dict) or not isinstance(body.get("to"), str):
        raise CommandValidationError("rename 需要字符串 to 字段")

registry = CommandRegistry()
registry.register(LambdaCommandHandler(
    name="rename",
    validator=validate_rename,
    apply=lambda resource, value, body: body["to"],  # 版本检查通过后在权威处执行
))
gw = IdempotentGateway(registry=registry)
```

`body` 为字符串时命令类型即字符串本身（`"close"`、`"seal"`）；
对象时取 `body["type"]`。内置 `increment` 处理器带应用计数，
混沌仿真用它断言“无论多少超时/改派/丢回执，业务副作用恰好一次”。

## 接入新的仿真节点 / 真实节点

- 仿真：实现节点原语组合，或给 `ReliableExecutor` 传
  `script_for_new_attempt`（返回 `NodeScript`：no_effect / unknown /
  prepared-silent / commit / 丢回执 / 竞态写入）。见 `idempotent_gateway/demo.py`。
- 真实节点恢复协议：重发先 `get_result`/`reconcile_key`；若有 live lease，
  先取绑定该 lease 的 `no_effect` 证明，或请权威 `fence_lease`：
  权威返回已存在的 committed/failed_precondition 就吸收，返回 fenced 才用
  **新 lease** 改派；节点只有拿到权威条件提交回执后，才能让网关对客户确认成功。

## 设计要点

1. **身份与语义分离**：`(scope,key)` 是身份；`(resource,expected,body)` 的
   SHA-256 是不可变语义。身份永久保留（至少保留墓碑），语义冲突永远 409。
2. **不明优先于重复**：没有“未执行证明”或“fence 证明”的尝试一律视为可能已执行，
   安全系统宁可让值班对账，也不第二次写。
3. **权威决定不可变、可核实**：每个 lease 的第一份决定永久有效，HMAC 防篡改；
   fence 与提交在权威内是同一个原子判断，消除“网关以为超时、节点其实已提交”的缝。
4. **结果与当前版本分离**：原键保存“那一版 + 对应结果”，资源读模型继续随新写前进。
5. **过期不是删除身份去重能力**：只缩减详细结果，留下指纹墓碑；旧键得到 410，
   永远不会被当成一条没见过的新命令重新执行。
