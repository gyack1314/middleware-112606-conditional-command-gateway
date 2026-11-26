"""幂等条件命令网关。

用稳定身份 (scope, key) + 语义指纹保证：

- 首次接收钉住命令作用的期望版本与全部语义；
- 同键同语义重发拿回已知进度/原始结果；
- 同键换资源、期望版本或内容报 ``idempotency_conflict``；
- 超时只产生“不明尝试”，凭 lease 绑定的 no_effect 或权威 fenced
  才能关闭旧执行期并重新发起；
- 只有权威签名的 committed / failed_precondition 回执才是终局证明；
- 首次提交结果与原键永久绑定，资源随后的新写不影响原查询；
- 保存期后旧键只返回 result_expired 墓碑，绝不被静默执行成新命令。

快速使用::

    from idempotent_gateway import IdempotentGateway

    gw = IdempotentGateway(".state/gateway.json")
    gw.submit("desk", "k", "run", 2, "close", at=1)
"""

from .authority import (
    ExecutionAuthority,
    LeaseFencedError,
    ReceiptSigner,
)
from .commands import (
    CommandRegistry,
    CommandValidationError,
    LambdaCommandHandler,
)
from .gateway import IdempotentGateway
from .models import (
    AttemptState,
    Code,
    CommandStatus,
    GatewayError,
    Outcome,
    fingerprint,
)
from .store import JsonFileStore, MemoryStore

__all__ = [
    "IdempotentGateway",
    "ExecutionAuthority",
    "LeaseFencedError",
    "ReceiptSigner",
    "CommandRegistry",
    "CommandValidationError",
    "LambdaCommandHandler",
    "AttemptState",
    "Code",
    "CommandStatus",
    "GatewayError",
    "Outcome",
    "fingerprint",
    "JsonFileStore",
    "MemoryStore",
]

__version__ = "1.0.0"
