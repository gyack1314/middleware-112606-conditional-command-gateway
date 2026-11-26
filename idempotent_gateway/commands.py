"""合成命令处理器注册表。

网关核心只认识“期望版本 + 权威条件提交”，不关心 body 具体是什么业务。
新的合成命令只需实现 :class:`CommandHandler` 并用
``registry.register(...)`` 接入，仿真节点与权威提交即可反复使用。

body 约定（与演练资料一致）：

- 字符串 ``"close"`` / ``"seal"``：命令类型就是字符串本身；
- 对象 ``{"type": "counter", "amount": 2}``：用 ``type`` 字段解析。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional, Protocol


class CommandValidationError(ValueError):
    """命令内容本身不合法；在首次接收时即可拒绝，不建立幂等身份。"""


class CommandNotApplicable(Exception):
    """版本检查通过，但按资源当前业务状态该命令不能应用。

    权威会把它兑换成一张 ``failed_precondition`` 回执，而不是让节点自行写入。
    """


class CommandHandler(Protocol):
    name: str

    def validate(self, body: Any) -> None:
        """首次接收时的内容校验；不合法抛 :class:`CommandValidationError`。"""
        ...

    def next_value(self, resource: str, current_value: Any, body: Any) -> Any:
        """在权威处、版本检查通过后计算新的资源值（必须是纯函数式的一次变换）。"""
        ...


def command_type_of(body: Any) -> str:
    if isinstance(body, str) and body:
        return body
    if isinstance(body, dict) and isinstance(body.get("type"), str) and body["type"]:
        return body["type"]
    raise CommandValidationError(
        "body 必须是非空字符串，或带非空 type 字段的对象"
    )


@dataclass
class LambdaCommandHandler:
    """用两个函数快速接入新合成命令。"""

    name: str
    apply: Any  # (resource, current_value, body) -> new_value
    validator: Optional[Any] = None  # (body) -> None

    def validate(self, body: Any) -> None:
        if self.validator is not None:
            self.validator(body)

    def next_value(self, resource: str, current_value: Any, body: Any) -> Any:
        return self.apply(resource, current_value, body)


class CommandRegistry:
    def __init__(self, *, register_builtins: bool = True) -> None:
        self._handlers: dict[str, CommandHandler] = {}
        if register_builtins:
            self.register_builtins()

    def register(self, handler: CommandHandler, *, override: bool = False) -> None:
        if not getattr(handler, "name", None):
            raise ValueError("命令处理器必须有 name")
        if handler.name in self._handlers and not override:
            raise ValueError(f"命令类型已登记：{handler.name}")
        self._handlers[handler.name] = handler

    def get(self, name: str) -> CommandHandler:
        try:
            return self._handlers[name]
        except KeyError:
            raise CommandValidationError(f"未登记的合成命令类型：{name}") from None

    def handler_for(self, body: Any) -> CommandHandler:
        return self.get(command_type_of(body))

    def validate_body(self, body: Any) -> str:
        name = command_type_of(body)
        handler = self.get(name)
        handler.validate(body)
        return name

    def register_builtins(self) -> None:
        # 演练资料中的两个合成命令：open -> closed，trial -> sealed。
        self.register(
            LambdaCommandHandler(
                name="close",
                apply=lambda resource, value, body: "closed",
            )
        )
        self.register(
            LambdaCommandHandler(
                name="seal",
                apply=lambda resource, value, body: "sealed",
            )
        )
        self.register(
            LambdaCommandHandler(
                name="reopen",
                apply=lambda resource, value, body: "open",
            )
        )

        def _validate_set_note(body: Any) -> None:
            if not isinstance(body, dict) or not isinstance(body.get("text"), str):
                raise CommandValidationError("set_note 需要字符串 text 字段")

        def _set_note(resource: str, value: Any, body: Any) -> dict[str, Any]:
            text = body["text"]
            base = value if isinstance(value, dict) else {}
            merged = dict(base)
            merged["note"] = text
            return merged

        self.register(
            LambdaCommandHandler(
                name="set_note",
                validator=_validate_set_note,
                apply=_set_note,
            )
        )

        # 演示“接入新命令”的可计数累加器；仿真测试也用它验证恰好一次。
        counter_state = {"applications": 0}

        def _increment(resource: str, value: Any, body: Any) -> int:
            amount = body.get("amount", 1) if isinstance(body, dict) else 1
            if not isinstance(amount, int) or isinstance(amount, bool) or amount <= 0:
                raise CommandValidationError("increment 需要正整数 amount")
            counter_state["applications"] += 1
            current = value if isinstance(value, int) else 0
            return current + amount

        increment_handler = LambdaCommandHandler(
            name="increment",
            validator=lambda body: None,
            apply=_increment,
        )
        # 暴露计数，供“副作用恰好一次”的仿真断言使用。
        increment_handler.application_count = lambda: counter_state["applications"]  # type: ignore[attr-defined]
        self.register(increment_handler)
