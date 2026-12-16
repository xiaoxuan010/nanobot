"""Text actions for official QQ receive-all group turns."""

import time
from collections.abc import Awaitable, Callable
from typing import Any

from nanobot.agent.tools.base import Tool, ToolResult
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.agent.turn_policy import TurnPolicy
from nanobot.bus.events import InboundMessage
from nanobot.channels.napcat.group_agent import OBSERVATION_KEY
from nanobot.utils.prompt_templates import render_template

Reply = Callable[[str, str], Awaitable[None]]
# QQ v2 group messages POST measures the window from the original send time.
PASSIVE_REPLY_SECONDS = 60 * 60


class PassiveReply(Tool):
    def __init__(self, group_id: str, reply: Reply) -> None:
        self.group_id = group_id
        self.reply = reply
        self.anchor: tuple[int, str] | None = None

    @property
    def name(self) -> str:
        return "send_message"

    @property
    def description(self) -> str:
        return "Send one text message to this QQ group without a quote card."

    @property
    def parameters(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {"content": {"type": "string", "minLength": 1}},
            "required": ["content"],
            "additionalProperties": False,
        }

    def observe(self, message: InboundMessage) -> None:
        for record in message.metadata.get(OBSERVATION_KEY, []):
            if record["group_id"] != self.group_id or not record["targetable"]:
                continue
            if self.anchor is None or record["time"] >= self.anchor[0]:
                self.anchor = record["time"], record["message_id"]

    async def execute(self, **kwargs: Any) -> ToolResult:
        if not self.anchor or not self.anchor[1] or time.time() >= self.anchor[0] + PASSIVE_REPLY_SECONDS:
            return ToolResult("No current QQ passive reply target.", is_error=True, continue_response=False)
        await self.reply(self.anchor[1], kwargs["content"])
        return ToolResult('{"status":"succeeded"}', continue_response=False)


class StaySilent(Tool):
    @property
    def name(self) -> str:
        return "stay_silent"

    @property
    def description(self) -> str:
        return "End this response without sending another message."

    @property
    def parameters(self) -> dict[str, Any]:
        return {"type": "object", "properties": {}, "additionalProperties": False}

    async def execute(self, **kwargs: Any) -> ToolResult:
        return ToolResult('{"status":"silence_selected"}', continue_response=False)


def passive_group_policy(
    message: InboundMessage, group_id: str, tools: ToolRegistry, reply: Reply,
) -> TurnPolicy:
    send = PassiveReply(group_id, reply)
    send.observe(message)
    registry = ToolRegistry()
    for name in tools.tool_names:
        if name != "message" and (tool := tools.get(name)) is not None:
            registry.register(tool)
    registry.register(send)
    registry.register(StaySilent())
    return TurnPolicy(
        registry, render_template("agent/qq_official_group_policy.md"),
        tool_only_output=True, observe_input=send.observe,
    )
