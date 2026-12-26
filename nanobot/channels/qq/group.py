"""Official QQ group tools backed by the receive-all session."""

import asyncio
import json
import re
import time
from collections.abc import Awaitable, Callable, Iterator
from typing import TYPE_CHECKING, Any, cast

from nanobot.agent.tools.base import Tool, ToolResult
from nanobot.agent.tools.context import current_request_context
from nanobot.agent.tools.path_utils import resolve_workspace_path
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.agent.turn_policy import TurnPolicy
from nanobot.bus.events import InboundMessage
from nanobot.channels.napcat.group_agent import OBSERVATION_KEY, GroupMessage
from nanobot.channels.napcat.group_context import prepare_group_context
from nanobot.channels.napcat.group_rendering import render_group_messages
from nanobot.security.workspace_access import current_tool_workspace
from nanobot.utils.helpers import strip_think
from nanobot.utils.prompt_templates import render_template

if TYPE_CHECKING:
    from nanobot.session.manager import SessionManager

Reply = Callable[[str, str, list[str], list[str], list[str], str], Awaitable[list[str]]]
Recall = Callable[[str], Awaitable[None]]
Voice = Callable[[str, str, str | None], Awaitable[str]]
Transcript = Callable[[GroupMessage], Awaitable[str]]
PASSIVE_REPLY_SECONDS = 60 * 60


def _records(metadata: object, group_id: str) -> Iterator[GroupMessage]:
    if not isinstance(metadata, dict):
        return
    values = cast(dict[str, Any], metadata)
    for key in ("napcat_observation", "qq_message"):
        rows = values.get(key)
        if not isinstance(rows, list):
            continue
        for row in cast(list[object], rows):
            if not isinstance(row, dict):
                continue
            record = cast(dict[str, Any], row)
            if record.get("group_id") == group_id:
                yield GroupMessage.parse(record)


class QQGroupHistory:
    """Reuse canonical session records, including compacted history."""
    def __init__(self, group_id: str, session_key: str, sessions: "SessionManager | None") -> None:
        self.group_id = group_id
        self.session_key = session_key
        self.sessions = sessions
        self.messages: dict[str, GroupMessage] = {}

    def observe(self, message: InboundMessage) -> None:
        for record in _records(message.metadata.get("context_metadata"), self.group_id):
            self.messages[record.message_id] = record

    async def find(self, predicate: Callable[[GroupMessage], bool]) -> GroupMessage | None:
        for record in self.messages.values():
            if predicate(record):
                return record
        if self.sessions is None:
            return None
        def project(contexts: Iterator[dict[str, Any]]) -> GroupMessage | None:
            for metadata in contexts:
                for record in _records(metadata, self.group_id):
                    if predicate(record):
                        return record
            return None
        return await asyncio.to_thread(self.sessions.project_user_contexts, self.session_key, project)

    async def query(
        self, *, message_id: str = "", anchor: str = "", count: int = 50,
        keyword: str = "", sender_id: str = "", since: int = 0, until: int = 0, max_pages: int = 5,
    ) -> dict[str, Any]:
        # Newest-first, merging admitted observations with the committed session.
        limit = max(1, min(100, count))
        def select(rows: Iterator[GroupMessage], *, source_exhausted: bool = True) -> dict[str, Any]:
            seen: set[str] = set()
            matched: list[GroupMessage] = []
            past_anchor = not anchor
            scanned = 0
            after_anchor = 0
            last_id: str | None = None
            exhausted = source_exhausted
            for record in rows:
                if record.message_id in seen:
                    continue
                seen.add(record.message_id)
                scanned += 1
                if message_id:
                    if record.message_id == message_id:
                        return {"message": render_group_messages([record]), "message_id": record.message_id,
                                "sender_id": record.sender_id, "can_quote": bool(record.reference_id and record.targetable)}
                    continue
                if not past_anchor:
                    if record.message_id == anchor:
                        past_anchor = True
                    continue
                after_anchor += 1
                if after_anchor > limit * max(1, min(20, max_pages)):
                    exhausted = False
                    break
                last_id = record.message_id
                if sender_id and record.sender_id != sender_id:
                    continue
                if since and record.timestamp < since or until and record.timestamp > until:
                    continue
                if keyword.casefold() not in render_group_messages([record]).casefold():
                    continue
                if len(matched) == limit:
                    exhausted = False
                    last_id = matched[-1].message_id
                    break
                matched.append(record)
            if message_id:
                return {"error": "message_not_found_in_local_history", "scanned_messages": scanned}
            if not past_anchor:
                return {"error": "anchor_not_found_in_local_history", "scanned_messages": scanned}
            return {
                "messages": render_group_messages(list(reversed(matched))),
                "source": "local session history",
                "scanned_messages": scanned,
                "scan_complete": exhausted,
                "next_anchor": last_id if not exhausted else None,
            }

        current = sorted(self.messages.values(), key=lambda item: item.received_at_ns, reverse=True)

        def project(contexts: Iterator[dict[str, Any]]) -> dict[str, Any]:
            def records() -> Iterator[GroupMessage]:
                yield from current
                for metadata in contexts:
                    yield from reversed(list(_records(metadata, self.group_id)))
            return select(records())

        if self.sessions is not None:
            return await asyncio.to_thread(self.sessions.project_user_contexts, self.session_key, project)
        return select(iter(current))


class HistoryTool(Tool):
    _plugin_discoverable = False

    def __init__(self, name: str, history: QQGroupHistory) -> None:
        self._name = name
        self.history = history

    @property
    def name(self) -> str:
        return self._name

    @property
    def read_only(self) -> bool:
        return True

    @property
    def description(self) -> str:
        if self.name == "get_message":
            return "Retrieve one observed message in this QQ group, including local attachment paths. Use read_file to inspect images."
        return "Read or search locally received QQ group history, including saved attachment paths. Use read_file to inspect images. Messages not received by the bot are unavailable."

    @property
    def parameters(self) -> dict[str, Any]:
        properties: dict[str, Any] = {}
        if self.name == "get_message":
            properties["message_id"] = {"type": "string", "description": "Exact QQ message_id from current message metadata or group history (leading # optional)."}
        else:
            properties.update({
                "anchor": {"type": "string"},
                "count": {"type": "integer", "minimum": 1, "maximum": 100},
            })
            if self.name == "search_chat_history":
                properties.update({
                    "keyword": {"type": "string"},
                    "sender_id": {"type": "string"},
                    "since": {"type": "integer", "minimum": 0},
                    "until": {"type": "integer", "minimum": 0},
                    "max_pages": {"type": "integer", "minimum": 1, "maximum": 20},
                })
        return {"type": "object", "properties": properties,
                "required": ["message_id"] if self.name == "get_message" else [],
                "additionalProperties": False}

    async def execute(self, **kwargs: Any) -> ToolResult:
        for field in ("message_id", "anchor"):
            if field in kwargs:
                kwargs[field] = kwargs[field].removeprefix("#")
        result = await self.history.query(**kwargs)
        return ToolResult(json.dumps(result, ensure_ascii=False), is_error="error" in result)


class PassiveReply(Tool):
    def __init__(self, group_id: str, reply: Reply, history: QQGroupHistory, *, name: str = "send_message") -> None:
        self.group_id = group_id
        self.reply = reply
        self.history = history
        self._name = name
        self.anchor: tuple[int, str] | None = None

    @property
    def name(self) -> str:
        return self._name

    @property
    def description(self) -> str:
        return ("Quote the current message, an observed earlier message, or a message sent by the bot. " if self.name == "reply_message" else "") + "Send text, images, or files to this QQ group. Use mentions with exact member_openid / sender_id to mention observed group members."

    @property
    def parameters(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "content": {"type": "string"},
                "media": {"type": "array", "items": {"type": "string"}, "description": "Image paths or HTTP(S) image URLs."},
                "files": {"type": "array", "items": {"type": "string"}, "description": "Local paths to send as files."},
                "continue_response": {"type": "boolean", "default": False},
                "mentions": {"type": "array", "items": {"type": "string"},
                             "description": "Exact member_openid / sender_id of each observed group member, from current message metadata or group history; not a display name or QQ number."},
                **({"message_id": {"type": "string", "description": "Exact QQ message_id from current message metadata, group history, or send receipt (leading # optional)."}} if self.name == "reply_message" else {}),
            },
            "required": ["content"] + (["message_id"] if self.name == "reply_message" else []),
            "additionalProperties": False,
        }

    def observe(self, message: InboundMessage) -> None:
        for record in [*message.metadata.get(OBSERVATION_KEY, []), *(r.wire() for r in _records(message.metadata.get("context_metadata"), self.group_id))]:
            if record["group_id"] != self.group_id or not record["targetable"]:
                continue
            if self.anchor is None or record["time"] >= self.anchor[0]:
                self.anchor = record["time"], record["message_id"]

    @staticmethod
    def _resolve(refs: list[str], *, allow_urls: bool) -> list[str]:
        if not refs:
            return []
        context = current_request_context()
        if context is None or context.workspace is None:
            raise ValueError("QQ attachment sends require an active agent request")
        access = current_tool_workspace(context.workspace)
        result: list[str] = []
        for ref in refs:
            if allow_urls and ref.startswith(("http://", "https://")):
                result.append(ref)
            else:
                result.append(str(resolve_workspace_path(ref, context.workspace, access.allowed_root)))
        return result

    async def execute(self, **kwargs: Any) -> ToolResult:
        if not self.anchor or not self.anchor[1] or time.time() >= self.anchor[0] + PASSIVE_REPLY_SECONDS:
            return ToolResult("No current QQ passive reply target.", is_error=True, continue_response=False)
        try:
            content = strip_think(kwargs["content"]).strip()
            media = self._resolve(kwargs.get("media") or [], allow_urls=True)
            files = self._resolve(kwargs.get("files") or [], allow_urls=False)
            mentions = cast(list[str], kwargs.get("mentions") or [])
            for member in mentions:
                if not re.fullmatch(r"[A-Za-z0-9_-]+", member) or not await self.history.find(lambda row: row.sender_id == member):
                    raise ValueError("Mention target has not been observed in this group")
            if not content and not media and not files and not mentions:
                raise ValueError("A message requires text, images, or files")
            target = kwargs.get("message_id", "").removeprefix("#")
            if self.name == "reply_message" and not target:
                raise ValueError("A quote requires a target message ID")
            ids = await self.reply(self.anchor[1], content, media, files, mentions, target)
        except (ValueError, PermissionError, OSError) as exc:
            return ToolResult(str(exc), is_error=True)
        return ToolResult(json.dumps({"status": "succeeded", "message_id": ids[-1] if ids else None, "message_ids": ids}), continue_response=kwargs.get("continue_response", False))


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


def _history_registry(tools: ToolRegistry, history: QQGroupHistory, *, passive: bool) -> ToolRegistry:
    registry = ToolRegistry()
    for name in tools.tool_names:
        if (not passive or name != "message") and (tool := tools.get(name)) is not None:
            registry.register(tool)
    for name in ("get_message", "get_chat_history", "search_chat_history"):
        registry.register(HistoryTool(name, history))
    return registry


class NativeAction(Tool):
    _plugin_discoverable = False

    def __init__(self, name: str, send: PassiveReply, recall: Recall,
                 transcribe: Transcript, voice: Voice | None) -> None:
        self._name = name
        self.send = send
        self.recall = recall
        self.transcribe = transcribe
        self.voice = voice

    @property
    def name(self) -> str:
        return self._name

    @property
    def read_only(self) -> bool:
        return self.name == "get_voice_transcript"

    @property
    def description(self) -> str:
        return {
            "recall_message": "Recall a message this bot sent to this QQ group within two minutes.",
            "send_voice": "Synthesize text and send a native QQ voice message.",
            "get_voice_transcript": "Transcribe a voice message observed in this QQ group.",
        }[self.name]

    @property
    def parameters(self) -> dict[str, Any]:
        properties: dict[str, Any] = {"message_id": {"type": "string"}}
        required = ["message_id"]
        if self.name == "send_voice":
            properties = {"text": {"type": "string"}, "instruction": {"type": "string"}}
            required = ["text"]
        if not self.read_only:
            properties["continue_response"] = {"type": "boolean", "default": False}
        return {"type": "object", "properties": properties, "required": required, "additionalProperties": False}

    async def execute(self, **kwargs: Any) -> ToolResult:
        try:
            if self.name == "get_voice_transcript":
                target = kwargs["message_id"].removeprefix("#")
                record = await self.send.history.find(lambda row: row.message_id == target)
                if record is None:
                    raise ValueError("Voice message not found in this group")
                return ToolResult(json.dumps({"message_id": target, "transcript": await self.transcribe(record)}, ensure_ascii=False))
            if self.name == "recall_message":
                await self.recall(kwargs["message_id"].removeprefix("#"))
                result = {"status": "succeeded"}
            else:
                if self.voice is None or not self.send.anchor or time.time() >= self.send.anchor[0] + PASSIVE_REPLY_SECONDS:
                    raise ValueError("No current QQ passive reply target or speech synthesis unavailable")
                result = {"status": "succeeded", "message_id": await self.voice(
                    self.send.anchor[1], strip_think(kwargs["text"]).strip(), kwargs.get("instruction"))}
            return ToolResult(json.dumps(result), continue_response=kwargs.get("continue_response", False))
        except (ValueError, PermissionError, OSError, RuntimeError) as exc:
            return ToolResult(str(exc), is_error=True)


def group_policy(
    message: InboundMessage, group_id: str, tools: ToolRegistry, reply: Reply,
    history: QQGroupHistory, recall: Recall, transcribe: Transcript, voice: Voice | None,
    *, passive: bool,
) -> TurnPolicy:
    send = PassiveReply(group_id, reply, history)
    quote = PassiveReply(group_id, reply, history, name="reply_message")
    def observe(item: InboundMessage) -> None:
        send.observe(item)
        quote.observe(item)
        history.observe(item)
    observe(message)
    registry = _history_registry(tools, history, passive=passive)
    registry.register(send)
    registry.register(quote)
    for name in ("recall_message", "get_voice_transcript", "send_voice"):
        if name != "send_voice" or voice is not None:
            registry.register(NativeAction(name, send, recall, transcribe, voice))
    if passive:
        registry.register(StaySilent())
    return TurnPolicy(
        registry, render_template("agent/qq_official_group_policy.md") if passive else "",
        tool_only_output=passive, observe_input=observe, prepare_messages=prepare_group_context,
    )
