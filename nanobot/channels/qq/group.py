"""Official QQ group tools backed by the receive-all session."""

import asyncio
import json
import re
import sqlite3
import time
from collections.abc import Awaitable, Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from loguru import logger

from nanobot.agent.tools.base import Tool, ToolResult
from nanobot.agent.tools.context import current_request_context
from nanobot.agent.tools.path_utils import resolve_workspace_path
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.agent.turn_policy import TurnPolicy
from nanobot.bus.events import InboundMessage
from nanobot.channels.napcat.group_agent import OBSERVATION_KEY, GroupMessage
from nanobot.channels.napcat.group_context import prepare_group_context
from nanobot.channels.napcat.group_rendering import render_group_messages
from nanobot.channels.qq.aliases import Kind, QQAliases
from nanobot.channels.qq.images import (
    DEFAULT_IMAGE_RETENTION_DAYS,
    save_workspace_image,
    workspace_image_path,
)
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
    def __init__(
        self, group_id: str, session_key: str, sessions: "SessionManager | None", aliases: QQAliases | None = None,
    ) -> None:
        self.group_id = group_id
        self.session_key = session_key
        self.sessions = sessions
        self.aliases = aliases
        self.messages: dict[str, GroupMessage] = {}

    def encode(self, kind: Kind, value: str) -> str:
        if self.aliases:
            try:
                return self.aliases.encode(kind, self.group_id, value)
            except sqlite3.Error:
                # A successful QQ send must not be turned into a failed tool
                # receipt (and potential duplicate send) by alias storage.
                logger.warning("QQ alias storage unavailable; returning original ID")
        return value

    def decode(self, kind: Kind, value: str) -> str:
        return self.aliases.decode(kind, self.group_id, value) if self.aliases else value.removeprefix("#")

    def render(self, messages: list[GroupMessage]) -> str:
        if self.aliases:
            try:
                return render_group_messages(self.aliases.project(messages))
            except sqlite3.Error:
                logger.warning("QQ alias storage unavailable; rendering original IDs")
        return render_group_messages(messages)

    def prepare_messages(self, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not self.aliases:
            return prepare_group_context(messages)
        aliases = self.aliases
        # Allocate once for the complete projection rather than opening a
        # SQLite transaction for each observation batch or split fragment.
        records: list[GroupMessage] = []
        for entry in messages:
            metadata = cast(dict[str, Any], entry.get("context_metadata") or {})
            for key in ("napcat_observation", "napcat_query_observation"):
                records.extend(GroupMessage.parse(record) for record in cast(list[dict[str, Any]], metadata.get(key) or []))
        try:
            lookup = aliases.allocate(aliases.record_keys(records))
            projected = prepare_group_context(messages, project_observations=lambda rows: aliases.project(rows, lookup))
            return aliases.project_runtime_context(projected, self.group_id)
        except sqlite3.Error:
            logger.warning("QQ alias storage unavailable; projecting original IDs")
            return prepare_group_context(messages)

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
                        return {"message": self.render([record]), "message_id": self.encode("m", record.message_id),
                                "sender_id": self.encode("u", record.sender_id), "can_quote": bool(record.reference_id and record.targetable)}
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
                "messages": self.render(list(reversed(matched))),
                "source": "local session history",
                "scanned_messages": scanned,
                "scan_complete": exhausted,
                "next_anchor": self.encode("m", last_id) if not exhausted and last_id else None,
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
            return "Retrieve one observed message in this QQ group, including image IDs and file paths. Use get_image to inspect cached images by ID."
        return "Read or search locally received QQ group history, including image IDs and file paths. Use get_image to inspect cached images by ID. Messages not received by the bot are unavailable."

    @property
    def parameters(self) -> dict[str, Any]:
        properties: dict[str, Any] = {}
        if self.name == "get_message":
            properties["message_id"] = {"type": "string", "description": "QQ message ID from current metadata or history, including short m123 IDs (leading # optional)."}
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
        try:
            for field in ("message_id", "anchor"):
                if field in kwargs and kwargs[field]:
                    kwargs[field] = self.history.decode("m", kwargs[field])
            if kwargs.get("sender_id"):
                kwargs["sender_id"] = self.history.decode("u", kwargs["sender_id"])
        except ValueError as exc:
            return ToolResult(str(exc), is_error=True)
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
                "media": {"type": "array", "items": {"type": "string"}, "description": "Image IDs (i123), image paths or HTTP(S) image URLs."},
                "files": {"type": "array", "items": {"type": "string"}, "description": "Local paths to send as files."},
                "continue_response": {"type": "boolean", "default": False},
                "mentions": {"type": "array", "items": {"type": "string"},
                             "description": "Member ID (short u123 or original member_openid) of each observed group member from current metadata or history; not a display name."},
                **({"message_id": {"type": "string", "description": "QQ message ID (short m123 or original) from current metadata, group history or send receipt (leading # optional)."}} if self.name == "reply_message" else {}),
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
            if allow_urls and (ref.startswith(("http://", "https://")) or re.fullmatch(r"i[1-9][0-9]*", ref)):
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
            mentions = [self.history.decode("u", member) for member in cast(list[str], kwargs.get("mentions") or [])]
            for member in mentions:
                if not re.fullmatch(r"[A-Za-z0-9_-]+", member) or not await self.history.find(lambda row: row.sender_id == member):
                    raise ValueError("Mention target has not been observed in this group")
            if not content and not media and not files and not mentions:
                raise ValueError("A message requires text, images, or files")
            target = self.history.decode("m", kwargs.get("message_id", ""))
            if self.name == "reply_message" and not target:
                raise ValueError("A quote requires a target message ID")
            ids = await self.reply(self.anchor[1], content, media, files, mentions, target)
        except (ValueError, PermissionError, OSError) as exc:
            return ToolResult(str(exc), is_error=True)
        ids = [self.history.encode("m", raw) for raw in ids]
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
                target = self.send.history.decode("m", kwargs["message_id"])
                record = await self.send.history.find(lambda row: row.message_id == target)
                if record is None:
                    raise ValueError("Voice message not found in this group")
                return ToolResult(json.dumps({"message_id": self.send.history.encode("m", target), "transcript": await self.transcribe(record)}, ensure_ascii=False))
            if self.name == "recall_message":
                await self.recall(self.send.history.decode("m", kwargs["message_id"]))
                result = {"status": "succeeded"}
            else:
                if self.voice is None or not self.send.anchor or time.time() >= self.send.anchor[0] + PASSIVE_REPLY_SECONDS:
                    raise ValueError("No current QQ passive reply target or speech synthesis unavailable")
                raw_id = await self.voice(
                    self.send.anchor[1], strip_think(kwargs["text"]).strip(), kwargs.get("instruction"))
                result = {"status": "succeeded", "message_id": self.send.history.encode("m", raw_id)}
            return ToolResult(json.dumps(result), continue_response=kwargs.get("continue_response", False))
        except (ValueError, PermissionError, OSError, RuntimeError) as exc:
            return ToolResult(str(exc), is_error=True)


ImageFetch = Callable[[str], Awaitable[tuple[tuple[bytes, str], str]]]


class GetImage(Tool):
    _plugin_discoverable = False

    def __init__(self, fetch: ImageFetch) -> None:
        self.fetch = fetch

    @property
    def name(self):
        return "get_image"

    @property
    def description(self):
        return "Read a cached QQ image by its stable current-group image ID, e.g. i123. Expired images cannot be retrieved."

    @property
    def parameters(self):
        return {"type": "object", "properties": {"image_id": {"type": "string"}}, "required": ["image_id"], "additionalProperties": False}

    async def execute(self, **kwargs: Any) -> Any:
        from nanobot.utils.helpers import build_image_content_blocks

        alias = kwargs["image_id"]
        try:
            (raw, mime), ref = await self.fetch(alias)
            return build_image_content_blocks(raw, mime, ref, f"[image: {alias}]")
        except ValueError as exc:
            return ToolResult.error(str(exc))
        except OSError:
            return ToolResult.error("Image unavailable in this group.")


class SaveImage(Tool):
    _plugin_discoverable = False

    def __init__(self, fetch: ImageFetch, private_root: Path) -> None:
        self.fetch = fetch
        self.private_root = private_root

    @property
    def name(self) -> str:
        return "save_image"

    @property
    def description(self) -> str:
        return "Save an original QQ image by its current-group iID as a permanent workspace file. Creates an independent copy without overwriting existing files."

    @property
    def parameters(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "image_id": {"type": "string", "description": "QQ image ID, e.g. i123"},
                "path": {"type": "string", "description": "Workspace-relative filename, using / separators. The original format extension is added when omitted."},
            },
            "required": ["image_id", "path"],
            "additionalProperties": False,
        }

    async def execute(self, **kwargs: Any) -> ToolResult:
        context = current_request_context()
        if context is None or context.workspace is None:
            return ToolResult.error("Saving an image requires an active workspace")
        workspace = current_tool_workspace(context.workspace).project_path
        if workspace is None:
            return ToolResult.error("Saving an image requires an active workspace")
        try:
            relative = workspace_image_path(kwargs["path"])
            (raw, mime), _ = await self.fetch(kwargs["image_id"])
            saved = await asyncio.to_thread(save_workspace_image, workspace, relative, raw, mime, self.private_root)
            return ToolResult(json.dumps({"status": "saved", "path": saved, "mime": mime}, ensure_ascii=False))
        except FileExistsError:
            return ToolResult.error("File already exists; choose a different workspace-relative filename")
        except ValueError as exc:
            return ToolResult.error(str(exc))
        except (OSError, RuntimeError):
            return ToolResult.error("Could not save the image to the workspace")


def group_policy(
    message: InboundMessage, group_id: str, tools: ToolRegistry, reply: Reply,
    history: QQGroupHistory, recall: Recall, transcribe: Transcript, voice: Voice | None,
    *, passive: bool, get_image: ImageFetch | None = None,
    image_retention_days: int = DEFAULT_IMAGE_RETENTION_DAYS, image_private_root: Path | None = None,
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
    if get_image is not None:
        registry.register(GetImage(get_image))
        if image_private_root is not None:
            registry.register(SaveImage(get_image, image_private_root))
    for name in ("recall_message", "get_voice_transcript", "send_voice"):
        if name != "send_voice" or voice is not None:
            registry.register(NativeAction(name, send, recall, transcribe, voice))
    if passive:
        registry.register(StaySilent())
    prompt = render_template("agent/qq_official_group_policy.md") if passive else ""
    if history.aliases:
        prompt += "\nQQ short IDs m123 (message), u123 (member), and g123 (group) are stable. Use message/member IDs in the current-group QQ tools; original IDs remain valid."
    if get_image is not None:
        retention = "24 hours" if image_retention_days == 1 else f"{max(0, image_retention_days)} days"
        prompt += (
            f"\nQQ image IDs i123 identify received attachments in a read-only temporary cache. "
            f"The cache retains images for at least {retention} from receipt; active context images are protected, "
            "and explicit get_image/save_image reads extend retention to 24 hours after the last access. "
            "Use get_image to retrieve a cached image, or pass its ID in media when sending. "
            "Once evicted, the image is unavailable by ID: original QQ links expire quickly (often around one hour) and are not stored. "
            "Do not modify or delete the cache. Use save_image to explicitly copy important images into the workspace "
            "before expiry; saved workspace files are independent of the cache."
        )
    return TurnPolicy(
        registry, prompt,
        tool_only_output=passive, observe_input=observe, prepare_messages=history.prepare_messages,
    )
