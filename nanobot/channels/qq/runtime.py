"""QQ channel implementation using botpy SDK.

Inbound:
- Parse QQ botpy messages (C2C / Group)
- Download attachments to media dir using chunked streaming write (memory-safe)
- Publish to Nanobot bus via BaseChannel._handle_message()
- Content includes a clear, actionable "Received files:" list with local paths

Outbound:
- Send attachments (msg.media) first via QQ rich media API (base64 upload + msg_type=7)
- Then send text (plain or markdown)
- msg.media supports local paths, file:// paths, and http(s) URLs

Notes:
- Generic attachments are image vs file; group speech tools send native voice.
- Attachment structures differ across botpy versions; we try multiple field candidates.
"""

# pyright: reportConstantRedefinition=false, reportMissingTypeStubs=false, reportPrivateUsage=false

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import mimetypes
import os
import re
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, Literal, cast
from urllib.parse import unquote, urlparse
from uuid import uuid4

import aiohttp
from loguru import logger
from pydantic import Field

from nanobot.agent.tools.registry import ToolRegistry
from nanobot.agent.turn_policy import TurnPolicy
from nanobot.bus.delivery import ChannelNotReadyError
from nanobot.bus.events import InboundMessage, OutboundMessage
from nanobot.bus.outbound_events import ContextCompactionEvent
from nanobot.bus.queue import MessageBus
from nanobot.channels.base import BaseChannel
from nanobot.channels.napcat.group_agent import GroupAgentConfig, GroupMessage, GroupObserver
from nanobot.channels.qq.group import QQGroupHistory, Voice, group_policy
from nanobot.config_base import Base
from nanobot.runtime_context import (
    RUNTIME_CONTEXT_INPUT_META,
    RuntimeContextBlock,
    wrap_runtime_context_lines,
)
from nanobot.security.network import validate_url_target
from nanobot.utils.logging_bridge import redirect_lib_logging

if TYPE_CHECKING:
    from nanobot.session.manager import SessionManager

try:
    from nanobot.config.paths import get_media_dir
except Exception:  # pragma: no cover
    get_media_dir = None  # type: ignore

try:
    import botpy
    from botpy.gateway import BotWebSocket
    from botpy.http import Route

    QQ_AVAILABLE = True
except ImportError:  # pragma: no cover
    QQ_AVAILABLE = False
    botpy = None
    BotWebSocket = None
    Route = None

# QQ rich media file_type: 1=image, 2=video, 3=voice, 4=file
QQ_FILE_TYPE_IMAGE = 1
QQ_FILE_TYPE_VOICE = 3
QQ_FILE_TYPE_FILE = 4
_QQ_DIRECT_UPLOAD_BYTES = 3_750_000  # base64 fits the 5 MB request limit
_QQ_MAX_UPLOAD_BYTES = 200_000_000

_IMAGE_EXTS = {
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".bmp",
    ".webp",
    ".tif",
    ".tiff",
    ".ico",
    ".svg",
}

_SAFE_NAME_RE = re.compile(r"[^\w.\-()\[\]（）【】\u4e00-\u9fff]+", re.UNICODE)


def _sanitize_filename(name: str) -> str:
    name = (name or "").strip()
    name = Path(name).name
    name = _SAFE_NAME_RE.sub("_", name).strip("._ ")
    return name


def _is_image_name(name: str) -> bool:
    return Path(name).suffix.lower() in _IMAGE_EXTS


def _guess_send_file_type(filename: str) -> int:
    ext = Path(filename).suffix.lower()
    mime, _ = mimetypes.guess_type(filename)
    if ext in _IMAGE_EXTS or (mime and mime.startswith("image/")):
        return QQ_FILE_TYPE_IMAGE
    return QQ_FILE_TYPE_FILE


_RECONNECT_BACKOFF_START = 5
_RECONNECT_BACKOFF_MAX = 300


def _is_network_error(exc: BaseException) -> bool:
    return isinstance(
        exc,
        (aiohttp.ClientConnectorError, OSError),
    )


def _make_bot_class(channel: QQChannel) -> type[Any]:
    botpy_sdk = cast(Any, botpy)
    intents = botpy_sdk.Intents(public_messages=True, direct_message=True)

    class _Bot(botpy_sdk.Client):
        def __init__(self):
            # Disable botpy's file log — nanobot uses loguru; default "botpy.log" fails on read-only fs
            super().__init__(  # pyright: ignore[reportUnknownMemberType]
                intents=intents,
                ext_handlers=False,
            )
            self._ws_backoff: dict[int, int] = {}
            self._ws_retry_at: dict[int, float] = {}

        async def on_ready(self):
            logger.info("QQ bot ready: {}", self.robot.name)

        async def on_c2c_message_create(self, message: object) -> None:
            await channel._on_message(message, is_group=False)

        async def on_group_at_message_create(self, message: object) -> None:
            await channel._on_message(message, is_group=True)

        def parse_group_message_create(self, payload: dict[str, Any]) -> None:
            data = payload["d"]
            if not channel.group_observer.enabled(data["group_openid"]) or not data.get("id"):
                return
            mentions: list[dict[str, Any]] = data.get("mentions") or []
            if any(mention.get("is_you") for mention in mentions):
                self._connection.state.parse_group_at_message_create(payload)
                return
            self.ws_dispatch("group_message_create", data)

        async def on_group_message_create(self, data: dict[str, Any]) -> None:
            channel._observe_group(data)

        async def on_direct_message_create(self, message: object) -> None:
            await channel._on_message(message, is_group=False)

        async def bot_connect(self, session: object) -> None:
            session_id = id(session)
            retry_at = self._ws_retry_at.pop(session_id, None)
            if retry_at is not None:
                remaining = retry_at - time.monotonic()
                if remaining > 0:
                    await asyncio.sleep(remaining)

            # botpy 1.2.1 only registers the @ variant of this intent.
            self._connection.parser["group_message_create"] = self.parse_group_message_create
            websocket_class = cast(Any, BotWebSocket)
            client = websocket_class(session, self._connection)
            backoff = self._ws_backoff.get(session_id, _RECONNECT_BACKOFF_START)
            try:
                await client.ws_connect()
                self._ws_backoff.pop(session_id, None)
            except (Exception, KeyboardInterrupt, SystemExit) as e:
                if _is_network_error(e):
                    channel.logger.warning(
                        "QQ bot network error (retry in {}s): {}",
                        backoff,
                        e,
                    )
                    # Count botpy's post-connect pacing toward the retry delay.
                    self._ws_retry_at[session_id] = time.monotonic() + backoff
                    self._ws_backoff[session_id] = min(backoff * 2, _RECONNECT_BACKOFF_MAX)
                else:
                    channel.logger.exception("QQ bot WebSocket error: {}", e)

                self._connection.add(session)

    return _Bot


# QQ's C2C/group events do not carry ``message_reference``; botpy models that
# field because the object is shared with guild messages, but QQ never sends it
# here.  The quoted original arrives in ``msg_elements``, linked from
# ``message_scene.ext`` by ``ref_msg_idx``.  botpy parses neither field, and
# ``BaseMessage.__slots__`` drops the raw payload, so
# ``_install_qq_payload_capture`` keeps the payload from the constructor before
# it is discarded.  If a future botpy exposes those fields on the message
# object, ``_quoted_content_for`` prefers that copy and the hook becomes dead
# weight rather than a correctness dependency.

QQ_QUOTED_CONTEXT_MAX_CHARS = 4_000
QQ_RAW_PAYLOAD_CACHE = 200

_qq_raw_payloads: dict[str, dict[str, Any]] = {}


def _flatten_scene_ext(scene: Any) -> dict[str, str]:
    if not isinstance(scene, Mapping):
        return {}
    ext = cast("Mapping[str, Any]", scene).get("ext")
    if not isinstance(ext, list):
        return {}
    flattened: dict[str, str] = {}
    for item in cast("list[Any]", ext):
        if isinstance(item, str) and "=" in item:
            key, _, value = item.partition("=")
            flattened[key] = value
    return flattened


def _quoted_element(raw: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
    if not isinstance(raw, Mapping):
        return None
    ref_idx = _flatten_scene_ext(raw.get("message_scene")).get("ref_msg_idx")
    if not ref_idx:
        return None
    elements = raw.get("msg_elements")
    if not isinstance(elements, list):
        return None
    for element in cast("list[Any]", elements):
        if isinstance(element, Mapping):
            entry = cast("Mapping[str, Any]", element)
            if entry.get("msg_idx") == ref_idx:
                return entry
    return None


def _attachment_segments(raw: Mapping[str, Any]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    attachments = raw.get("attachments")
    if not isinstance(attachments, list):
        return result
    for attachment in cast(list[object], attachments):
        if not isinstance(attachment, Mapping):
            continue
        item = cast(Mapping[str, Any], attachment)
        url = item.get("url")
        filename = str(item.get("filename") or "")
        content_type = str(item.get("content_type") or "")
        voice = content_type == "voice" or content_type.startswith("audio/")
        if voice and isinstance(item.get("voice_wav_url"), str) and item["voice_wav_url"]:
            url = item["voice_wav_url"]
            filename = str(Path(filename or "voice").with_suffix(".wav"))
        asr = item.get("asr_refer_text")
        if (not isinstance(url, str) or not url) and not (voice and isinstance(asr, str) and asr):
            continue
        kind = "record" if voice else "image" if content_type.startswith("image/") or _is_image_name(filename) else "file"
        result.append({"type": kind, "data": {"url": url or "", "filename": filename, "content_type": content_type,
                       **({"asr_refer_text": asr[:4096]} if voice and isinstance(asr, str) else {})}})
    return result


def _group_segments(content: str, raw: Mapping[str, Any]) -> list[dict[str, Any]]:
    segments = [{"type": "text", "data": {"text": content}}] if content else []
    segments.extend(_attachment_segments(raw))
    quote = _quoted_element(raw)
    if quote is not None and (attachments := _attachment_segments(quote)):
        segments.append({"type": "text", "data": {"text": "[Quoted attachments] "}})
        segments.extend(attachments)
    return segments


def extract_quoted_content(raw: Mapping[str, Any] | None) -> str | None:
    """Return the text of the message the sender quoted, if any.

    QQ points at the quoted message from ``message_scene.ext``: ``ref_msg_idx=X``
    matches the ``msg_elements`` entry whose ``msg_idx`` is ``X``, and that
    entry's ``content`` is the original text.  Matching on the index instead of
    taking the first element keeps this correct if QQ ever sends more than one.
    """
    entry = _quoted_element(raw)
    text = entry.get("content") if entry is not None else None
    if not isinstance(text, str) or not text.strip():
        return None
    text = text.strip()
    if len(text) > QQ_QUOTED_CONTEXT_MAX_CHARS:
        text = text[:QQ_QUOTED_CONTEXT_MAX_CHARS] + "..."
    return text


def _install_qq_payload_capture() -> None:
    """Keep raw QQ payloads that botpy would otherwise discard (idempotent)."""
    if not QQ_AVAILABLE:
        return
    try:
        from botpy import message as botpy_message

        for message_cls in (botpy_message.C2CMessage, botpy_message.GroupMessage):
            original_init = cast("Callable[..., Any]", message_cls.__init__)
            if getattr(original_init, "_nanobot_qq_capture", False):
                continue

            def _capture(
                self: Any,
                api: Any,
                event_id: Any,
                data: Any,
                _original: Callable[..., Any] = original_init,
            ) -> Any:
                if isinstance(data, Mapping):
                    payload = cast("Mapping[str, Any]", data)
                    message_id = payload.get("id")
                    if isinstance(message_id, str):
                        _qq_raw_payloads[message_id] = dict(payload)
                        while len(_qq_raw_payloads) > QQ_RAW_PAYLOAD_CACHE:
                            _qq_raw_payloads.pop(next(iter(_qq_raw_payloads)))
                return _original(self, api, event_id, data)

            setattr(_capture, "_nanobot_qq_capture", True)
            setattr(message_cls, "__init__", _capture)
    except Exception:  # pragma: no cover - optional dependency shape may vary
        logger.debug("QQ quoted-message payload capture unavailable")


def _group_display_name(author: object) -> str | None:
    if not isinstance(author, Mapping):
        return None
    fields = cast("Mapping[str, object]", author)
    for field in ("member_nickname", "username"):
        value = fields.get(field)
        if isinstance(value, str):
            name = " ".join("".join(c if c.isprintable() else " " for c in value).split())
            if name:
                return name[:128]
    return None


def _group_sender_context(message_id: str, sender_id: str) -> RuntimeContextBlock:
    def encode(value: str) -> str:
        return json.dumps(value, ensure_ascii=False).replace("[", "\\u005b").replace("]", "\\u005d")

    lines = [
        f"Current QQ message_id: {encode(message_id)}",
        f"Current QQ sender member_openid: {encode(sender_id)}",
    ]
    author = _qq_raw_payloads.get(message_id, {}).get("author")
    if isinstance(author, Mapping):
        fields = cast("Mapping[str, object]", author)
        if fields.get("member_openid") == sender_id and (name := _group_display_name(fields)):
            lines.append(f"QQ sender display name (JSON string, not a verified identity): {encode(name)}")
    return RuntimeContextBlock(
        source="qq_group_sender",
        content=wrap_runtime_context_lines(lines),
    )


def _quoted_content_for(message: Any) -> str | None:
    scene = getattr(message, "message_scene", None)
    elements = getattr(message, "msg_elements", None)
    if scene is not None or elements is not None:
        return extract_quoted_content({"message_scene": scene, "msg_elements": elements})
    return extract_quoted_content(_qq_raw_payloads.get(str(getattr(message, "id", ""))))


class QQGroupAgentConfig(GroupAgentConfig):
    # Mentions use the existing direct path, not the observation batch.
    directed_batch_seconds: float = Field(default=10, gt=0, exclude=True)


class QQGroupObserver(GroupObserver):
    def enabled(self, group_id: str) -> bool:
        return bool(group_id) and self.config.enabled and (
            group_id in self.config.groups or self.config.groups == ["*"]
        )


class QQConfig(Base):
    """QQ channel configuration using botpy SDK."""

    enabled: bool = False
    app_id: str = ""
    secret: str = ""
    allow_from: list[str] = Field(default_factory=list)
    msg_format: Literal["plain", "markdown"] = "plain"
    ack_message: str = "⏳ Processing..."
    group_agent: QQGroupAgentConfig = Field(default_factory=QQGroupAgentConfig)

    # Optional: directory to save inbound attachments. If empty, use nanobot get_media_dir("qq").
    media_dir: str = ""

    download_chunk_size: int = 1024 * 256
    download_max_bytes: int = 1024 * 1024 * 200

    # QQ has no message editing, and recall has a limited window, so automatic
    # notices would land as separate permanent messages (#5784). Unset inherits
    # the global policy (off by default); explicit legacy true/false still override it.
    show_compaction_notices: bool | None = None


class QQChannel(BaseChannel):
    """QQ channel using botpy SDK with WebSocket connection."""

    name = "qq"
    display_name = "QQ"

    @classmethod
    def default_config(cls) -> dict[str, Any]:
        return QQConfig().model_dump(by_alias=True, exclude_none=True)

    def __init__(self, config: Any, bus: MessageBus, *, session_manager: SessionManager | None = None):
        if isinstance(config, dict):
            config = QQConfig.model_validate(config)
        super().__init__(config, bus)
        self.config: QQConfig = config
        # Preserve explicitly configured notices for standalone channel callers.
        # ChannelManager resolves global inheritance from the original section.
        self.show_compaction_notices = bool(config.show_compaction_notices)

        self._session_manager = session_manager
        self._client: Any | None = None
        self._http: aiohttp.ClientSession | None = None
        self._media_save_lock = asyncio.Lock()

        self._processed_ids: deque[str] = deque(maxlen=1000)
        self._msg_seq: int = 1  # used to avoid QQ API dedup
        self._chat_type_cache: dict[str, str] = {}
        self._sent_messages: dict[tuple[str, str], tuple[float, str]] = {}
        # The onboarding flow constructs a channel before a bus exists.
        self.group_observer = QQGroupObserver(
            config.group_agent, self.name, lambda batch: self.bus.publish_inbound(batch),
            self._prepare_group_message,
        )

        _install_qq_payload_capture()

        self._media_root: Path = self._init_media_root()


    def _init_media_root(self) -> Path:
        if self.config.media_dir:
            root = Path(self.config.media_dir).expanduser()
        elif get_media_dir:
            try:
                root = Path(get_media_dir("qq"))
            except Exception:
                root = Path.home() / ".nanobot" / "media" / "qq"
        else:
            root = Path.home() / ".nanobot" / "media" / "qq"

        root.mkdir(parents=True, exist_ok=True)
        self.logger.info("media directory: {}", str(root))
        return root

    async def login(self, force: bool = False) -> bool:
        """Scan a QQ Bot QR code and save the AppID/secret it returns."""
        from nanobot.channels.qq.connect import QQConnectStore

        if not force and self.config.app_id and self.config.secret:
            return True
        credentials = await QQConnectStore().login()
        if credentials is None:
            return False
        self.config.app_id, self.config.secret = credentials
        return True

    async def start(self) -> None:
        """Start the QQ bot with auto-reconnect loop."""
        redirect_lib_logging("botpy", level="WARNING")
        if not QQ_AVAILABLE:
            self.logger.error("SDK not installed. Run: nanobot plugins enable qq")
            return

        if not self.config.app_id or not self.config.secret:
            self.logger.error("app_id and secret not configured")
            return

        self._running = True
        self._http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120))

        self._client = _make_bot_class(self)()
        self.logger.info("bot started (C2C & Group supported)")
        await self._run_bot()

    async def _run_bot(self) -> None:
        backoff = 5
        max_backoff = 300
        while self._running:
            try:
                client = cast(Any, self._client)
                await client.start(appid=self.config.app_id, secret=self.config.secret)
                backoff = 5
            except Exception as e:
                if _is_network_error(e):
                    self.logger.warning(
                        "QQ bot network error (retry in {}s): {}", backoff, e
                    )
                else:
                    self.logger.warning("bot error: {}", e)
            if self._running:
                self.logger.info("Reconnecting bot in {} seconds...", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

    async def stop(self) -> None:
        """Stop bot and cleanup resources."""
        self._running = False
        if self._client:
            with suppress(Exception):
                await self._client.close()
        self._client = None
        await self.group_observer.close()

        if self._http:
            with suppress(Exception):
                await self._http.close()
        self._http = None

        self.logger.info("bot stopped")


    async def send(self, msg: OutboundMessage) -> None:
        """Send attachments first, then text."""
        # Observation sessions only deliver explicit passive replies via send_message.
        if msg.chat_id.startswith("group:"):
            return
        if (
            isinstance(msg.event, ContextCompactionEvent)
            and not (msg.event.notify or self.show_compaction_notices)
        ):
            return

        try:
            if not self._client:
                raise ChannelNotReadyError("QQ client not initialized")

            msg_id = msg.metadata.get("message_id")
            chat_type = self._chat_type_cache.get(msg.chat_id, "c2c")
            is_group = chat_type == "group"

            for media_ref in msg.media or []:
                ok = await self._send_media(
                    chat_id=msg.chat_id,
                    media_ref=media_ref,
                    msg_id=msg_id,
                    is_group=is_group,
                )
                if not ok:
                    filename = (
                        os.path.basename(urlparse(media_ref).path)
                        or os.path.basename(media_ref)
                        or "file"
                    )
                    await self._send_text_only(
                        chat_id=msg.chat_id,
                        is_group=is_group,
                        msg_id=msg_id,
                        content=f"[Attachment send failed: {filename}]",
                    )

            if msg.content and msg.content.strip():
                await self._send_text_only(
                    chat_id=msg.chat_id,
                    is_group=is_group,
                    msg_id=msg_id,
                    content=msg.content.strip(),
                )
        except (aiohttp.ClientError, OSError):
            # Network / transport errors — propagate so ChannelManager can retry
            raise
        except Exception:
            self.logger.exception("Error sending message to chat_id={}", msg.chat_id)
            raise

    async def _send_text_only(
        self,
        chat_id: str,
        is_group: bool,
        msg_id: str | None,
        content: str,
        *,
        mentions: list[str] | None = None,
        reference_id: str = "",
    ) -> str | None:
        if not self._client:
            return None

        self._msg_seq += 1
        use_markdown = bool(mentions) or self.config.msg_format == "markdown"
        if mentions:
            content = " ".join(f'<qqbot-at-user id="{member}" />' for member in mentions) + " " + content
        payload: dict[str, Any] = {
            "msg_type": 2 if use_markdown else 0,
            "msg_id": msg_id,
            "msg_seq": self._msg_seq,
        }
        if use_markdown:
            payload["markdown"] = {"content": content}
        else:
            payload["content"] = content

        if is_group:
            return await self._post_group_delivery(chat_id, payload, reference_id)
        await self._client.api.post_c2c_message(openid=chat_id, **payload)
        return None

    async def _post_group_delivery(self, group_id: str, payload: dict[str, Any], reference_id: str = "") -> str | None:
        if not self._client:
            raise ChannelNotReadyError("QQ client not initialized")
        if reference_id:
            route = cast(Any, Route)("POST", "/v2/groups/{group_openid}/messages", group_openid=group_id)
            response: object = await self._client.api._http.request(
                route, json={**payload, "message_reference": {"message_id": reference_id}},
            )
        else:
            response = await self._client.api.post_group_message(group_openid=group_id, **payload)
        if not isinstance(response, dict):
            return None
        result = cast(dict[str, Any], response)
        message_id = result.get("id")
        if not isinstance(message_id, str) or not message_id:
            return None
        ext = result.get("ext_info")
        ref = cast(dict[str, Any], ext).get("ref_idx") if isinstance(ext, dict) else None
        self._sent_messages[group_id, message_id] = (time.time(), ref if isinstance(ref, str) else "")
        while len(self._sent_messages) > 1000:
            self._sent_messages.pop(next(iter(self._sent_messages)))
        return message_id

    async def _send_media(
        self,
        chat_id: str,
        media_ref: str,
        msg_id: str | None,
        is_group: bool,
        *,
        file_type: int | None = None,
        reference_id: str = "",
        receipts: list[str] | None = None,
    ) -> bool:
        if not self._client:
            return False

        data, filename = await self._read_media_bytes(media_ref)
        if not data or not filename:
            return False

        return await self._send_media_bytes(chat_id, data, filename, msg_id, is_group,
                                            file_type or _guess_send_file_type(filename), reference_id, receipts)

    async def _send_media_bytes(
        self, chat_id: str, data: bytes, filename: str, msg_id: str | None,
        is_group: bool, file_type: int, reference_id: str = "", receipts: list[str] | None = None,
    ) -> bool:
        if not self._client:
            return False
        try:
            if not data or len(data) > _QQ_MAX_UPLOAD_BYTES:
                return False
            if len(data) > _QQ_DIRECT_UPLOAD_BYTES:
                media_obj = await self._post_multipartfile(chat_id, is_group, file_type, data, filename)
            else:
                media_obj = await self._post_base64file(
                    chat_id=chat_id,
                    is_group=is_group,
                    file_type=file_type,
                    file_data=base64.b64encode(data).decode(),
                    file_name=filename,
                )
            if not media_obj:
                self.logger.error("media upload failed: empty response")
                return False

            self._msg_seq += 1
            if is_group:
                sent_id = await self._post_group_delivery(chat_id, {
                    "msg_type": 7, "msg_id": msg_id, "msg_seq": self._msg_seq, "media": media_obj,
                }, reference_id)
                if sent_id and receipts is not None:
                    receipts.append(sent_id)
            else:
                await self._client.api.post_c2c_message(
                    openid=chat_id,
                    msg_type=7,
                    msg_id=msg_id,
                    msg_seq=self._msg_seq,
                    media=media_obj,
                )

            self.logger.info("media sent: {}", filename)
            return True
        except (aiohttp.ClientError, OSError) as e:
            # Network / transport errors — propagate for retry by caller
            self.logger.warning("send media network error filename={} err={}", filename, e)
            raise
        except Exception:
            # API-level or other non-network errors — return False so send() can fallback
            self.logger.exception("send media failed filename={}", filename)
            return False

    async def _read_media_bytes(self, media_ref: str) -> tuple[bytes | None, str | None]:
        media_ref = (media_ref or "").strip()
        if not media_ref:
            return None, None

        if not media_ref.startswith("http://") and not media_ref.startswith("https://"):
            try:
                if media_ref.startswith("file://"):
                    parsed = urlparse(media_ref)
                    # Windows: path in netloc; Unix: path in path
                    raw = parsed.path or parsed.netloc
                    local_path = Path(unquote(raw))
                else:
                    local_path = Path(os.path.expanduser(media_ref))

                if not local_path.is_file():
                    self.logger.warning("outbound media file not found: {}", str(local_path))
                    return None, None

                if local_path.stat().st_size > _QQ_MAX_UPLOAD_BYTES:
                    return None, None
                data = await asyncio.to_thread(local_path.read_bytes)
                return (data, local_path.name) if len(data) <= _QQ_MAX_UPLOAD_BYTES else (None, None)
            except Exception as e:
                self.logger.warning("outbound media read error ref={} err={}", media_ref, e)
                return None, None

        ok, err = await asyncio.to_thread(validate_url_target, media_ref)
        if not ok:
            self.logger.warning("outbound media URL validation failed url={} err={}", media_ref, err)
            return None, None

        if not self._http:
            self._http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120))
        try:
            async with self._http.get(media_ref, allow_redirects=False) as resp:
                if resp.status != 200:
                    self.logger.warning(
                        "outbound media download failed status={} url={}",
                        resp.status,
                        media_ref,
                    )
                    return None, None
                if resp.content_length and resp.content_length > _QQ_MAX_UPLOAD_BYTES:
                    return None, None
                buf = bytearray()
                async for chunk in resp.content.iter_chunked(256 * 1024):
                    buf.extend(chunk)
                    if len(buf) > _QQ_MAX_UPLOAD_BYTES:
                        return None, None
                if not buf:
                    return None, None
                data = bytes(buf)
                filename = os.path.basename(urlparse(media_ref).path) or "file.bin"
                return data, filename
        except Exception as e:
            self.logger.warning("outbound media download error url={} err={}", media_ref, e)
            return None, None

    # https://github.com/tencent-connect/botpy/issues/198
    # https://bot.q.qq.com/wiki/develop/api-v2/server-inter/message/send-receive/rich-media.html
    async def _post_base64file(
        self,
        chat_id: str,
        is_group: bool,
        file_type: int,
        file_data: str,
        file_name: str | None = None,
    ) -> dict[str, Any]:
        if not self._client:
            raise RuntimeError("QQ client not initialized")

        if is_group:
            endpoint = "/v2/groups/{group_openid}/files"
            id_key = "group_openid"
        else:
            endpoint = "/v2/users/{openid}/files"
            id_key = "openid"

        payload: dict[str, Any] = {
            id_key: chat_id,
            "file_type": file_type,
            "file_data": file_data,
            "srv_send_msg": False,
        }
        # Only pass file_name for non-image types (file_type=4).
        # Passing file_name for images causes QQ client to render them as
        # file attachments instead of inline images.
        if file_type == QQ_FILE_TYPE_FILE and file_name:
            payload["file_name"] = file_name

        route_class = cast(Any, Route)
        route = route_class("POST", endpoint, **{id_key: chat_id})
        client = self._client
        result: object = await client.api._http.request(route, json=payload)

        # Extract only the file_info field to avoid extra fields (file_uuid, ttl, etc.)
        # that may confuse QQ client when sending the media object.
        if isinstance(result, dict) and "file_info" in result:
            result_data = cast(dict[str, Any], result)
            return {"file_info": result_data["file_info"]}
        return cast(dict[str, Any], result)


    async def _post_multipartfile(
        self, chat_id: str, is_group: bool, file_type: int, data: bytes, filename: str,
    ) -> dict[str, Any]:
        """Upload a local large attachment via QQ's documented multipart API."""
        client = self._client
        if not client:
            raise ChannelNotReadyError("QQ client not initialized")
        route_class = cast(Any, Route)
        scope = "groups" if is_group else "users"
        path_id = "group_id" if is_group else "user_id"

        async def request(action: str, payload: dict[str, Any]) -> Any:
            route = route_class("POST", f"/v2/{scope}/{{{path_id}}}/{action}", **{path_id: chat_id})
            return await client.api._http.request(route, json=payload)

        upload = await request("upload_prepare", {
            "file_type": file_type, "file_size": str(len(data)), "file_name": filename,
            "md5": hashlib.md5(data).hexdigest(), "sha1": hashlib.sha1(data).hexdigest(),
            "md5_10m": hashlib.md5(data[:10_002_432]).hexdigest(),
        })
        upload_id = upload["upload_id"]
        block_size = int(upload["block_size"])
        parts = sorted(cast(list[dict[str, Any]], upload["parts"]), key=lambda part: int(part["index"]))
        if block_size <= 0 or len(parts) != (len(data) + block_size - 1) // block_size:
            raise ValueError("Invalid QQ upload part plan")
        if not self._http:
            self._http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120))
        for offset, part in enumerate(parts):
            url = str(part["presigned_url"])
            if not url.startswith("https://"):
                raise ValueError("Invalid QQ upload URL")
            ok, _ = await asyncio.to_thread(validate_url_target, url)
            if not ok:
                raise ValueError("Invalid QQ upload URL")
            block = data[offset * block_size:(offset + 1) * block_size]
            async with self._http.put(url, data=block, allow_redirects=False) as resp:
                if not 200 <= resp.status < 300:
                    raise ValueError(f"QQ upload part failed: {resp.status}")
            await request("upload_part_finish", {
                "upload_id": upload_id, "part_index": int(part["index"]),
                "block_size": str(len(block)), "md5": hashlib.md5(block).hexdigest(),
            })
        result = await request("files", {
            "file_type": file_type, "file_name": filename, "upload_id": upload_id, "srv_send_msg": False,
        })
        return {"file_info": result["file_info"]} if result.get("file_info") else {}

    def _observe_group(self, data: dict[str, Any]) -> None:
        group_id = data["group_openid"]
        author = data["author"]
        sender = author["member_openid"]
        message_id = data["id"]
        if message_id in self._processed_ids or author.get("bot") or not self.is_allowed(sender):
            return
        content = (data.get("content") or "").strip()
        if quoted := extract_quoted_content(data):
            content = f"[Reply to: {quoted}]\n{content}"
        segments = _group_segments(content, data)
        if not segments:
            return
        message = GroupMessage(
            message_id=message_id, group_id=group_id, sender_id=sender,
            timestamp=int(datetime.fromisoformat(data["timestamp"]).timestamp()),
            name=_group_display_name(author) or sender,
            segments=segments,
            reference_id=_flatten_scene_ext(data.get("message_scene")).get("msg_idx", ""),
        )
        self._processed_ids.append(message_id)
        self.group_observer.channel = self.name
        self.group_observer.observe(message, own=False)

    async def _prepare_group_message(self, message: GroupMessage) -> GroupMessage:
        segments: list[dict[str, Any]] = []
        media: list[str] = []
        for segment in message.segments:
            kind = segment["type"]
            if kind not in {"image", "file", "record"}:
                segments.append(segment)
                continue
            data = dict(segment["data"])
            url = data.pop("url", "")
            path = await self._download_to_media_dir_chunked(url, filename_hint=data.get("filename", "")) if url else None
            if path:
                data["local_path"] = path
                if kind == "image":
                    media.append(path)
            segments.append({"type": kind, "data": data})
        return replace(message, segments=segments, media=tuple(media))

    def turn_policy(self, message: InboundMessage, session_key: str, tools: ToolRegistry) -> TurnPolicy | None:
        prefix = f"{self.name}:group:"
        if not session_key.startswith(prefix):
            return None
        group_id = session_key[len(prefix):]
        if not self.group_observer.enabled(group_id):
            raise PermissionError("QQ group observation is disabled for this group")
        history = QQGroupHistory(group_id, session_key, self._session_manager)
        passive = message.chat_id.startswith("group:")
        if not passive and not self._session_manager:
            return None

        async def reply(message_id: str, content: str, media: list[str], files: list[str],
                        mentions: list[str], target: str) -> list[str]:
            if not self._client:
                raise ChannelNotReadyError("QQ client not initialized")
            reference_id = ""
            if target:
                sent = self._sent_messages.get((group_id, target))
                record = await history.find(lambda row: row.message_id == target) if not sent else None
                reference_id = sent[1] if sent else record.reference_id if record and record.targetable else ""
                if not reference_id:
                    raise ValueError("This message has no QQ reference index in this group")
            receipts: list[str] = []
            for refs, file_type in ((media, QQ_FILE_TYPE_IMAGE), (files, QQ_FILE_TYPE_FILE)):
                for ref in refs:
                    if not await self._send_media(group_id, ref, message_id, True, file_type=file_type,
                                                  reference_id=reference_id, receipts=receipts):
                        raise ValueError("QQ attachment send failed")
            if content or mentions:
                sent_id = await self._send_text_only(group_id, True, message_id, content,
                                                     mentions=mentions, reference_id=reference_id)
                if sent_id:
                    receipts.append(sent_id)
            return receipts

        async def recall(message_id: str) -> None:
            sent = self._sent_messages.get((group_id, message_id))
            if not sent or time.time() >= sent[0] + 120:
                raise ValueError("Only known messages sent by this bot in this group within two minutes can be recalled")
            if not self._client:
                raise ChannelNotReadyError("QQ client not initialized")
            route = cast(Any, Route)("DELETE", "/v2/groups/{group_openid}/messages/{message_id}",
                                     group_openid=group_id, message_id=message_id)
            await self._client.api._http.request(route)
            self._sent_messages.pop((group_id, message_id), None)

        from nanobot.audio.synthesis import synthesize_speech
        from nanobot.config.loader import load_config

        speech = load_config().speech_synthesis
        voice: Voice | None = None
        if speech.enabled:
            async def send_voice(anchor: str, text: str, instruction: str | None) -> str:
                if not text.strip():
                    raise ValueError("A voice message requires text")
                audio = await synthesize_speech(text, speech, instruction=instruction)
                receipts: list[str] = []
                if not await self._send_media_bytes(group_id, audio.audio, "voice.wav", anchor, True,
                                                    QQ_FILE_TYPE_VOICE, receipts=receipts):
                    raise ValueError("QQ voice send failed")
                if not receipts:
                    raise RuntimeError("QQ voice sent without message receipt")
                return receipts[0]
            voice = send_voice
        return group_policy(message, group_id, tools, reply, history, recall,
                            self._transcribe_group_voice, voice, passive=passive)

    async def _transcribe_group_voice(self, message: GroupMessage) -> str:
        from nanobot.audio.transcription import resolve_transcription_config, transcribe_audio_file
        from nanobot.config.loader import load_config

        config = resolve_transcription_config(load_config())
        transcripts: list[str] = []
        for segment in message.segments:
            if segment.get("type") != "record":
                continue
            info = segment["data"]
            path = Path(info["local_path"]) if info.get("local_path") else None
            if (config.enabled and config.configured and path and path.is_file()
                    and path.resolve().is_relative_to(self._media_root.resolve())
                    and path.stat().st_size <= config.max_upload_mb * 1024 * 1024):
                text = (await transcribe_audio_file(path, config)).strip()
                if text:
                    transcripts.append(text)
                    continue
            if info.get("asr_refer_text"):
                transcripts.append(f"[QQ ASR] {info['asr_refer_text']}")
            else:
                raise ValueError("Voice audio or configured transcription is unavailable")
        if not transcripts:
            raise ValueError("This message contains no voice attachments")
        return "\n".join(transcripts)

    async def _on_message(self, data: object, is_group: bool = False) -> None:
        try:
            message = cast(Any, data)
            if is_group:
                chat_id = cast(str, message.group_openid)
                user_id = cast(str, message.author.member_openid)
                chat_type = "group"
            else:
                chat_id = str(
                    getattr(message.author, "id", None)
                    or getattr(message.author, "user_openid", "unknown")
                )
                user_id = chat_id
                chat_type = "c2c"

            content = str(message.content or "").strip()

            message_id = cast(str, message.id)
            if message_id in self._processed_ids:
                return
            self._processed_ids.append(message_id)
            self._chat_type_cache[chat_id] = chat_type

            # Early permission check — avoid attachment downloads and ack side effects
            # for unauthorized users. C2C messages can receive pairing codes;
            # group messages remain silently ignored.
            if not self.is_allowed(user_id):
                if not is_group:
                    await self._handle_message(
                        sender_id=user_id,
                        chat_id=chat_id,
                        content="",
                        is_dm=True,
                    )
                return

            # Resolve the quote before attachment downloads let newer messages
            # evict this message's captured payload.
            raw = _qq_raw_payloads.get(message_id, {})
            quoted = _quoted_content_for(message)
            quote = _quoted_element(raw)
            sender_context = _group_sender_context(message_id, user_id) if is_group else None
            if quoted:
                quote_tag = f"[Reply to: {quoted}]"
                content = f"{quote_tag}\n{content}" if content else quote_tag

            attachments = cast(
                list[object],
                getattr(message, "attachments", None) or [],
            )
            # Both group entry points reach this handler only for a bot mention.
            # QQ can leave the mention markup in the text. Normalize only the
            # read-only status query; never turn a mention into a model switch.
            if (
                is_group and not quoted and not attachments
                and re.fullmatch(r"<@[A-Za-z0-9_-]+>[ \t]*/model", content, re.IGNORECASE)
            ):
                content = "/model"
            if raw.get("attachments"):
                from types import SimpleNamespace
                attachments = [SimpleNamespace(**segment["data"]) for segment in _attachment_segments(raw)]
            media_paths, recv_lines, att_meta = await self._handle_attachments(attachments)
            if quote is not None:
                quoted_attachments = _attachment_segments(quote)
                for segment in quoted_attachments:
                    info = segment["data"]
                    path = await self._download_to_media_dir_chunked(info["url"], filename_hint=info["filename"]) if info["url"] else None
                    if path:
                        media_paths.append(path)
                    att_meta.append({**info, "saved_path": path})
                    recv_lines.append(f"- Quoted attachment {info['filename']}\n  saved: {path or '[download failed]'}")

            if recv_lines:
                tag = (
                    "[Image]"
                    if any(_is_image_name(Path(p).name) for p in media_paths)
                    else "[File]"
                )
                file_block = "Received files:\n" + "\n".join(recv_lines)
                content = (
                    f"{content}\n\n{file_block}".strip() if content else f"{tag}\n{file_block}"
                )

            if not content and not media_paths:
                return

            if self.config.ack_message:
                try:
                    await self._send_text_only(
                        chat_id=chat_id,
                        is_group=is_group,
                        msg_id=message_id,
                        content=self.config.ack_message,
                    )
                except Exception:
                    self.logger.debug("ack message failed for chat_id={}", chat_id)

            group_metadata: dict[str, Any] = {}
            if is_group:
                timestamp = raw.get("timestamp")
                observed_at = int(datetime.fromisoformat(timestamp).timestamp()) if isinstance(timestamp, str) else int(time.time())
                segments: list[dict[str, Any]] = [{"type": "text", "data": {"text": content}}]
                for info in att_meta:
                    path = info.get("saved_path")
                    filename = str(info.get("filename") or "")
                    ctype = str(info.get("content_type", ""))
                    kind = "record" if ctype == "voice" or ctype.startswith("audio/") else "image" if ctype.startswith("image/") or _is_image_name(filename) else "file"
                    segments.append({"type": kind, "data": {"filename": filename, "local_path": path,
                                     **({"asr_refer_text": info["asr_refer_text"]} if info.get("asr_refer_text") else {})}})
                record = GroupMessage(
                    message_id, chat_id, user_id, observed_at,
                    _group_display_name(raw.get("author")) or user_id, segments,
                    reference_id=_flatten_scene_ext(raw.get("message_scene")).get("msg_idx", ""),
                )
                group_metadata = {"context_metadata": {"qq_message": [record.wire()]}}
            await self._handle_message(
                sender_id=user_id,
                chat_id=chat_id,
                content=content,
                media=media_paths if media_paths else None,
                metadata={
                    "message_id": message_id,
                    "attachments": att_meta,
                    **group_metadata,
                    **({RUNTIME_CONTEXT_INPUT_META: [sender_context]} if sender_context else {}),
                },
                # Share the receive-all session while keeping the actual QQ reply address.
                session_key=f"{self.name}:group:{chat_id}" if is_group and self.group_observer.enabled(chat_id) else None,
                is_dm=not is_group,
            )
        except Exception:
            self.logger.exception(
                "Error handling inbound message id={}",
                getattr(data, "id", "?"),
            )

    async def _handle_attachments(
        self,
        attachments: Sequence[object],
    ) -> tuple[list[str], list[str], list[dict[str, Any]]]:
        media_paths: list[str] = []
        recv_lines: list[str] = []
        att_meta: list[dict[str, Any]] = []

        if not attachments:
            return media_paths, recv_lines, att_meta

        for att in attachments:
            url = getattr(att, "url", None) or ""
            filename = getattr(att, "filename", None) or ""
            ctype = getattr(att, "content_type", None) or ""

            self.logger.info("Downloading file: {}", filename or url)
            local_path = await self._download_to_media_dir_chunked(url, filename_hint=filename) if url or ctype != "voice" else None

            att_meta.append(
                {
                    "url": url,
                    "filename": filename,
                    "content_type": ctype,
                    "saved_path": local_path,
                    **({"asr_refer_text": getattr(att, "asr_refer_text")} if getattr(att, "asr_refer_text", None) else {}),
                }
            )

            if local_path:
                media_paths.append(local_path)
                shown_name = filename or os.path.basename(local_path)
                recv_lines.append(f"- {shown_name}\n  saved: {local_path}")
            else:
                shown_name = filename or url
                recv_lines.append(f"- {shown_name}\n  saved: [download failed]")

        return media_paths, recv_lines, att_meta

    async def _download_to_media_dir_chunked(
        self,
        url: str,
        filename_hint: str = "",
    ) -> str | None:
        if url.startswith("//"):
            url = f"https:{url}"

        # Inbound attachment URLs are attacker-influenceable (a compromised or
        # redirecting CDN can point at an internal address), so validate them
        # like outbound media and refuse redirects — matching napcat/dingtalk.
        # The guard resolves DNS synchronously; do not block the gateway loop.
        ok, err = await asyncio.to_thread(validate_url_target, url)
        if not ok:
            self.logger.warning("inbound media URL blocked url={} err={}", url, err)
            return None

        if not self._http:
            self._http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120))

        safe = _sanitize_filename(filename_hint)
        ts = int(time.time() * 1000)
        tmp_path: Path | None = None

        try:
            async with self._http.get(
                url,
                timeout=aiohttp.ClientTimeout(total=120),
                allow_redirects=False,
            ) as resp:
                if resp.status != 200:
                    self.logger.warning("download failed: status={} url={}", resp.status, url)
                    return None

                ctype = (resp.headers.get("Content-Type") or "").lower()

                ext = Path(urlparse(url).path).suffix
                if not ext:
                    ext = Path(filename_hint).suffix
                if not ext:
                    if "png" in ctype:
                        ext = ".png"
                    elif "jpeg" in ctype or "jpg" in ctype:
                        ext = ".jpg"
                    elif "gif" in ctype:
                        ext = ".gif"
                    elif "webp" in ctype:
                        ext = ".webp"
                    elif "pdf" in ctype:
                        ext = ".pdf"
                    else:
                        ext = ".bin"

                if safe:
                    if not Path(safe).suffix:
                        safe = safe + ext
                    filename = safe
                else:
                    filename = f"qq_file_{ts}{ext}"

                target = self._media_root / filename
                tmp_path = target.with_name(f".{target.name}.{uuid4().hex}.part")

                downloaded = 0
                chunk_size = max(1024, int(self.config.download_chunk_size or 262144))
                max_bytes = max(
                    1024 * 1024, int(self.config.download_max_bytes or (200 * 1024 * 1024))
                )

                active_tmp_path = tmp_path

                def _open_tmp() -> BinaryIO:
                    active_tmp_path.parent.mkdir(parents=True, exist_ok=True)
                    return active_tmp_path.open("wb")

                f = await asyncio.to_thread(_open_tmp)
                try:
                    async for chunk in resp.content.iter_chunked(chunk_size):
                        if not chunk:
                            continue
                        downloaded += len(chunk)
                        if downloaded > max_bytes:
                            self.logger.warning(
                                "download exceeded max_bytes={} url={} -> abort",
                                max_bytes,
                                url,
                            )
                            return None
                        await asyncio.to_thread(f.write, chunk)
                finally:
                    await asyncio.to_thread(f.close)

                async with self._media_save_lock:
                    if target.exists():
                        target = target.with_name(f"{target.stem}_{uuid4().hex[:12]}{target.suffix}")
                    await asyncio.to_thread(os.replace, active_tmp_path, target)
                    tmp_path = None
                self.logger.info("file saved: {}", str(target))
                return str(target)

        except Exception:
            self.logger.exception("download error")
            return None
        finally:
            if tmp_path is not None:
                with suppress(Exception):
                    tmp_path.unlink(missing_ok=True)
