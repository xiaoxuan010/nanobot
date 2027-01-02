"""Durable QQ model-facing aliases; never use an alias as a platform identity."""
from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Iterable, Sequence
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from typing import Any, Literal, cast

from nanobot.channels.napcat.group_agent import GroupMessage
from nanobot.runtime_context import (
    RUNTIME_CONTEXT_HISTORY_META,
    RUNTIME_CONTEXT_MESSAGE_META,
    detach_runtime_context,
    reattach_runtime_context,
)

Kind = Literal["m", "u", "g"]
Key = tuple[Kind, str, str]
_ALIAS = re.compile(r"([mug])([1-9][0-9]*)\Z")


class QQAliases:
    """Keep aliases in the session database so backups preserve their identity.

    The number is unique per kind across this database. Message lookups are
    additionally scoped to their QQ group; member and group OpenIDs are scoped to AppID.
    """

    def __init__(self, database: Path, app_id: str) -> None:
        self.database = database
        self.app_id = app_id

    def _connect(self) -> sqlite3.Connection:
        if self.database.is_symlink():
            raise RuntimeError("session database must not be a symlink")
        return sqlite3.connect(self.database, timeout=5)

    def allocate(self, keys: Iterable[Key]) -> dict[Key, str]:
        keys = list(dict.fromkeys(key for key in keys if key[2]))
        if not keys:
            return {}
        aliases: dict[Key, str] = {}
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""
                CREATE TABLE IF NOT EXISTS qq_id_aliases (
                    kind TEXT NOT NULL CHECK (kind IN ('m', 'u', 'g')),
                    ordinal INTEGER NOT NULL CHECK (ordinal > 0),
                    app_id TEXT NOT NULL,
                    scope TEXT NOT NULL,
                    raw_id TEXT NOT NULL,
                    PRIMARY KEY (kind, ordinal),
                    UNIQUE (kind, app_id, scope, raw_id)
                )
            """)
            for kind, scope, raw in keys:
                row = db.execute(
                    "SELECT ordinal FROM qq_id_aliases WHERE kind=? AND app_id=? AND scope=? AND raw_id=?",
                    (kind, self.app_id, scope, raw),
                ).fetchone()
                if row is None:
                    ordinal = db.execute(
                        "SELECT COALESCE(MAX(ordinal),0)+1 FROM qq_id_aliases WHERE kind=?", (kind,),
                    ).fetchone()[0]
                    db.execute("INSERT INTO qq_id_aliases VALUES(?,?,?,?,?)",
                               (kind, ordinal, self.app_id, scope, raw))
                else:
                    ordinal = row[0]
                aliases[kind, scope, raw] = f"{kind}{ordinal}"
        return aliases

    def encode(self, kind: Kind, group_id: str, raw: str) -> str:
        if not raw:
            return raw
        key: Key = (kind, group_id if kind == "m" else "", raw)
        return self.allocate([key])[key]

    def decode(self, kind: Kind, group_id: str, value: str) -> str:
        value = value.removeprefix("#")
        match = _ALIAS.fullmatch(value)
        if not match:
            return value  # Older persisted tool arguments and raw QQ IDs.
        if match[1] != kind:
            raise ValueError("Wrong type of QQ short ID")
        # SQLite INTEGER is signed 64-bit; reject out-of-range model output.
        if len(match[2]) > 19 or int(match[2]) > 2**63 - 1:
            raise ValueError("Unknown QQ short ID")
        scope = group_id if kind == "m" else ""
        with closing(self._connect()) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='qq_id_aliases'").fetchone():
                row = db.execute(
                    "SELECT raw_id FROM qq_id_aliases WHERE kind=? AND ordinal=? AND app_id=? AND scope=?",
                    (kind, int(match[2]), self.app_id, scope),
                ).fetchone()
                if row is not None:
                    return str(row[0])
        raise ValueError("Unknown QQ short ID in this context")

    @staticmethod
    def record_keys(messages: Iterable[GroupMessage]) -> list[Key]:
        keys: list[Key] = []
        for message in messages:
            keys.append(("g", "", message.group_id))
            if message.targetable:
                keys.append(("m", message.group_id, message.message_id))
            keys.append(("u", "", message.sender_id))
            for segment in message.segments:
                data_value = segment.get("data")
                if not isinstance(data_value, dict):
                    continue
                data = cast(dict[str, Any], data_value)
                if segment.get("type") == "reply":
                    if isinstance(data.get("id"), str) and data["id"]:
                        keys.append(("m", message.group_id, data["id"]))
                    if isinstance(data.get("sender_id"), str) and data["sender_id"]:
                        keys.append(("u", "", data["sender_id"]))
                elif segment.get("type") in {"at", "poke"} and isinstance(data.get("qq"), str) and data["qq"]:
                    keys.append(("u", "", data["qq"]))
        return keys

    def project(
        self, messages: Sequence[GroupMessage], aliases: dict[Key, str] | None = None,
    ) -> list[GroupMessage]:
        if aliases is None:
            aliases = self.allocate(self.record_keys(messages))
        projected: list[GroupMessage] = []
        for message in messages:
            sender = aliases.get(("u", "", message.sender_id), message.sender_id)
            segments: list[dict[str, Any]] = []
            for segment in message.segments:
                data_value = segment.get("data")
                if not isinstance(data_value, dict):
                    segments.append(segment)
                    continue
                data = cast(dict[str, Any], data_value)
                mapped = dict(data)
                if segment.get("type") == "reply":
                    if isinstance(data.get("id"), str):
                        mapped["id"] = aliases.get(("m", message.group_id, data["id"]), data["id"])
                    if isinstance(data.get("sender_id"), str):
                        mapped["sender_id"] = aliases.get(("u", "", data["sender_id"]), data["sender_id"])
                elif segment.get("type") in {"at", "poke"} and isinstance(data.get("qq"), str):
                    mapped["qq"] = aliases.get(("u", "", data["qq"]), data["qq"])
                segments.append({**segment, "data": mapped})
            projected.append(replace(
                message, message_id=aliases.get(("m", message.group_id, message.message_id), message.message_id),
                sender_id=sender, name=sender if message.name == message.sender_id else message.name,
                group_id=aliases.get(("g", "", message.group_id), message.group_id),
                segments=segments,
            ))
        return projected

    def project_runtime_context(
        self, messages: list[dict[str, Any]], group_id: str,
    ) -> list[dict[str, Any]]:
        """Shorten generated sender metadata, not user-provided message text."""
        result: list[dict[str, Any]] = []
        prefixes: tuple[tuple[str, Kind], ...] = (
            ("Current QQ message_id: ", "m"),
            ("Current QQ sender member_openid: ", "u"),
        )

        def project_text(text: str) -> str:
            lines = text.split("\n")
            for index, line in enumerate(lines):
                for prefix, kind in prefixes:
                    if line.startswith(prefix):
                        try:
                            raw = json.loads(line[len(prefix):])
                        except json.JSONDecodeError:
                            continue
                        if isinstance(raw, str):
                            # A previously projected block may be replayed; do
                            # not assign a new alias to an existing alias.
                            if _ALIAS.fullmatch(raw):
                                continue
                            lines[index] = prefix + json.dumps(self.encode(kind, group_id, raw))
            return "\n".join(lines)

        for entry in messages:
            meta = cast(dict[str, Any], entry.get("_meta") or {})
            marker_value = meta.get(RUNTIME_CONTEXT_MESSAGE_META) or entry.get(RUNTIME_CONTEXT_HISTORY_META)
            if entry.get("role") != "user" or not isinstance(marker_value, dict):
                result.append(entry)
                continue
            marker = cast(dict[str, Any], marker_value)
            if "qq_group_sender" not in marker.get("sources", []):
                result.append(entry)
                continue
            detached = detach_runtime_context(entry.get("content"), marker)
            if detached is None:
                result.append(entry)
                continue
            content, sources, blocks = detached
            combined = len(blocks) != len(sources)
            updated = [
                {**block, "text": project_text(block["text"])}
                if block.get("type") == "text" and (combined or sources[index] == "qq_group_sender")
                else block for index, block in enumerate(blocks)
            ]
            content, new_marker = reattach_runtime_context(content, sources, updated)
            row = {**entry, "content": content}
            if RUNTIME_CONTEXT_MESSAGE_META in meta:
                row["_meta"] = {**meta, RUNTIME_CONTEXT_MESSAGE_META: new_marker}
            if RUNTIME_CONTEXT_HISTORY_META in entry:
                row[RUNTIME_CONTEXT_HISTORY_META] = new_marker
            result.append(row)
        return result
