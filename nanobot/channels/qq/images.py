"""Persistent QQ attachment identities, binary cache, and private source records."""
from __future__ import annotations

import base64
import re
import sqlite3
import time
import zlib
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from nanobot.config.paths import get_data_dir
from nanobot.utils.helpers import detect_image_mime

_REF = re.compile(r"qqimg:([0-9a-f]{32}):(i[1-9][0-9]{0,18})\Z")
_ALIAS = re.compile(r"i[1-9][0-9]{0,18}\Z")
_DATABASES: dict[str, Path] = {}
RESTORE_GRACE = 86400


def is_ref(value: object) -> bool:
    return isinstance(value, str) and _REF.fullmatch(value) is not None


def display_ref(value: str) -> str:
    match = _REF.fullmatch(value)
    return match[2] if match else value


class QQImages:
    def __init__(self, database: Path, app_id: str) -> None:
        self.db = database
        self.app_id = app_id
        self.namespace = database.parent.name
        _DATABASES[self.namespace] = database
        self.blobs = database.parent / "qq-image-blobs"

    def connect(self) -> sqlite3.Connection:
        if self.db.is_symlink() or self.blobs.is_symlink():
            raise RuntimeError("Invalid QQ image storage")
        conn = sqlite3.connect(self.db, timeout=5)
        conn.execute("""CREATE TABLE IF NOT EXISTS qq_images (
            ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
            app_id TEXT NOT NULL, scope TEXT NOT NULL, message_id TEXT NOT NULL,
            attachment INTEGER NOT NULL, url TEXT NOT NULL, received REAL NOT NULL,
            touched REAL NOT NULL DEFAULT 0, digest TEXT, mime TEXT,
            UNIQUE(app_id,scope,message_id,attachment)
        )""")
        conn.commit()
        return conn

    def allocate(self, scope: str, message_id: str, attachment: int, url: str, received: float) -> str:
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""INSERT OR IGNORE INTO qq_images
                (app_id,scope,message_id,attachment,url,received) VALUES(?,?,?,?,?,?)""",
                (self.app_id, scope, message_id, attachment, url, received))
            row = db.execute("""SELECT ordinal FROM qq_images WHERE app_id=? AND scope=?
                AND message_id=? AND attachment=?""", (self.app_id, scope, message_id, attachment)).fetchone()
            return f"qqimg:{self.namespace}:i{row[0]}"

    def _ordinal(self, alias: str) -> int:
        if not _ALIAS.fullmatch(alias) or int(alias[1:]) > 2**63 - 1:
            raise ValueError("Invalid QQ image ID")
        return int(alias[1:])

    def source(self, scope: str, alias: str) -> str:
        with closing(self.connect()) as db:
            row = db.execute("SELECT url FROM qq_images WHERE ordinal=? AND app_id=? AND scope=?",
                             (self._ordinal(alias), self.app_id, scope)).fetchone()
            if row is None:
                raise ValueError("Unknown image ID in this group")
            return str(row[0])

    def store(self, scope: str, alias: str, raw: bytes) -> None:
        mime = detect_image_mime(raw)
        if not mime:
            raise ValueError("Unsupported image format")
        digest = sha256(raw).hexdigest()
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM qq_images WHERE ordinal=? AND app_id=? AND scope=?",
                          (self._ordinal(alias), self.app_id, scope)).fetchone() is None:
                raise ValueError("Unknown image ID in this group")
            self.blobs.mkdir(mode=0o700, exist_ok=True)
            path = self.blobs / digest
            if not path.is_file():
                tmp = self.blobs / f".{uuid4().hex}.tmp"
                try:
                    tmp.write_bytes(raw)
                    tmp.replace(path)
                finally:
                    tmp.unlink(missing_ok=True)
            db.execute("UPDATE qq_images SET digest=?,mime=?,touched=? WHERE ordinal=?",
                       (digest, mime, time.time(), self._ordinal(alias)))

    def read(self, scope: str, alias: str) -> tuple[bytes, str] | None:
        self.source(scope, alias)
        return read_ref(f"qqimg:{self.namespace}:{alias}", touch=True)

    def collect(self, days: float, *, now: float | None = None) -> int:
        """Keep all active, checkpoint, and pending references; prune only binary data."""
        now = time.time() if now is None else now
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            candidates = db.execute("""SELECT ordinal,digest FROM qq_images
                WHERE digest IS NOT NULL AND received<? AND touched<?""",
                (now - max(0, days) * 86400, now - RESTORE_GRACE)).fetchall()
            if not candidates:
                return 0
            protected: set[str] = set()
            pattern = re.compile(r"qqimg:" + re.escape(self.namespace) + r":i[1-9][0-9]*")
            for query in (
                "SELECT m.record FROM messages m JOIN sessions s ON m.session_key=s.key WHERE m.position>=s.last_archived",
                "SELECT record FROM checkpoints", "SELECT record FROM pending_inputs",
                "SELECT metadata FROM sessions",
            ):
                for (record,) in db.execute(query):
                    text = zlib.decompress(record).decode() if isinstance(record, bytes) else str(record)
                    protected.update(pattern.findall(text))
            deleted = 0
            eligible = {ordinal for ordinal, _ in candidates
                        if f"qqimg:{self.namespace}:i{ordinal}" not in protected}
            for digest in {digest for _, digest in candidates}:
                if not re.fullmatch(r"[0-9a-f]{64}", digest):
                    continue
                references = {ordinal for (ordinal,) in db.execute(
                    "SELECT ordinal FROM qq_images WHERE digest=?", (digest,),
                )}
                # Keep every alias resolvable as long as another attachment
                # protects the shared binary. Never decrement a live reference.
                if not references <= eligible:
                    continue
                (self.blobs / digest).unlink(missing_ok=True)
                db.execute("UPDATE qq_images SET digest=NULL,mime=NULL WHERE digest=?", (digest,))
                deleted += 1
            return deleted


def read_ref(ref: str, *, touch: bool = False) -> tuple[bytes, str] | None:
    match = _REF.fullmatch(ref)
    if not match:
        return None
    db_path = _DATABASES.get(match[1], get_data_dir() / "sessions" / match[1] / "sessions.sqlite3")
    if not db_path.is_file() or db_path.is_symlink() or (db_path.parent / "qq-image-blobs").is_symlink():
        return None
    try:
        with closing(sqlite3.connect(db_path, timeout=5)) as db, db:
            if touch:
                db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT digest,mime FROM qq_images WHERE ordinal=?", (int(match[2][1:]),)).fetchone()
            if not row or not row[0] or not re.fullmatch(r"[0-9a-f]{64}", row[0]):
                return None
            raw = (db_path.parent / "qq-image-blobs" / row[0]).read_bytes()
            if sha256(raw).hexdigest() != row[0] or detect_image_mime(raw) != row[1]:
                return None
            if touch:
                db.execute("UPDATE qq_images SET touched=? WHERE ordinal=?", (time.time(), int(match[2][1:])))
            return raw, str(row[1])
    except (OSError, sqlite3.Error, OverflowError):
        return None


def data_url(ref: str) -> str | None:
    value = read_ref(ref)
    if value:
        raw, mime = value
        return f"data:{mime};base64,{base64.b64encode(raw).decode()}"
    return None
