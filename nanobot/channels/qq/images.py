"""Persistent QQ attachment identities and temporary binary cache."""
from __future__ import annotations

import base64
import os
import re
import sqlite3
import time
from contextlib import closing
from hashlib import file_digest, sha256
from pathlib import Path
from uuid import uuid4

from nanobot.config.paths import get_data_dir
from nanobot.utils.helpers import detect_image_mime
from nanobot.utils.image_refs import QQ_IMAGE_REF

_ALIAS = re.compile(r"i[1-9][0-9]{0,18}\Z")
_DATABASES: dict[str, Path] = {}
DEFAULT_IMAGE_RETENTION_DAYS = 1
RESTORE_GRACE = 86400
_GC_BATCH = 128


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
            attachment INTEGER NOT NULL, received REAL NOT NULL,
            touched REAL NOT NULL DEFAULT 0, digest TEXT, mime TEXT, cached INTEGER NOT NULL DEFAULT 0,
            UNIQUE(app_id,scope,message_id,attachment)
        )""")
        conn.commit()
        try:
            self._remove_legacy_source_urls(conn)
            self._ensure_index(conn)
            return conn
        except BaseException:
            conn.close()
            raise

    @staticmethod
    def _remove_legacy_source_urls(db: sqlite3.Connection) -> None:
        """One-way migration of the small attachment mapping, not message history."""
        if "url" not in {row[1] for row in db.execute("PRAGMA table_info(qq_images)")}:
            return
        with db:
            db.execute("BEGIN IMMEDIATE")
            if "url" not in {row[1] for row in db.execute("PRAGMA table_info(qq_images)")}:
                return
            # Keep ordinals, binary hashes, timestamps, indexes and references;
            # remove only the obsolete, short-lived CDN URLs. Secure deletion
            # prevents old values lingering in the rewritten table's free cells.
            db.execute("PRAGMA secure_delete=ON")
            db.execute("ALTER TABLE qq_images DROP COLUMN url")

    def _ensure_index(self, db: sqlite3.Connection) -> None:
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='qq_image_refs'").fetchone():
            return
        # First deployment has no QQ image references in old records; install
        # triggers before allocating the first ID. Never scan old transcripts.
        # If upgrading an already populated experimental database, fail closed.
        with db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='qq_image_refs'").fetchone():
                return
            columns = {row[1] for row in db.execute("PRAGMA table_info(qq_images)")}
            if "cached" not in columns:
                db.execute("ALTER TABLE qq_images ADD COLUMN cached INTEGER NOT NULL DEFAULT 0")
                db.execute("UPDATE qq_images SET cached=1 WHERE digest IS NOT NULL")
            ready = not db.execute("SELECT 1 FROM qq_images LIMIT 1").fetchone()
            db.execute("CREATE TABLE qq_image_index_state (ready INTEGER NOT NULL)")
            db.execute("INSERT INTO qq_image_index_state VALUES(?)", (int(ready),))
            db.execute("""CREATE TABLE qq_image_refs (
                ref TEXT NOT NULL, source TEXT NOT NULL, session_key TEXT NOT NULL,
                position INTEGER NOT NULL, kind TEXT NOT NULL,
                PRIMARY KEY(ref,source,session_key,position,kind)
            )""")
            db.execute("CREATE INDEX qq_image_refs_source ON qq_image_refs(source,session_key,position,kind)")
            db.execute("CREATE INDEX qq_images_digest ON qq_images(digest)")
            db.execute("CREATE INDEX qq_images_retention ON qq_images(received,touched) WHERE cached=1")
            prefix = "qqimg:" + self.namespace + ":"
            if not re.fullmatch(r"[0-9a-f]{32}", self.namespace):
                raise ValueError("Invalid QQ image namespace")
            for table, column, key, pos, kind in (
                ("messages", "record", "session_key", "position", "''"),
                ("pending_inputs", "record", "session_key", "position", "kind"),
                ("checkpoints", "record", "session_key", "-1", "''"),
                ("sessions", "metadata", "key", "-1", "''"),
            ):
                old_pos = f"OLD.{pos}" if pos == "position" else pos
                new_pos = f"NEW.{pos}" if pos == "position" else pos
                old_kind = f"OLD.{kind}" if kind == "kind" else kind
                new_kind = f"NEW.{kind}" if kind == "kind" else kind
                delete = f"""DELETE FROM qq_image_refs WHERE source='{table}'
                    AND session_key=OLD.{key} AND position={old_pos} AND kind={old_kind};"""
                # Index only the new or changed row. JSON atom matching handles
                # nested private records; embedded references pin conservatively.
                index = f"""INSERT OR IGNORE INTO qq_image_refs
                    SELECT CASE WHEN atom GLOB '{prefix}i[1-9]*' AND
                        substr(atom,{len(prefix) + 2}) NOT GLOB '*[^0-9]*'
                        THEN atom ELSE '*' END,
                        '{table}',NEW.{key},{new_pos},{new_kind}
                    FROM json_tree(CASE WHEN typeof(NEW.{column})='text' AND instr(NEW.{column},'{prefix}')>0
                        AND json_valid(NEW.{column}) THEN NEW.{column} ELSE 'null' END)
                    WHERE type='text' AND instr(atom,'{prefix}')>0
                      AND typeof(NEW.{column})='text';
                    INSERT OR IGNORE INTO qq_image_refs
                    SELECT '*','{table}',NEW.{key},{new_pos},{new_kind}
                    WHERE typeof(NEW.{column})='text' AND instr(NEW.{column},'{prefix}')>0
                      AND NOT json_valid(NEW.{column});"""
                # Compression updates records in place. Preserve their existing
                # references. An unindexed inserted BLOB cannot be inspected
                # here, so disable collection rather than risk a false deletion.
                db.execute(f"""CREATE TRIGGER qq_ref_{table}_insert
                    AFTER INSERT ON {table} BEGIN
                    UPDATE qq_image_index_state SET ready=0 WHERE typeof(NEW.{column})='blob';
                    {index}
                    END""")
                db.execute(f"""CREATE TRIGGER qq_ref_{table}_update
                    AFTER UPDATE OF {column} ON {table}
                    WHEN typeof(NEW.{column})='text' BEGIN {delete} {index} END""")
                db.execute(f"""CREATE TRIGGER qq_ref_{table}_delete
                    AFTER DELETE ON {table} BEGIN {delete} END""")

    def allocate(self, scope: str, message_id: str, attachment: int, received: float) -> str:
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""INSERT OR IGNORE INTO qq_images
                (app_id,scope,message_id,attachment,received) VALUES(?,?,?,?,?)""",
                (self.app_id, scope, message_id, attachment, received))
            row = db.execute("""SELECT ordinal FROM qq_images WHERE app_id=? AND scope=?
                AND message_id=? AND attachment=?""", (self.app_id, scope, message_id, attachment)).fetchone()
            return f"qqimg:{self.namespace}:i{row[0]}"

    def _ordinal(self, alias: str) -> int:
        if not _ALIAS.fullmatch(alias) or int(alias[1:]) > 2**63 - 1:
            raise ValueError("Invalid QQ image ID")
        return int(alias[1:])

    def validate_scope(self, scope: str, alias: str) -> None:
        with closing(self.connect()) as db:
            row = db.execute("SELECT 1 FROM qq_images WHERE ordinal=? AND app_id=? AND scope=?",
                             (self._ordinal(alias), self.app_id, scope)).fetchone()
            if row is None:
                raise ValueError("Unknown image ID in this group")

    def store(self, scope: str, alias: str, raw: bytes) -> None:
        mime = detect_image_mime(raw)
        if not mime:
            raise ValueError("Unsupported image format")
        digest = sha256(raw).hexdigest()
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT digest FROM qq_images WHERE ordinal=? AND app_id=? AND scope=?",
                             (self._ordinal(alias), self.app_id, scope)).fetchone()
            if row is None:
                raise ValueError("Unknown image ID in this group")
            if row[0] is not None and row[0] != digest:
                raise ValueError("Image content no longer matches the original attachment")
            self.blobs.mkdir(mode=0o700, exist_ok=True)
            path = self.blobs / digest
            valid_blob = False
            if path.is_file():
                with path.open("rb") as existing:
                    valid_blob = file_digest(existing, "sha256").hexdigest() == digest
            if not valid_blob:
                tmp = self.blobs / f".{uuid4().hex}.tmp"
                try:
                    tmp.write_bytes(raw)
                    tmp.replace(path)
                finally:
                    tmp.unlink(missing_ok=True)
            db.execute("UPDATE qq_images SET digest=?,mime=?,touched=?,cached=1 WHERE ordinal=?",
                       (digest, mime, time.time(), self._ordinal(alias)))

    def read(self, scope: str, alias: str) -> tuple[bytes, str] | None:
        self.validate_scope(scope, alias)
        return read_ref(f"qqimg:{self.namespace}:{alias}", touch=True)

    def collect(self, days: float, *, now: float | None = None) -> int:
        """Keep all active, checkpoint, and pending references; prune only binary data."""
        now = time.time() if now is None else now
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            ready = db.execute("SELECT ready FROM qq_image_index_state").fetchone()
            if not ready or not ready[0] or db.execute(
                "SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name GLOB 'qq_ref_*'",
            ).fetchone()[0] != 12:
                return 0
            active = "(r.source!='messages' OR s.key IS NULL OR r.position>=s.last_archived)"
            if db.execute(f"""SELECT 1 FROM qq_image_refs r LEFT JOIN sessions s ON s.key=r.session_key
                WHERE r.ref='*' AND {active} LIMIT 1""").fetchone():
                return 0
            # Only bounded candidate digests and index lookups while holding
            # the writer lock. Insert/update triggers protect pending and live
            # canonical refs atomically with their own SQLite transactions.
            cutoff = now - max(0, days) * 86400
            touched = now - RESTORE_GRACE
            prefix = f"qqimg:{self.namespace}:i"
            candidates = db.execute(f"""SELECT DISTINCT q.digest FROM qq_images q
                WHERE q.cached=1 AND q.received<? AND q.touched<? AND q.digest IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM qq_images peer WHERE peer.digest=q.digest
                    AND (peer.received>=? OR peer.touched>=?))
                AND NOT EXISTS (
                    SELECT 1 FROM qq_images peer
                    JOIN qq_image_refs r ON r.ref=? || peer.ordinal
                    LEFT JOIN sessions s ON s.key=r.session_key
                    WHERE peer.digest=q.digest AND {active}
                ) LIMIT ?""", (cutoff, touched, cutoff, touched, prefix, _GC_BATCH)).fetchall()
            deleted = 0
            for (digest,) in candidates:
                if not re.fullmatch(r"[0-9a-f]{64}", digest):
                    continue
                (self.blobs / digest).unlink(missing_ok=True)
                # Retain known content identity forever; a restored source
                # must have the original hash, not merely a valid MIME type.
                db.execute("UPDATE qq_images SET cached=0 WHERE digest=?", (digest,))
                deleted += 1
            return deleted


def read_ref(ref: str, *, touch: bool = False) -> tuple[bytes, str] | None:
    match = QQ_IMAGE_REF.fullmatch(ref)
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
            path = db_path.parent / "qq-image-blobs" / row[0]
            if not path.is_file():
                return None
            if touch:
                db.execute("UPDATE qq_images SET touched=?,cached=1 WHERE ordinal=?", (time.time(), int(match[2][1:])))
        # Commit the restoration grace before disk I/O, so reading a large
        # attachment does not hold the SQLite write lock.
        raw = path.read_bytes()
        if sha256(raw).hexdigest() != row[0] or detect_image_mime(raw) != row[1]:
            return None
        return raw, str(row[1])
    except (OSError, sqlite3.Error, OverflowError):
        return None


def data_url(ref: str) -> str | None:
    value = read_ref(ref)
    if value:
        raw, mime = value
        return f"data:{mime};base64,{base64.b64encode(raw).decode()}"
    return None


_IMAGE_EXTENSIONS = {
    "image/png": (".png",),
    "image/jpeg": (".jpg", ".jpeg"),
    "image/gif": (".gif",),
    "image/webp": (".webp",),
}


def workspace_image_path(relative: str) -> Path:
    """Accept only portable relative workspace paths, not cache or OS paths."""
    if not relative or relative.startswith(("/", "~")) or "\\" in relative or ":" in relative:
        raise ValueError("Use a workspace-relative image path with / separators")
    parts = relative.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError("Use a workspace-relative image path without traversal")
    if any(part.lower() == "qq-image-blobs" for part in parts):
        raise ValueError("The temporary image cache is read-only")
    return Path(*parts)


def save_workspace_image(
    workspace: Path, relative: Path, raw: bytes, mime: str, private_root: Path,
) -> str:
    """Create an independent original copy; never modify or overwrite the cache."""
    extensions = _IMAGE_EXTENSIONS.get(mime)
    if not extensions or detect_image_mime(raw) != mime:
        raise ValueError("Unsupported image format")
    if not relative.suffix:
        relative = relative.with_suffix(extensions[0])
    elif relative.suffix.lower() not in extensions:
        raise ValueError(f"Image format requires extension {extensions[0]}")
    root = workspace.resolve(strict=True)
    destination = root / relative
    resolved = destination.resolve()
    if resolved != destination or not resolved.is_relative_to(root):
        raise ValueError("Image destination must not use symlinks or leave the workspace")
    if resolved.is_relative_to(private_root.resolve()):
        raise ValueError("The temporary image cache is read-only")
    # The exclusive create prevents accidental overwrite, including a symlink
    # at the destination. On POSIX anchor each parent to a directory descriptor
    # so a concurrent symlink replacement cannot redirect the write.
    if os.name == "posix":
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        fd = os.open(root, flags)
        try:
            for part in relative.parts[:-1]:
                try:
                    os.mkdir(part, dir_fd=fd)
                except FileExistsError:
                    pass
                next_fd = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = next_fd
            handle = os.open(relative.name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
            try:
                with os.fdopen(handle, "wb") as stream:
                    stream.write(raw)
            except BaseException:
                os.unlink(relative.name, dir_fd=fd)
                raise
        finally:
            os.close(fd)
    else:
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.resolve() != destination:
            raise ValueError("Image destination must not use symlinks or leave the workspace")
        with destination.open("xb") as stream:
            stream.write(raw)
    return relative.as_posix()
