"""QQ images retain private provenance and a single binary cache across replay."""
import base64
import json
import time
from unittest.mock import AsyncMock

import pytest

from nanobot.agent.context import ContextBuilder
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.channels.qq.images import QQImages, read_ref
from nanobot.channels.qq.tests.test_group_agent import gateway  # noqa: F401, F811
from nanobot.session.image_attachments import persist_user_image_blocks, replay_user_image_blocks
from nanobot.session.manager import SessionManager
from nanobot.utils.image_refs import display_ref

PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aE8sAAAAASUVORK5CYII=")


@pytest.mark.asyncio
async def test_receive_all_image_lifecycle(gateway, tmp_path, monkeypatch):  # noqa: F811
    from nanobot.channels.qq.tests.test_group_agent import batch

    channel, emit, _ = gateway
    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    channel._session_manager = manager
    channel.config.app_id = "app"
    fetch = AsyncMock(return_value=PNG)
    monkeypatch.setattr(channel, "_fetch_image", fetch)
    await emit("image-message", attachments=[
        {"url": "https://cdn.example/one", "filename": "a.png", "content_type": "image/png"},
        {"url": "https://cdn.example/two", "filename": "b.png", "content_type": "image/png"},
    ])
    inbound = await batch(channel)
    assert len(inbound.media) == 2
    ids = [display_ref(ref) for ref in inbound.media]
    assert ids[0] != ids[1] and all(i in inbound.content for i in ids)
    assert "https://" not in inbound.content and "qqimg:" not in inbound.content
    store = channel._image_store()
    assert len(list(store.blobs.iterdir())) == 1
    assert all(read_ref(ref)[0] == PNG for ref in inbound.media)
    blocks = ContextBuilder(manager.workspace).build_user_content(inbound.content, inbound.media)
    assert sum(b["type"] == "image_url" for b in blocks) == 2
    persisted = persist_user_image_blocks(blocks, media=inbound.media)
    assert sum(b["type"] == "image_attachment" for b in persisted) == 2
    assert "base64" not in json.dumps(persisted)
    assert sum(b["type"] == "image_url" for b in replay_user_image_blocks(persisted, inbound.media)) == 2
    policy = channel.turn_policy(inbound, inbound.session_key, ToolRegistry())
    projected = policy.prepare_messages([{"role": "user", "content": blocks,
                                          "context_metadata": inbound.metadata["context_metadata"]}])
    from nanobot.providers.base import LLMProvider

    wire = LLMProvider._sanitize_empty_content(LLMProvider._sanitize_request_messages(
        projected, frozenset({"role", "content"}),
    ))
    assert "qqimg:" not in json.dumps(wire)
    assert "https://" not in json.dumps(wire)
    assert sum(b["type"] == "image_url" for b in projected[0]["content"]) == 2
    output = await policy.tools.execute("get_image", {"image_id": ids[0]})
    assert any(b["type"] == "image_url" for b in output)
    assert fetch.await_count == 2
    session = manager.get_or_create(inbound.session_key)
    session.add_message("user", persisted, media=inbound.media, **inbound.metadata)
    manager.save(session)
    assert store.collect(7, now=time.time() + 9 * 86400) == 0
    session.last_archived = session.total_message_count
    manager.save(session)
    assert store.collect(7, now=time.time() + 9 * 86400) == 1
    assert all(read_ref(ref) is None for ref in inbound.media)
    restored = await policy.tools.execute("get_image", {"image_id": ids[0]})
    assert any(b["type"] == "image_url" for b in restored)
    assert fetch.await_count == 3
    assert store.collect(7, now=time.time()) == 0
    with pytest.raises(ValueError):
        store.source("different-group", ids[0])


def test_attachment_identity_scope_and_durable_source(tmp_path):
    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    db = manager.sessions_dir / "sessions.sqlite3"
    first = QQImages(db, "app")
    ref = first.allocate("group", "raw", 0, "https://cdn.example/one", 1)
    other = QQImages(db, "app")
    assert other.allocate("group", "raw", 0, "https://cdn.example/one", 1) == ref
    assert other.allocate("group", "raw", 1, "https://cdn.example/two", 1) != ref
    assert other.source("group", display_ref(ref)) == "https://cdn.example/one"



@pytest.mark.asyncio
async def test_at_quote_reply_and_source_errors(gateway, tmp_path, monkeypatch):  # noqa: F811
    from nanobot.agent.tools.context import RequestContext, request_context
    from nanobot.channels.qq.tests.test_group_agent import batch

    channel, emit, api = gateway
    channel._session_manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    channel.config.app_id = "app"
    fetch = AsyncMock(return_value=PNG)
    monkeypatch.setattr(channel, "_fetch_image", fetch)
    await emit("mention", "GROUP_AT_MESSAGE_CREATE", message_scene={"ext": ["msg_idx=reference", "ref_msg_idx=quoted"]},
               attachments=[{"url": "https://cdn.example/a", "filename": "first.png", "content_type": "image/png"}],
               msg_elements=[{"msg_idx": "quoted", "content": "", "attachments": [
                   {"url": "https://cdn.example/b", "filename": "second.png", "content_type": "image/png"}
               ]}])
    inbound = await batch(channel)
    assert len(inbound.media) == 2
    ids = [display_ref(ref) for ref in inbound.media]
    assert all(i in inbound.content for i in ids)
    assert "https://" not in inbound.content and "qqimg:" not in inbound.content
    policy = channel.turn_policy(inbound, inbound.session_key, ToolRegistry())
    api._http.request.return_value = {"file_info": "image"}
    api.post_group_message.return_value = {"id": "sent"}
    with request_context(RequestContext("qq", inbound.chat_id, workspace=tmp_path)):
        result = await policy.tools.execute("send_message", {"content": "", "media": [ids[0]]})
    assert not result.is_error
    store = channel._image_store()
    assert store.collect(7, now=time.time() + 9 * 86400) == 1
    fetch.side_effect = ValueError("Image unavailable (HTTP 403)")
    result = await policy.tools.execute("get_image", {"image_id": ids[0]})
    assert result.is_error and "403" in result
    assert "https://" not in result


@pytest.mark.asyncio
async def test_blocked_source_and_cancelled_ingestion(gateway, tmp_path, monkeypatch):  # noqa: F811
    import asyncio

    from nanobot.channels.qq import runtime

    channel, _, _ = gateway
    channel._session_manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    channel.config.app_id = "app"
    monkeypatch.setattr(runtime, "validate_url_target", lambda _url: (False, "blocked"))
    with pytest.raises(ValueError, match="blocked"):
        await channel._fetch_image("http://127.0.0.1/image")
    monkeypatch.setattr(channel, "_fetch_image", AsyncMock(side_effect=asyncio.CancelledError))
    with pytest.raises(asyncio.CancelledError):
        await channel._ingest_image("room", "raw", 0, "https://cdn.example/one", time.time())
    store = channel._image_store()
    ref = store.allocate("room", "raw", 0, "https://cdn.example/one", time.time())
    assert store.source("room", display_ref(ref)) == "https://cdn.example/one"
    assert read_ref(ref) is None


def test_tool_image_result_persists_reference_and_replays(tmp_path):
    from nanobot.session.turn_persistence import append_turn_rows
    from nanobot.utils.helpers import build_inline_image_block

    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    store = QQImages(manager.sessions_dir / "sessions.sqlite3", "app")
    ref = store.allocate("group", "raw", 0, "https://cdn.example/a", time.time())
    store.store("group", display_ref(ref), PNG)
    session = manager.get_or_create("qq:group:group")
    rows = [
        {"role": "user", "content": "show image"},
        {"role": "assistant", "content": "", "tool_calls": [{"id": "call", "type": "function",
            "function": {"name": "get_image", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "call", "name": "get_image",
            "content": [build_inline_image_block(PNG, "image/png", ref)]},
    ]
    append_turn_rows(session, rows, 0, boundary=None, input_persisted_early=False)
    assert session.messages[-1]["content"] == [{"type": "image_attachment", "id": ref, "path": ref}]
    manager.save(session)
    assert manager.get_or_create(session.key).get_history()[-1]["content"][0]["image_url"]["url"].endswith(base64.b64encode(PNG).decode())
    assert store.collect(7, now=time.time() + 9 * 86400) == 0


def test_shared_blob_is_not_removed_or_alias_forgotten_while_peer_is_active(tmp_path):
    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    store = QQImages(manager.sessions_dir / "sessions.sqlite3", "app")
    first = store.allocate("group", "raw", 0, "https://cdn.example/a", 1)
    second = store.allocate("group", "raw", 1, "https://cdn.example/b", 1)
    for ref in (first, second):
        store.store("group", display_ref(ref), PNG)
    session = manager.get_or_create("qq:group:group")
    session.add_message("user", "active", media=[second])
    manager.save(session)
    assert store.collect(7, now=time.time() + 9 * 86400) == 0
    assert read_ref(first)[0] == read_ref(second)[0] == PNG
    session.last_archived = session.total_message_count
    manager.save(session)
    assert store.collect(7, now=time.time() + 9 * 86400) == 1
    assert store.source("group", display_ref(first)) == "https://cdn.example/a"

def test_gc_indexes_cross_session_pending_checkpoint_and_compressed_rows(tmp_path):
    import sqlite3
    import zlib

    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    # These historical rows predate the first QQ image and must not be scanned
    # or backfilled when the index is first installed.
    other = manager.get_or_create("subagent:old")
    other.add_message("user", "legacy body")
    manager.save(other)
    store = QQImages(manager.sessions_dir / "sessions.sqlite3", "app")
    ref = store.allocate("group", "raw", 0, "https://cdn.example/a", 1)
    store.store("group", display_ref(ref), PNG)
    other.add_message("user", "active", media=[ref])
    manager.save(other)
    now = time.time() + 9 * 86400
    assert store.collect(7, now=now) == 0
    # Storage compression is an in-place update. Keep its earlier ref index.
    with sqlite3.connect(store.db) as db:
        pos, raw = db.execute("SELECT position,record FROM messages WHERE session_key=?", (other.key,)).fetchall()[-1]
        db.execute("UPDATE messages SET record=? WHERE session_key=? AND position=?",
                   (zlib.compress(raw.encode()), other.key, pos))
    assert store.collect(7, now=now) == 0
    with sqlite3.connect(store.db) as db:
        db.execute("UPDATE sessions SET last_archived=2 WHERE key=?", (other.key,))
        db.execute("INSERT INTO pending_inputs VALUES(?,?,?,?)", (other.key, "deferred", 0, json.dumps({"media": [ref]})))
    assert store.collect(7, now=now) == 0
    with sqlite3.connect(store.db) as db:
        db.execute("DELETE FROM pending_inputs WHERE session_key=?", (other.key,))
        db.execute("INSERT INTO checkpoints VALUES(?,?)", (other.key, json.dumps({"image": ref})))
    assert store.collect(7, now=now) == 0
    with sqlite3.connect(store.db) as db:
        db.execute("DELETE FROM checkpoints WHERE session_key=?", (other.key,))
        db.execute("UPDATE sessions SET metadata=? WHERE key=?", (json.dumps({"checkpoint": ref}), other.key))
    assert store.collect(7, now=now) == 0
    with sqlite3.connect(store.db) as db:
        db.execute("UPDATE sessions SET metadata='{}' WHERE key=?", (other.key,))
    assert store.collect(7, now=now) == 1
    assert store.source("group", display_ref(ref)) == "https://cdn.example/a"
    with pytest.raises(ValueError, match="original attachment"):
        store.store("group", display_ref(ref), PNG + b"changed")
    assert read_ref(ref) is None
    store.store("group", display_ref(ref), PNG)
    assert read_ref(ref)[0] == PNG


def test_gc_never_scans_message_records_after_index_install(tmp_path, monkeypatch):
    import sqlite3

    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    session = manager.get_or_create("subagent:large")
    session.messages = [{"role": "user", "content": "old" * 30000} for _ in range(100)]
    manager.save(session)
    store = QQImages(manager.sessions_dir / "sessions.sqlite3", "app")
    ref = store.allocate("group", "raw", 0, "https://cdn.example/a", 1)
    store.store("group", display_ref(ref), PNG)
    statements = []
    connect = store.connect

    def traced_connect():
        db = connect()
        db.set_trace_callback(statements.append)
        return db

    monkeypatch.setattr(store, "connect", traced_connect)
    assert store.collect(7, now=time.time() + 9 * 86400) == 1
    query = next(sql for sql in statements if "SELECT DISTINCT q.digest" in sql)
    with sqlite3.connect(store.db) as db:
        plan = " ".join(row[-1] for row in db.execute("EXPLAIN QUERY PLAN " + query))
    assert "qq_image_refs" in plan and "qq_images_digest" in plan
    assert not any("FROM messages" in sql for sql in statements)


def test_restore_repairs_corrupt_cached_blob_without_changing_identity(tmp_path):
    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    store = QQImages(manager.sessions_dir / "sessions.sqlite3", "app")
    ref = store.allocate("group", "raw", 0, "https://cdn.example/a", 1)
    store.store("group", display_ref(ref), PNG)
    blob = next(store.blobs.iterdir())
    blob.write_bytes(b"\x89PNG\r\n\x1a\n" + b"corrupt")
    assert read_ref(ref) is None
    store.store("group", display_ref(ref), PNG)
    assert read_ref(ref)[0] == PNG

def test_legacy_compressed_records_do_not_disable_index_but_new_unknown_blobs_do(tmp_path):
    import sqlite3
    import zlib

    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "sessions")
    session = manager.get_or_create("subagent:legacy")
    session.add_message("user", "old")
    manager.save(session)
    with sqlite3.connect(manager.sessions_dir / "sessions.sqlite3") as db:
        (record,) = db.execute("SELECT record FROM messages WHERE session_key=?", (session.key,)).fetchone()
        db.execute("UPDATE messages SET record=? WHERE session_key=?", (zlib.compress(record.encode()), session.key))
    store = QQImages(manager.sessions_dir / "sessions.sqlite3", "app")
    ref = store.allocate("group", "raw", 0, "https://cdn.example/a", 1)
    store.store("group", display_ref(ref), PNG)
    with sqlite3.connect(store.db) as db:
        assert db.execute("SELECT ready FROM qq_image_index_state").fetchone()[0] == 1
        # A foreign compressed insert has no proven reference index.
        db.execute("INSERT INTO messages VALUES(?,?,?)",
                   (session.key, 1, zlib.compress(json.dumps({"media": [ref]}).encode())))
        assert db.execute("SELECT ready FROM qq_image_index_state").fetchone()[0] == 0
    assert store.collect(7, now=time.time() + 9 * 86400) == 0
    assert read_ref(ref)[0] == PNG
