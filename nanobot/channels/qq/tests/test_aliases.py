"""QQ short identity aliases use persisted mappings and model-only projection."""
from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from nanobot.bus.events import InboundMessage
from nanobot.channels.napcat.group_agent import GroupMessage
from nanobot.channels.napcat.group_rendering import render_group_messages
from nanobot.channels.qq.aliases import QQAliases
from nanobot.channels.qq.group import HistoryTool, NativeAction, PassiveReply, QQGroupHistory
from nanobot.runtime_context import (
    RUNTIME_CONTEXT_MESSAGE_META,
    RuntimeContextBlock,
    append_runtime_context,
    wrap_runtime_context_lines,
)

RAW_M = "ROBOT1.0_" + "A" * 108
RAW_U = "1234567890ABCDEF" * 2
RAW_G = "ABCDEF0123456789" * 2


def observation(mid=RAW_M, uid=RAW_U, *, segments=None, name=None, group=RAW_G):
    return GroupMessage(
        mid, group, uid, int(time.time()), name or uid,
        segments if segments is not None else [{"type": "text", "data": {"text": f"literal {mid} {uid}"}}],
        reference_id="reference-index",
    )


def test_persistent_independent_sequences_and_context(tmp_path):
    db = tmp_path / "sessions.sqlite3"
    a = QQAliases(db, "bot-A")
    assert a.encode("m", "group-1", RAW_M) == "m1"
    assert a.encode("u", "group-1", RAW_U) == "u1"
    b = QQAliases(db, "bot-A")
    assert b.encode("u", "group-2", RAW_U) == "u1"
    assert a.encode("g", "group-1", RAW_G) == "g1"
    assert b.encode("g", "group-2", RAW_G) == "g1"
    assert b.decode("g", "group-2", "g1") == RAW_G
    assert b.encode("g", "group-2", "another-group") == "g2"
    assert b.decode("m", "group-1", "#m1") == RAW_M
    assert b.decode("u", "group-2", "u1") == RAW_U
    assert b.decode("m", "group-1", RAW_M) == RAW_M
    assert b.encode("m", "group-2", RAW_M) == "m2"
    c = QQAliases(db, "bot-B")
    assert c.encode("u", "group-1", RAW_U) == "u2"
    assert c.encode("g", "group-1", RAW_G) == "g3"
    with pytest.raises(ValueError):
        c.decode("g", "group-1", "g1")
    with pytest.raises(ValueError):
        b.decode("m", "group-2", "m1")
    with pytest.raises(ValueError):
        c.decode("u", "group-1", "u1")
    with pytest.raises(ValueError):
        b.decode("m", "group-1", "u1")
    with pytest.raises(ValueError):
        b.decode("m", "group-1", "m99999999999999999999999999")


def test_concurrent_allocations(tmp_path):
    db = tmp_path / "sessions.sqlite3"
    def allocate(i):
        a = QQAliases(db, "bot")
        return a.encode("m", "group", f"message-{i % 10}")
    with ThreadPoolExecutor(max_workers=8) as pool:
        values = list(pool.map(allocate, range(80)))
    assert len(set(values)) == 10
    assert values[:10] == values[10:20] == values[70:]


def test_model_projection_preserves_metadata_and_literal_text(tmp_path):
    a = QQAliases(tmp_path / "sessions.sqlite3", "bot")
    h = QQGroupHistory(RAW_G, "qq:group:" + RAW_G, None, a)
    rec = observation()
    raw = {"role": "user", "content": render_group_messages([rec]),
           "context_metadata": {"napcat_observation": [rec.wire()]}, "_archive_origin": 13}
    out = h.prepare_messages([raw])[0]
    assert out["_archive_origin"] == 13
    assert out["context_metadata"] == raw["context_metadata"]
    assert out["content"].startswith("QQ group g1\n")
    assert "(u1) #m1:" in out["content"]
    assert f"literal {RAW_M} {RAW_U}" in out["content"]
    assert f"#{RAW_M}" in raw["content"]
    assert h.prepare_messages([raw]) == [out]
    other = observation(mid=RAW_M + "B", uid=RAW_U, name="Alex")
    next_row = {"role": "user", "content": render_group_messages([other]),
                "context_metadata": {"napcat_observation": [other.wire()]}}
    assert h.prepare_messages([raw, next_row])[0] == out


def test_marked_runtime_context_only(tmp_path):
    a = QQAliases(tmp_path / "sessions.sqlite3", "bot")
    h = QQGroupHistory(RAW_G, "qq:group:" + RAW_G, None, a)
    literal = f"Current QQ message_id: {json.dumps(RAW_M)}"
    block = RuntimeContextBlock("qq_group_sender", wrap_runtime_context_lines([
        literal, f"Current QQ sender member_openid: {json.dumps(RAW_U)}",
    ]))
    content, marker = append_runtime_context(literal, [block])
    row = {"role": "user", "content": content, "_meta": {RUNTIME_CONTEXT_MESSAGE_META: marker}}
    result = h.prepare_messages([row])[0]
    assert result["content"].startswith(literal + "\n\n")
    assert 'Current QQ message_id: "m1"' in result["content"]
    assert 'Current QQ sender member_openid: "u1"' in result["content"]
    assert row["content"] == content


@pytest.mark.asyncio
async def test_history_and_tools_roundtrip(tmp_path):
    a = QQAliases(tmp_path / "sessions.sqlite3", "bot")
    h = QQGroupHistory(RAW_G, "qq:group:" + RAW_G, None, a)
    rec = observation(name="Alex")
    inbound = InboundMessage("qq", RAW_U, "group:" + RAW_G, "text",
                             metadata={"context_metadata": {"napcat_observation": [rec.wire()]}})
    h.observe(inbound)
    read = HistoryTool("get_message", h)
    initial = await read.execute(message_id=RAW_M)
    info = json.loads(initial)
    assert info["message_id"] == "m1" and info["sender_id"] == "u1"
    assert info["message"].startswith("QQ group g1\n")
    assert "#m1:" in info["message"]
    assert json.loads(await read.execute(message_id="#m1")) == info
    assert (await read.execute(message_id="m999")).is_error
    captured = []
    async def send(anchor, content, media, files, mentions, target):
        captured.append((anchor, mentions, target))
        return ["actual-send-id"]
    async def recall(mid):
        captured.append(mid)
    async def transcribe(message):
        assert message.message_id == RAW_M
        return "voice"
    reply = PassiveReply(RAW_G, send, h, name="reply_message")
    reply.observe(inbound)
    sent = await reply.execute(content="hello", mentions=["u1"], message_id="m1")
    assert captured == [(RAW_M, [RAW_U], RAW_M)]
    sid = json.loads(sent)["message_id"]
    assert sid == "m2"
    voice = NativeAction("get_voice_transcript", reply, recall, transcribe, None)
    assert json.loads(await voice.execute(message_id="m1"))["message_id"] == "m1"
    revoke = NativeAction("recall_message", reply, recall, transcribe, None)
    assert not (await revoke.execute(message_id=sid)).is_error
    assert captured[-1] == "actual-send-id"
    assert (await reply.execute(content="x", mentions=["u999"], message_id="m1")).is_error

@pytest.mark.asyncio
async def test_persisted_history_and_pagination(tmp_path):
    from nanobot.session.manager import SessionManager
    manager = SessionManager(tmp_path / "workspace", sessions_root=tmp_path / "data")
    key = "qq:group:" + RAW_G
    session = manager.get_or_create(key)
    oldest = observation(mid=RAW_M + "1", uid=RAW_U, name="Alex")
    newest = observation(mid=RAW_M + "2", uid=RAW_U, name="Alex")
    for record in (oldest, newest):
        session.add_message("user", render_group_messages([record]),
                            context_metadata={"napcat_observation": [record.wire()]})
    manager.save(session)
    a = QQAliases(manager.sessions_dir / "sessions.sqlite3", "bot")
    h = QQGroupHistory(RAW_G, key, manager, a)
    read = HistoryTool("get_chat_history", h)
    # The first ever alias allocation is inside the persisted history query.
    result = json.loads(await read.execute(count=1))
    assert result["next_anchor"] == "m1"
    assert result["messages"].startswith("QQ group g1\n")
    assert "#m1:" in result["messages"]
    reopened = QQAliases(manager.sessions_dir / "sessions.sqlite3", "bot")
    h = QQGroupHistory(RAW_G, key, manager, reopened)
    result2 = json.loads(await HistoryTool("search_chat_history", h).execute(
        count=1, anchor="m1", sender_id="u1"))
    assert result2["messages"].startswith("QQ group g1\n")
    assert "#m2:" in result2["messages"]
    assert reopened.decode("m", RAW_G, "m1") == newest.message_id
    assert reopened.decode("m", RAW_G, "m2") == oldest.message_id
    assert newest.message_id in manager.get_or_create(key).messages[-1]["content"]

def test_alias_projection_keeps_archive_origins(tmp_path):
    from copy import deepcopy

    from nanobot.agent.memory import _safe_projection_ends
    h = QQGroupHistory(RAW_G, "qq:group:" + RAW_G, None, QQAliases(tmp_path / "sessions.sqlite3", "bot"))
    def record_row(mid, received):
        rec = observation(mid=mid, name="Alex")
        wire = rec.wire()
        wire["received_at_ns"] = received
        wire["media"] = []
        return {"role": "user", "content": render_group_messages([rec]),
                "context_metadata": {"napcat_observation": [wire]}}
    early = record_row("early", 5)
    late = record_row("late", 8)
    receipt = {"role": "tool", "content": "sent", "context_metadata": {
        "napcat_action": {"group_id": RAW_G, "completed_at_ns": 10},
    }}
    rows = [early, receipt, late]
    original = deepcopy(rows)
    assert 2 not in _safe_projection_ends(rows, [1, 2], h.prepare_messages)
    assert rows == original
    prepared = h.prepare_messages(rows)
    assert "#m2:" in prepared[1]["content"]
    assert prepared[2]["content"] == "sent"
