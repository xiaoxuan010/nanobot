from nanobot.agent.context_governance import BACKFILL_CONTENT, ContextGovernor


def _assistant_tool_call(call_id: str) -> dict:
    return {
        "role": "assistant",
        "content": "",
        "tool_calls": [{
            "id": call_id,
            "type": "function",
            "function": {"name": "exec", "arguments": "{}"},
        }],
    }


def test_drop_orphan_tool_results_drops_missing_tool_call_id() -> None:
    messages = [
        _assistant_tool_call("call_1"),
        {"role": "tool", "name": "exec", "content": "missing id"},
        {"role": "tool", "tool_call_id": "call_1", "name": "exec", "content": "ok"},
    ]

    result = ContextGovernor.drop_orphan_tool_results(messages)

    assert [m.get("tool_call_id") for m in result if m.get("role") == "tool"] == ["call_1"]


def test_drop_orphan_tool_results_drops_duplicate_tool_result() -> None:
    messages = [
        _assistant_tool_call("call_1"),
        {"role": "tool", "tool_call_id": "call_1", "name": "exec", "content": "first"},
        {"role": "tool", "tool_call_id": "call_1", "name": "exec", "content": "duplicate"},
    ]

    result = ContextGovernor.drop_orphan_tool_results(messages)

    tool_results = [m for m in result if m.get("role") == "tool"]
    assert len(tool_results) == 1
    assert tool_results[0]["content"] == "first"


def test_backfill_missing_tool_results_matches_each_reuse_of_a_call_id() -> None:
    messages = [
        _assistant_tool_call("call_1"),
        _assistant_tool_call("call_1"),
        {"role": "tool", "tool_call_id": "call_1", "name": "exec", "content": "ok"},
        _assistant_tool_call("call_1"),
    ]

    result = ContextGovernor.backfill_missing_tool_results(messages)

    assert [m["content"] for m in result] == ["", BACKFILL_CONTENT, "", "ok", "", BACKFILL_CONTENT]


def test_archive_digest_preserves_canonical_json_with_images() -> None:
    import hashlib
    import json
    from types import SimpleNamespace

    from nanobot.agent.context_governance import MeasuredArchivePrefix

    provider = SimpleNamespace()
    runtime = SimpleNamespace(model_preset="fixture", snapshot_signature=("中文", 123))
    messages = [
        {"role": "system", "content": "中文\n\"quotes\""},
        {"role": "user", "_meta": {"input_id": "ignored"}, "content": [
            {"type": "text", "text": "picture"},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64," + "A" * 1024}},
        ]},
    ]
    tools = [{"name": "fixture", "description": "例子"}]
    prefix = MeasuredArchivePrefix(provider, "fixture", messages, tools, 123)
    request = (type(provider).__qualname__, "fixture", runtime.model_preset, runtime.snapshot_signature,
               tools, [{k: v for k, v in m.items() if k != "_meta"} for m in messages])
    expected = hashlib.sha256(json.dumps(request, sort_keys=True, default=str).encode()).hexdigest()
    assert prefix.digest(runtime) == expected
