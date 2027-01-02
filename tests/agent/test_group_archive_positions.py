"""Compaction retains canonical QQ observations, even after projection."""
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from nanobot.agent.context_governance import (
    ContextCompactionState,
    ContextGovernanceConfig,
    ContextGovernor,
    ContextWindowExceededError,
    HistorySummary,
    ModelRequestState,
)
from nanobot.agent.memory import _archive_projection, _fitting_prefix, _safe_projection_ends
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.channels.napcat.group_agent import GroupMessage
from nanobot.channels.napcat.group_context import prepare_group_context
from nanobot.channels.napcat.group_rendering import render_group_messages
from nanobot.providers.conversation_state import ProviderConversationStateController
from nanobot.session.summary import RecoveredToolBatch, SessionSummaryCheckpoint
from nanobot.utils.helpers import build_inline_image_block


def _observation(*specs):
    messages = []
    records = []
    blocks = []
    for message_id, received, image in specs:
        segments = [{"type": "text", "data": {"text": f"message {message_id} "}}]
        paths = ()
        if image:
            path = f"/media/{message_id}.png"
            segments.append({"type": "image", "data": {"local_path": path}})
            paths = (path,)
            blocks.append(build_inline_image_block(message_id.encode(), "image/png", path))
        msg = GroupMessage(message_id, "100", "member", 1700000000, "Alice", segments, paths)
        messages.append(msg)
        records.append({**msg.wire(), "received_at_ns": received, "media": list(paths)})
    text = render_group_messages(messages)
    content = [*blocks, {"type": "text", "text": text}] if blocks else text
    return {"role": "user", "content": content, "context_metadata": {"napcat_observation": records}}


def _rows():
    return [
        {"role": "system", "content": "system"},
        _observation(("first", 1, False), ("second", 2, False)),
        {"role": "assistant", "content": None, "tool_calls": [{
            "id": "call", "type": "function", "function": {"name": "send_message", "arguments": "{}"},
        }]},
        {"role": "tool", "name": "send_message", "tool_call_id": "call", "content": "sent",
         "context_metadata": {"napcat_action": {"group_id": "100", "completed_at_ns": 10}}},
        _observation(("late", 8, False), ("new", 12, False)),
        {"role": "assistant", "content": "reply"},
        _observation(("image", 15, True)),
    ]


def _config(provider):
    return ContextGovernanceConfig(
        provider=provider, model="test", tools=ToolRegistry(), workspace=None,
        session_key="qq:group:100", max_tool_result_chars=16_000,
        context_window_tokens=200_000, max_tokens=8192, prepare_messages=prepare_group_context,
    )


def test_projected_receipt_fragment_does_not_cross_raw_archive_boundary():
    rows = _rows()
    projection = _archive_projection(rows, prepare_group_context)
    late_position = next(i for i, row in enumerate(projection) if "#late:" in str(row.get("content")))
    receipt_position = next(i for i, row in enumerate(projection) if row.get("role") == "tool")
    new_position = next(i for i, row in enumerate(projection) if "#new:" in str(row.get("content")))
    assert late_position < receipt_position < new_position
    assert 4 not in _safe_projection_ends(rows, list(range(1, len(rows))), prepare_group_context)
    assert 5 in _safe_projection_ends(rows, list(range(1, len(rows))), prepare_group_context)


def test_fitting_prefix_never_cuts_between_a_moved_observation_and_receipt():
    rows = _rows()
    provider = MagicMock()
    provider.estimate_prompt_tokens.side_effect = lambda messages, *_: (len(messages) * 10, "fixture")
    runtime = SimpleNamespace(provider=provider, model="test")
    # Raw position 4 would fit, but crosses a reordered fragment. Position 5
    # keeps the fragment and its receipt together but no longer fits.
    assert _fitting_prefix(rows, runtime, [], 50, prepare_messages=prepare_group_context) == 2


def test_archive_rows_preserve_raw_positions_when_group_text_changes():
    rows = _rows()
    config = _config(MagicMock())
    compaction = ContextCompactionState.from_messages(rows, AsyncMock(), None)
    state = SimpleNamespace(config=config, compaction=compaction)
    archive_rows, positions = ContextGovernor()._archive_rows(state)
    assert archive_rows == rows
    assert positions == list(range(1, len(rows)))
    assert ContextGovernor().prepare_messages_for_model(config, rows) != rows


def test_backfilled_tool_result_does_not_create_noncanonical_retained_cut():
    rows = _rows()
    # Remove the tool receipt; governance backfills its result without a raw index.
    rows.pop(3)
    provider = MagicMock()
    provider.estimate_prompt_tokens.side_effect = lambda messages, *_: (len(messages) * 10, "fixture")
    config = _config(provider)
    compaction = ContextCompactionState.from_messages(rows, AsyncMock(), None)
    state = SimpleNamespace(config=config, compaction=compaction)
    archive_rows, positions = ContextGovernor()._archive_rows(state)
    assert -1 in positions
    assert archive_rows[positions.index(-1) + 1]["role"] == "tool"
    end = _fitting_prefix(
        archive_rows, SimpleNamespace(provider=provider, model="test"), [], 50,
        prepare_messages=prepare_group_context,
    )
    assert end is not None
    assert archive_rows[end]["role"] in ("user", "assistant")
    assert positions[end - 1] >= 0


def test_archive_rows_maps_recovered_summary_raw_suffix():
    rows = _rows()
    config = _config(MagicMock())
    compaction = ContextCompactionState.from_messages(rows, AsyncMock(), None)
    compaction.summary_checkpoint = SessionSummaryCheckpoint("previous", 2, RecoveredToolBatch(2, 99))
    compaction.accepted_messages = [
        {"role": "system", "content": "system with previous summary"},
        *deepcopy(rows[2:]),
    ]
    state = SimpleNamespace(config=config, compaction=compaction)
    archive_rows, positions = ContextGovernor()._archive_rows(state)
    assert archive_rows == compaction.accepted_messages
    assert positions == list(range(2, len(rows)))


@pytest.mark.asyncio
async def test_unmatched_raw_suffix_still_allows_complete_summary():
    rows = _rows()
    provider = MagicMock()
    provider.can_resume_conversation_state.return_value = False
    provider.estimate_prompt_tokens.return_value = (100, "fixture")
    config = _config(provider)
    consolidate = AsyncMock(return_value=HistorySummary("complete", retained=0))
    comp = ContextCompactionState.from_messages(rows, consolidate, None)
    # Simulate a recovered/injected accepted transcript with additional material.
    comp.accepted_messages.append({"role": "user", "content": "extra accepted context"})
    pending = [{"role": "user", "content": "pending"}]
    comp.raw_messages = [*deepcopy(rows), *pending]
    checkpoint = AsyncMock()
    state = ModelRequestState(
        config=config, compaction=comp,
        conversation=ProviderConversationStateController(
            provider=provider, model="test", messages=rows, session_id="qq:group:100",
        ),
        checkpoint_summary=checkpoint,
    )
    governor = ContextGovernor()
    await governor._compact_request_history(state, pending, (250_000, "fixture"), tool_definitions=[])
    assert consolidate.await_count == 1
    assert checkpoint.await_args.args[0].transcript_boundary == len(rows)


@pytest.mark.asyncio
async def test_two_retained_compactions_checkpoint_raw_row_once_and_project_image_once(monkeypatch):
    rows = _rows()
    provider = MagicMock()
    provider.can_resume_conversation_state.return_value = False
    provider.estimate_prompt_tokens.return_value = (100, "fixture")
    config = _config(provider)
    consolidate = AsyncMock(side_effect=[HistorySummary("first summary", retained=2),
                                         HistorySummary("second summary", retained=1)])
    comp = ContextCompactionState.from_messages(rows, consolidate, None)
    pending = [{"role": "user", "content": "pending"}]
    comp.raw_messages = [*deepcopy(rows), *pending]
    checkpoint = AsyncMock()
    state = ModelRequestState(
        config=config, compaction=comp,
        conversation=ProviderConversationStateController(
            provider=provider, model="test", messages=rows, session_id="qq:group:100",
        ),
        checkpoint_summary=checkpoint,
    )
    governor = ContextGovernor()
    original = governor._fit_pending_file_reads
    tries = 0

    def force_second(*args, **kwargs):
        nonlocal tries
        tries += 1
        if tries == 1:
            raise ContextWindowExceededError(
                session_key=config.session_key, estimated_tokens=250_000,
                input_budget=190_000, source="fixture",
            )
        return original(*args, **kwargs)

    monkeypatch.setattr(governor, "_fit_pending_file_reads", force_second)
    result = await governor._compact_request_history(state, pending, (250_000, "fixture"), tool_definitions=[])
    assert consolidate.await_count == 2
    assert consolidate.await_args_list[0].args[0] == rows
    # The second archive still receives raw retained rows, not projected image labels.
    second_input = consolidate.await_args_list[1].args[0]
    assert second_input[-1] == rows[-1]
    assert checkpoint.await_count == 1
    assert checkpoint.await_args.args[0].transcript_boundary == len(rows) - 1
    images = [part for row in result.messages for part in row.get("content", [])
              if isinstance(part, dict) and part.get("type") == "image_url"]
    assert len(images) == 1
    assert images[0]["image_url"] == rows[-1]["content"][0]["image_url"]
    assert sum(str(row.get("content")).count("</image>") for row in result.messages) == 1
