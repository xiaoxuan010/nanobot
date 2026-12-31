# pyright: reportIncompatibleMethodOverride=false

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from nanobot.agent.subagent import SubagentControlError, SubagentService
from nanobot.agent.tools.base import Tool, ToolResult
from nanobot.agent.tools.context import current_request_context, current_request_session_key
from nanobot.agent.tools.schema import (
    BooleanSchema,
    NumberSchema,
    StringSchema,
    tool_parameters_schema,
)
from nanobot.agent.tools.subagent_config import SubagentToolConfig
from nanobot.security.workspace_access import current_workspace_scope
from nanobot.session.manager import SessionPolicy

if TYPE_CHECKING:
    from nanobot.agent.model_runtime import ModelRuntimeResolver
    from nanobot.agent.tools.context import ToolContext


def _subagent_parameters(allow_sync: bool) -> dict[str, Any]:
    schema = tool_parameters_schema(
        action=StringSchema(
            "create starts a task; send queues a message; cancel requests an idempotent stop; "
            "check returns task status, receipts, and results.",
            enum=("create", "send", "cancel", "check"),
        ),
        task=StringSchema("Required for create: the task for the subagent to complete.", min_length=1),
        label=StringSchema("Display label for create."),
        model_preset=StringSchema(
            "For create: omit or null to use the configured subagent default; an empty string uses "
            "the parent model; otherwise use a preset name. Call check without task_id for available presets.",
            nullable=True,
        ),
        temperature=NumberSchema(
            description="Sampling temperature for create; inherits the selected model runtime if omitted.",
            minimum=0.0,
            maximum=2.0,
        ),
        wait=BooleanSchema(
            description=(
                "For create: true waits for the result if synchronous execution is allowed; "
                "false runs in background with a completion notification. "
                "Temporary sessions and hosts unable to receive background results require synchronous execution."
            ),
            default=False,
        ),
        task_id=StringSchema(
            "Full task ID returned by create. Required for send/cancel; optional for check. "
            "Omit for check to list the current session's active and recently finished tasks.",
            min_length=1,
        ),
        message=StringSchema(
            "Required for send: text, at most 8192 UTF-8 bytes. Accepted means queued, not delivered. "
            "Delivery receipts mean injected into the task transcript, not that the task acted on the message.",
            max_length=8192,
        ),
        required=["action"],
    )
    if not allow_sync:
        schema["properties"].pop("wait")
    return schema


class SubagentTool(Tool):
    """Manage the current session's private subagent tasks."""

    config_key = "subagent"

    @classmethod
    def config_cls(cls) -> type[SubagentToolConfig]:
        return SubagentToolConfig

    def __init__(
        self, service: SubagentService, model_runtime_resolver: ModelRuntimeResolver | None = None,
        *, allow_sync: bool = True,
    ):
        self._service = service
        self._model_runtime_resolver = model_runtime_resolver
        self._allow_sync = allow_sync

    @classmethod
    def enabled(cls, ctx: ToolContext) -> bool:
        return ctx.subagent_service is not None

    @classmethod
    def create(cls, ctx: ToolContext) -> Tool:
        if ctx.subagent_service is None:
            raise RuntimeError("SubagentTool requires a subagent service")
        return cls(
            ctx.subagent_service, ctx.model_runtime_resolver, allow_sync=ctx.config.subagent.allow_sync,
        )

    @property
    def name(self) -> str:
        return "subagent"

    @property
    def parameters(self) -> dict[str, Any]:
        return _subagent_parameters(self._allow_sync)

    @property
    def description(self) -> str:
        return (
            "Manage the current session's private subagent tasks. "
            "Background results arrive automatically; avoid repeated polling. "
            "Check with a known task_id to read older results. "
            "Check without task_id to see the configured subagent default and available model presets. "
            "Partial results or iteration limits do not mean completion."
        )

    @property
    def concurrency_safe(self) -> bool:
        return True

    def _model_options(self) -> dict[str, object]:
        resolver = self._model_runtime_resolver
        presets: list[dict[str, str]] = []
        if resolver is not None:
            presets = [
                {"name": name, "model": preset.model, "provider": preset.provider}
                for name, preset in resolver.model_presets.items()
            ]
        return {
            "default_model_preset": resolver.subagent_model_preset if resolver is not None else None,
            "model_presets": presets,
        }

    def _model_selection_hint(self) -> str:
        return (
            "For model_preset: omit or null uses the configured subagent default; "
            '"" uses the parent model; a preset name selects that preset. '
            "Available selections: " + json.dumps(self._model_options(), ensure_ascii=False)
        )

    def validate_params(self, params: dict[str, Any]) -> list[str]:
        errors = super().validate_params(params)
        if any(error.startswith("model_preset:") for error in errors):
            errors.append(self._model_selection_hint())
        return errors

    async def execute(
        self, action: str, task_id: str | None = None, message: str | None = None,
        task: str | None = None, label: str | None = None,
        temperature: float | None = None, wait: bool = False,
        model_preset: str | None = None, **kwargs: Any,
    ) -> str:
        if action == "create":
            if wait and not self._allow_sync:
                return ToolResult.error("Error: synchronous execution is disabled.")
            if not task or not task.strip():
                return ToolResult.error("Error: create requires a non-empty task")
            return await self._create_task(task, label, temperature, wait, model_preset)
        owner = current_request_session_key()
        try:
            if action == "check":
                if not owner:
                    raise SubagentControlError("task unavailable")
                records = await self._service.alist_for_parent(owner)
                if task_id is not None:
                    for record in records:
                        if record["task_id"] == task_id:
                            return json.dumps(record, ensure_ascii=False)
                    raise SubagentControlError("task unavailable")
                return json.dumps({**self._model_options(), "tasks": records}, ensure_ascii=False)
            if action in {"send", "cancel"}:
                if not task_id:
                    return ToolResult.error(f"Error: {action} requires task_id")
                if action == "send":
                    if not owner or not message or len(message.encode("utf-8")) > 8192:
                        return ToolResult.error("Error: send requires a non-empty message of at most 8192 UTF-8 bytes")
                    request = current_request_context()
                    return await self._service.send_message(task_id, owner, message, sender_generation=request.session_generation if request else None)
                if not owner:
                    raise SubagentControlError("task unavailable")
                status = await self._service.cancel(task_id, owner)
                return json.dumps(status, ensure_ascii=False)
            return ToolResult.error("Error: unknown subagent action")
        except SubagentControlError as exc:
            return ToolResult.error(f"Error: {exc}")

    async def _create_task(
        self, task: str, label: str | None, temperature: float | None, wait: bool,
        model_preset: str | None,
    ) -> str:
        request_ctx = current_request_context()
        if request_ctx is None:
            return ToolResult.error("Error: create requires an active request")
        resolver = self._model_runtime_resolver
        selected = resolver.subagent_model_preset if model_preset is None and resolver is not None else model_preset
        origin_channel = request_ctx.channel
        origin_chat_id = request_ctx.chat_id
        session_key = request_ctx.session_key or (
            f"{origin_channel}:{origin_chat_id}" if origin_channel and origin_chat_id else None
        )
        if not session_key:
            return ToolResult.error("Error: create requires an active session identity")
        requires_inline = not request_ctx.can_receive_background_results or not request_ctx.persist_session
        if requires_inline and not self._allow_sync:
            return ToolResult.error(
                "Error: this session cannot receive background subagent results, and synchronous execution is disabled."
            )
        inline = self._allow_sync and (wait or requires_inline)
        try:
            return await self._service.create(
                task=task,
                parent_key=session_key,
                origin_message_id=request_ctx.message_id,
                origin_turn_id=request_ctx.turn_id,
                label=label,
                temperature=temperature,
                model_preset=selected or None,
                wait=inline,
                workspace_scope=current_workspace_scope(),
                session_policy=SessionPolicy(
                    persist=request_ctx.persist_session,
                    log_content=request_ctx.log_content,
                ),
                parent_generation=request_ctx.session_generation,
            )
        except SubagentControlError as exc:
            return ToolResult.error(f"Error: {exc}")
