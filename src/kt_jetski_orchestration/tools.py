"""Agent-facing BaseTool bindings for swarm management, board I/O, fenced tasks, and facts."""

from __future__ import annotations

import json
from typing import Any

from kohakuterrarium.modules.tool.base import BaseTool, ToolResult
from kt_jetski_orchestration.models import (
    DEFAULT_LEASE_TTL_S,
    FactVerdict,
    MessageKind,
    OrchestrationError,
    TaskState,
    WorkspaceMode,
)
from kt_jetski_orchestration.swarm import SwarmManager


def _json_ok(payload: Any) -> ToolResult:
    return ToolResult(output=json.dumps(payload, indent=2, sort_keys=True))


class SwarmManageTool(BaseTool):
    """Manage swarm roster: set title, spawn workers/shards, switch models, kill, or inspect status."""

    def __init__(self, swarm: SwarmManager, actor: str) -> None:
        self._swarm = swarm
        self._actor = actor

    @property
    def tool_name(self) -> str:
        return "swarm_manage"

    @property
    def description(self) -> str:
        return (
            "Manage the swarm: add single/sharded/homogeneous workers, switch models, "
            "permanently kill workers, set swarm title, or check status."
        )

    def get_parameters_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["status", "title", "add", "model", "kill"],
                },
                "name": {"type": "string"},
                "brief": {"type": "string"},
                "role": {"type": "string"},
                "model": {"type": "string"},
                "workspace": {
                    "type": "string",
                    "enum": ["inherit", "share", "branch"],
                },
                "n": {"type": "integer", "minimum": 1},
                "tasks": {"type": "array", "items": {"type": "string"}},
                "fork": {"type": "string"},
                "title": {"type": "string"},
                "reason": {"type": "string"},
            },
            "required": ["action"],
        }

    async def execute(self, args: dict[str, Any], context: Any = None) -> ToolResult:
        action = str(args.get("action", ""))
        try:
            if action == "status":
                entries = [
                    {
                        "name": e.name,
                        "role": e.role,
                        "model": e.model,
                        "state": e.state.value,
                        "owner": e.owner,
                        "killed": e.killed,
                        "unread": e.unread,
                        "workspace_mode": e.workspace_mode.value,
                        "workspace_path": e.workspace_path,
                    }
                    for e in self._swarm.status()
                ]
                return _json_ok(
                    {
                        "title": self._swarm.board.title,
                        "coordinator": self._swarm.coordinator,
                        "members": entries,
                    }
                )
            if action == "title":
                self._swarm.set_title(self._actor, str(args.get("title", "")))
                return _json_ok({"title": self._swarm.board.title})
            if action == "add":
                created = await self._swarm.add_worker(
                    self._actor,
                    str(args.get("name", "")),
                    str(args.get("brief", "")),
                    role=str(args.get("role", "worker")),
                    model=str(args.get("model", "inherit")),
                    workspace=WorkspaceMode(args.get("workspace", "inherit")),
                    n=int(args.get("n", 1)),
                    tasks=list(args["tasks"]) if args.get("tasks") else None,
                    fork_from=args.get("fork"),
                )
                return _json_ok({"added": [m.to_dict() for m in created]})
            if action == "model":
                updated = await self._swarm.switch_model(
                    self._actor,
                    str(args.get("name") or self._actor),
                    str(args.get("model", "")),
                    reason=str(args.get("reason", "")),
                )
                return _json_ok({"updated": [m.to_dict() for m in updated]})
            if action == "kill":
                killed = await self._swarm.kill_worker(
                    self._actor, str(args.get("name", ""))
                )
                return _json_ok({"killed": killed.to_dict()})
            return ToolResult(output="", error=f"unknown swarm action {action!r}")
        except (OrchestrationError, ValueError) as exc:
            return ToolResult(output="", error=str(exc))


class BoardPostTool(BaseTool):
    """Post a typed message with @mention routing to the shared swarm board."""

    def __init__(self, swarm: SwarmManager, actor: str) -> None:
        self._swarm = swarm
        self._actor = actor

    @property
    def tool_name(self) -> str:
        return "board_post"

    @property
    def description(self) -> str:
        return "Post a typed message (decision/failure/review/stuck/quota/error/fyi/done) to the board."

    def get_parameters_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "kind": {
                    "type": "string",
                    "enum": [k.value for k in MessageKind],
                },
                "text": {"type": "string"},
                "channel": {"type": "string"},
            },
            "required": ["kind", "text"],
        }

    async def execute(self, args: dict[str, Any], context: Any = None) -> ToolResult:
        try:
            msg = self._swarm.board.post(
                self._actor,
                str(args["kind"]),
                str(args["text"]),
                channel=str(args.get("channel", "")),
            )
            return _json_ok(msg.to_dict())
        except (OrchestrationError, ValueError) as exc:
            return ToolResult(output="", error=str(exc))


class BoardReadTool(BaseTool):
    """Read unread messages on the shared swarm board and advance the member cursor."""

    def __init__(self, swarm: SwarmManager, actor: str) -> None:
        self._swarm = swarm
        self._actor = actor

    @property
    def tool_name(self) -> str:
        return "board_read"

    @property
    def description(self) -> str:
        return "Read new messages from the swarm board visible to this member."

    def get_parameters_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "advance": {"type": "boolean"},
                "since": {"type": "integer", "minimum": 0},
            },
        }

    async def execute(self, args: dict[str, Any], context: Any = None) -> ToolResult:
        try:
            msgs = self._swarm.board.read(
                self._actor,
                advance=bool(args.get("advance", True)),
                since=args.get("since"),
            )
            return _json_ok({"messages": [m.to_dict() for m in msgs]})
        except (OrchestrationError, ValueError) as exc:
            return ToolResult(output="", error=str(exc))


class SwarmWaitTool(BaseTool):
    """Event-driven wait for new mentions or board messages without polling."""

    def __init__(self, swarm: SwarmManager, actor: str) -> None:
        self._swarm = swarm
        self._actor = actor

    @property
    def tool_name(self) -> str:
        return "swarm_wait"

    @property
    def description(self) -> str:
        return "Wait for new board messages or @mentions without polling."

    def get_parameters_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "since": {"type": "integer", "minimum": 0},
                "mentions_only": {"type": "boolean"},
                "timeout_s": {"type": "number", "minimum": 0},
            },
        }

    async def execute(self, args: dict[str, Any], context: Any = None) -> ToolResult:
        try:
            msgs = await self._swarm.board.wait_for_messages(
                self._actor,
                since=args.get("since"),
                mentions_only=bool(args.get("mentions_only", True)),
                timeout_s=float(args.get("timeout_s", 30.0)),
            )
            return _json_ok({"messages": [m.to_dict() for m in msgs]})
        except (OrchestrationError, ValueError) as exc:
            return ToolResult(output="", error=str(exc))


class BoardTaskTool(BaseTool):
    """Create, claim, renew, checkpoint, complete, release, block, or list fenced tasks."""

    def __init__(self, swarm: SwarmManager, actor: str) -> None:
        self._swarm = swarm
        self._actor = actor

    @property
    def tool_name(self) -> str:
        return "board_task"

    @property
    def description(self) -> str:
        return "Manage fenced lease tasks on the shared swarm board."

    def get_parameters_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": [
                        "create",
                        "claim",
                        "renew",
                        "checkpoint",
                        "complete",
                        "release",
                        "block",
                        "unblock",
                        "list",
                        "reap",
                    ],
                },
                "task_id": {"type": "string"},
                "title": {"type": "string"},
                "body": {"type": "string"},
                "labels": {"type": "array", "items": {"type": "string"}},
                "match_all_labels": {"type": "boolean"},
                "fence": {"type": "integer"},
                "ttl_s": {"type": "number"},
                "note": {"type": "string"},
                "result": {"type": "string"},
                "reason": {"type": "string"},
                "ask": {"type": "string"},
                "idempotency_key": {"type": "string"},
                "state": {"type": "string", "enum": [s.value for s in TaskState]},
            },
            "required": ["action"],
        }

    async def execute(self, args: dict[str, Any], context: Any = None) -> ToolResult:
        action = str(args.get("action", ""))
        board = self._swarm.board
        try:
            if action == "create":
                task = board.make_task(
                    str(args.get("title", "")),
                    str(args.get("body", "")),
                    labels=list(args.get("labels") or []),
                    idempotency_key=str(args.get("idempotency_key", "")),
                )
                return _json_ok(task.to_dict())
            if action == "claim":
                task = board.claim_task(
                    self._actor,
                    labels=list(args.get("labels") or []),
                    ttl_s=float(args.get("ttl_s", DEFAULT_LEASE_TTL_S)),
                    match_all_labels=bool(args.get("match_all_labels", False)),
                )
                return _json_ok(task.to_dict())
            if action == "renew":
                task = board.renew_lease(
                    str(args["task_id"]),
                    self._actor,
                    int(args["fence"]),
                    ttl_s=float(args.get("ttl_s", DEFAULT_LEASE_TTL_S)),
                )
                return _json_ok(task.to_dict())
            if action == "checkpoint":
                task = board.checkpoint_note(
                    str(args["task_id"]),
                    self._actor,
                    int(args["fence"]),
                    str(args.get("note", "")),
                    ttl_s=float(args.get("ttl_s", DEFAULT_LEASE_TTL_S)),
                )
                return _json_ok(task.to_dict())
            if action == "complete":
                task = board.complete_task(
                    str(args["task_id"]),
                    self._actor,
                    int(args["fence"]),
                    str(args.get("result", "")),
                )
                return _json_ok(task.to_dict())
            if action == "release":
                task = board.release_task(
                    str(args["task_id"]),
                    self._actor,
                    int(args["fence"]),
                    reason=str(args.get("reason", "")),
                )
                return _json_ok(task.to_dict())
            if action == "block":
                task = board.block_task(
                    str(args["task_id"]),
                    self._actor,
                    int(args["fence"]),
                    ask=str(args.get("ask", "")),
                )
                return _json_ok(task.to_dict())
            if action == "unblock":
                task = board.unblock_task(
                    str(args["task_id"]), resolution=str(args.get("note", ""))
                )
                return _json_ok(task.to_dict())
            if action == "reap":
                reaped = board.reap_expired_leases()
                return _json_ok({"reaped": reaped})
            if action == "list":
                state = TaskState(args["state"]) if args.get("state") else None
                return _json_ok(
                    {"tasks": [t.to_dict() for t in board.list_tasks(state=state)]}
                )
            return ToolResult(output="", error=f"unknown board_task action {action!r}")
        except (OrchestrationError, ValueError, KeyError) as exc:
            return ToolResult(output="", error=str(exc))


class BoardFactTool(BaseTool):
    """Assert, independently verify, or query structured facts in the shared target model."""

    def __init__(self, swarm: SwarmManager, actor: str) -> None:
        self._swarm = swarm
        self._actor = actor

    @property
    def tool_name(self) -> str:
        return "board_fact"

    @property
    def description(self) -> str:
        return (
            "Assert, independently witness-verify, or query facts on the shared board."
        )

    def get_parameters_schema(self) -> dict[str, Any]:
        return {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["assert", "verify", "query"]},
                "fact_id": {"type": "string"},
                "subject": {"type": "string"},
                "predicate": {"type": "string"},
                "value": {},
                "confidence": {"type": "number"},
                "evidence": {"type": "string"},
                "verdict": {"type": "string", "enum": [v.value for v in FactVerdict]},
                "notes": {"type": "string"},
                "verified_only": {"type": "boolean"},
            },
            "required": ["action"],
        }

    async def execute(self, args: dict[str, Any], context: Any = None) -> ToolResult:
        action = str(args.get("action", ""))
        board = self._swarm.board
        try:
            if action == "assert":
                fact = board.assert_fact(
                    self._actor,
                    str(args["subject"]),
                    str(args["predicate"]),
                    args.get("value"),
                    confidence=float(args.get("confidence", 1.0)),
                    evidence=str(args.get("evidence", "")),
                )
                return _json_ok(fact.to_dict())
            if action == "verify":
                fact = board.verify_fact(
                    str(args["fact_id"]),
                    self._actor,
                    str(args["verdict"]),
                    notes=str(args.get("notes", "")),
                )
                return _json_ok(fact.to_dict())
            if action == "query":
                facts = board.query_facts(
                    subject=args.get("subject"),
                    predicate=args.get("predicate"),
                    verified_only=bool(args.get("verified_only", False)),
                )
                return _json_ok({"facts": [f.to_dict() for f in facts]})
            return ToolResult(output="", error=f"unknown board_fact action {action!r}")
        except (OrchestrationError, ValueError, KeyError) as exc:
            return ToolResult(output="", error=str(exc))


def orchestration_tools(swarm: SwarmManager, actor: str) -> list[BaseTool]:
    """Return the complete set of 6 board/swarm orchestration tools for ``actor``."""
    return [
        SwarmManageTool(swarm, actor),
        BoardPostTool(swarm, actor),
        BoardReadTool(swarm, actor),
        SwarmWaitTool(swarm, actor),
        BoardTaskTool(swarm, actor),
        BoardFactTool(swarm, actor),
    ]
