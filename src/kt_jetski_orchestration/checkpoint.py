"""Koog-inspired RollbackToolRegistry and full state-machine checkpointing."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from kt_jetski_orchestration.models import OrchestrationError

CompensationFn = Callable[[dict[str, Any]], Awaitable[None]]


@dataclass(frozen=True)
class RecordedMutation:
    """One executed mutating tool step paired with its rollback arguments."""

    step_index: int
    tool_name: str
    args: dict[str, Any]
    irreversible: bool = False
    at: float = field(default_factory=time.time)


class RollbackToolRegistry:
    """Pairs mutating tools with compensating rollback actions (Koog learning)."""

    def __init__(self) -> None:
        self._compensators: dict[str, CompensationFn] = {}
        self._journal: list[RecordedMutation] = []

    def register(self, tool_name: str, compensator: CompensationFn) -> None:
        self._compensators[tool_name] = compensator

    def record(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        irreversible: bool = False,
    ) -> RecordedMutation:
        entry = RecordedMutation(
            step_index=len(self._journal) + 1,
            tool_name=tool_name,
            args=dict(args),
            irreversible=irreversible,
        )
        self._journal.append(entry)
        return entry

    def journal(self) -> list[RecordedMutation]:
        return list(self._journal)

    async def rollback_to(self, target_step: int) -> list[RecordedMutation]:
        """Reverse all recorded mutations after ``target_step`` in LIFO order.

        Refuses if any doomed step is marked ``irreversible`` or has no
        registered compensator.
        """
        doomed = [m for m in self._journal if m.step_index > target_step]
        for entry in doomed:
            if entry.irreversible:
                raise OrchestrationError(
                    f"cannot rollback past irreversible step {entry.step_index} ({entry.tool_name})"
                )
            if entry.tool_name not in self._compensators:
                raise OrchestrationError(
                    f"no rollback compensator registered for tool {entry.tool_name!r}"
                )
        reverted: list[RecordedMutation] = []
        for entry in reversed(doomed):
            await self._compensators[entry.tool_name](entry.args)
            reverted.append(entry)
        self._journal = [m for m in self._journal if m.step_index <= target_step]
        return reverted


@dataclass(frozen=True)
class OrchestratorCheckpoint:
    """Full serializable state-machine checkpoint for crash/kill recovery."""

    swarm_id: str
    member_name: str
    board_cursor: int
    active_task_id: str = ""
    active_fence: int = 0
    plan_node: str = "idle"
    worktree_branch: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)
    saved_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {
            "swarm_id": self.swarm_id,
            "member_name": self.member_name,
            "board_cursor": self.board_cursor,
            "active_task_id": self.active_task_id,
            "active_fence": self.active_fence,
            "plan_node": self.plan_node,
            "worktree_branch": self.worktree_branch,
            "metadata": dict(self.metadata),
            "saved_at": self.saved_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> OrchestratorCheckpoint:
        return cls(
            swarm_id=str(data["swarm_id"]),
            member_name=str(data["member_name"]),
            board_cursor=int(data.get("board_cursor", 0)),
            active_task_id=str(data.get("active_task_id", "")),
            active_fence=int(data.get("active_fence", 0)),
            plan_node=str(data.get("plan_node", "idle")),
            worktree_branch=str(data.get("worktree_branch", "")),
            metadata=dict(data.get("metadata") or {}),
            saved_at=float(data.get("saved_at", 0.0)),
        )

    def save(self, path: str | Path) -> Path:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(self.to_dict(), indent=2, sort_keys=True), encoding="utf-8"
        )
        os.chmod(tmp, 0o600)
        os.replace(tmp, target)
        return target

    @classmethod
    def load(cls, path: str | Path) -> OrchestratorCheckpoint:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls.from_dict(raw)
