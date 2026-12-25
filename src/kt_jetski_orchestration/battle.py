"""Battle Mode: best-of-N parallel arms racing in isolated worktrees."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum
from typing import Any

from kt_jetski_orchestration.models import (
    OrchestrationError,
    WorkspaceMode,
)
from kt_jetski_orchestration.worktree import (
    MergeResult,
    MergeStrategy,
    WorktreeHandle,
    WorktreeManager,
)


class BattleEndType(str, Enum):
    WINNER = "WINNER"
    TIE = "TIE"
    KILL = "KILL"
    SKIP = "SKIP"
    REFERENCE = "REFERENCE"
    START_ERROR = "START_ERROR"


class ArmStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    ELIMINATED = "eliminated"
    FAILED = "failed"


@dataclass
class BattleArmSpec:
    """Configuration for one competing arm in Battle Mode."""

    name: str
    runner: Callable[[WorktreeHandle | None], Awaitable[Any]]
    model: str = "inherit"
    workspace_mode: WorkspaceMode = WorkspaceMode.BRANCH


@dataclass
class BattleArmState:
    """Live/final state of a competing Battle Mode arm."""

    arm_id: str
    name: str
    model: str
    worktree: WorktreeHandle | None = None
    status: ArmStatus = ArmStatus.PENDING
    result: Any = None
    score: float = 0.0
    eliminated_reason: str = ""
    error: str = ""
    diff: str = ""
    started_at: float = 0.0
    finished_at: float = 0.0


@dataclass(frozen=True)
class BattleConfig:
    """Settings for a Battle Mode session."""

    merge_strategy: MergeStrategy = MergeStrategy.SAFE_MERGE
    force_stop_running: bool = False
    base_ref: str = "HEAD"
    cleanup_losers: bool = True


@dataclass(frozen=True)
class BattleOutcome:
    """Final result of a completed Battle Mode session."""

    end_type: BattleEndType
    winner: BattleArmState | None
    arms: tuple[BattleArmState, ...]
    merge_result: MergeResult | None = None


JudgeFn = Callable[
    [list[BattleArmState]], Awaitable[tuple[str | None, dict[str, float]]]
]


class BattleRunner:
    """Orchestrates parallel best-of-N arms with isolation, elimination, and promotion."""

    def __init__(
        self,
        *,
        worktrees: WorktreeManager | None = None,
        config: BattleConfig | None = None,
    ) -> None:
        self.worktrees = worktrees
        self.config = config or BattleConfig()
        self._arms: dict[str, BattleArmState] = {}
        self._tasks: dict[str, asyncio.Task[Any]] = {}

    @property
    def arms(self) -> list[BattleArmState]:
        return list(self._arms.values())

    async def start(self, specs: list[BattleArmSpec]) -> list[BattleArmState]:
        """Provision isolated worktrees and launch all battle arms concurrently."""
        if len(specs) < 2:
            raise OrchestrationError("Battle Mode requires at least 2 competing arms")
        started: list[BattleArmState] = []
        for idx, spec in enumerate(specs, start=1):
            arm_id = f"arm-{idx}-{spec.name}"
            wt: WorktreeHandle | None = None
            if (
                self.worktrees is not None
                and spec.workspace_mode != WorkspaceMode.INHERIT
            ):
                wt = await self.worktrees.provision(
                    arm_id, mode=spec.workspace_mode, base_ref=self.config.base_ref
                )
            state = BattleArmState(
                arm_id=arm_id,
                name=spec.name,
                model=spec.model,
                worktree=wt,
                status=ArmStatus.RUNNING,
                started_at=time.time(),
            )
            self._arms[arm_id] = state
            self._tasks[arm_id] = asyncio.create_task(self._run_arm(state, spec.runner))
            started.append(state)
        return started

    async def _run_arm(
        self,
        state: BattleArmState,
        runner: Callable[[WorktreeHandle | None], Awaitable[Any]],
    ) -> None:
        try:
            state.result = await runner(state.worktree)
            if state.status == ArmStatus.RUNNING:
                state.status = ArmStatus.COMPLETED
        except asyncio.CancelledError:
            if state.status == ArmStatus.RUNNING:
                state.status = ArmStatus.ELIMINATED
        except Exception as exc:
            state.error = str(exc)
            state.status = ArmStatus.FAILED
        finally:
            state.finished_at = time.time()
            if self.worktrees is not None and state.worktree is not None:
                try:
                    state.diff = await self.worktrees.diff(state.worktree)
                except Exception:
                    state.diff = ""

    async def eliminate_arm(
        self, arm_id: str, reason: str = "eliminated"
    ) -> BattleArmState:
        """Eliminate a competing arm mid-battle and cancel its task."""
        state = self._arms.get(arm_id)
        if state is None:
            raise OrchestrationError(f"unknown battle arm {arm_id!r}")
        state.status = ArmStatus.ELIMINATED
        state.eliminated_reason = reason
        task = self._tasks.get(arm_id)
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        return state

    async def wait_all(self) -> list[BattleArmState]:
        """Wait for all non-eliminated arms to finish."""
        if self._tasks:
            await asyncio.gather(*self._tasks.values(), return_exceptions=True)
        return self.arms

    async def end(
        self,
        *,
        winner_arm_id: str | None = None,
        end_type: BattleEndType = BattleEndType.WINNER,
        force_stop_running: bool | None = None,
    ) -> BattleOutcome:
        """Finalize battle, refusing while arms are running unless forced."""
        force = (
            self.config.force_stop_running
            if force_stop_running is None
            else force_stop_running
        )
        running = [arm_id for arm_id, task in self._tasks.items() if not task.done()]
        if running and not force:
            raise OrchestrationError(
                f"TRAJECTORY_RUNNING: cannot end battle while arms are active ({running})"
            )
        for arm_id in running:
            await self.eliminate_arm(arm_id, reason="force_stop_running")

        winner: BattleArmState | None = None
        merge_result: MergeResult | None = None
        if winner_arm_id is not None:
            winner = self._arms.get(winner_arm_id)
            if winner is None:
                raise OrchestrationError(f"unknown winner arm {winner_arm_id!r}")
            if (
                end_type == BattleEndType.WINNER
                and self.worktrees is not None
                and winner.worktree is not None
            ):
                merge_result = await self.worktrees.promote(
                    winner.worktree, strategy=self.config.merge_strategy
                )

        if self.worktrees is not None and self.config.cleanup_losers:
            for state in self._arms.values():
                if state.worktree is not None:
                    await self.worktrees.cleanup(state.worktree)

        return BattleOutcome(
            end_type=end_type,
            winner=winner,
            arms=tuple(self._arms.values()),
            merge_result=merge_result,
        )

    async def run(
        self,
        specs: list[BattleArmSpec],
        *,
        judge: JudgeFn | None = None,
    ) -> BattleOutcome:
        """End-to-end helper: start arms, wait, judge survivors, promote winner."""
        await self.start(specs)
        await self.wait_all()
        survivors = [a for a in self._arms.values() if a.status == ArmStatus.COMPLETED]
        if not survivors:
            return await self.end(winner_arm_id=None, end_type=BattleEndType.KILL)

        winner_id: str | None = None
        if judge is not None:
            winner_id, scores = await judge(survivors)
            for arm_id, score in scores.items():
                if arm_id in self._arms:
                    self._arms[arm_id].score = score
        else:
            winner_id = survivors[0].arm_id

        end_type = BattleEndType.WINNER if winner_id else BattleEndType.TIE
        return await self.end(winner_arm_id=winner_id, end_type=end_type)
