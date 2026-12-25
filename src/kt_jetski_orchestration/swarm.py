"""Swarm coordinator manager and standing fleet member runner."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from kt_jetski_orchestration.admin import AdminControls
from kt_jetski_orchestration.board import MemoryBoardStore
from kt_jetski_orchestration.models import (
    DEFAULT_LEASE_TTL_S,
    BoardMember,
    BoardTask,
    EmptyFinalAnswerError,
    FenceLostError,
    MemberKilledError,
    MemberState,
    MessageKind,
    OrchestrationError,
    OwnershipError,
    TaskNotReadyError,
    WorkspaceMode,
    validate_worker_name,
)
from kt_jetski_orchestration.worktree import WorktreeManager
from kohakuterrarium.utils.logging import get_logger

_logger = get_logger(__name__)

SpawnHook = Callable[[BoardMember, str, str | None], Awaitable[None]]
ModelSwitchHook = Callable[[BoardMember, str, str], Awaitable[None]]
TaskWorkerFn = Callable[[BoardTask, str], Awaitable[str]]


@dataclass(frozen=True)
class SwarmStatusEntry:
    """Snapshot of one swarm member's state for status inspection."""

    name: str
    role: str
    model: str
    state: MemberState
    owner: str
    killed: bool
    unread: int
    workspace_mode: WorkspaceMode
    workspace_path: str


class SwarmManager:
    """High-level native swarm manager over a shared ``BoardStore``.

    Enforces Jetski swarm invariants:
    - Single coordinator with exclusive ``set_title`` and global worker control.
    - Workers can spawn helpers, and may kill/re-model only their own helpers.
    - Native swarm kills are non-cascading (helpers survive) and permanent.
    - Mid-run model switching requires target to be ``WAITING`` or ``STOPPED``.
    - Quota-exhausted models are refused for ``add_worker`` and ``switch_model``.
    - Supports homogeneous copies (``n``), sharded tasks (``tasks``), and
      git worktree isolation (``SHARE`` / ``BRANCH``).
    """

    def __init__(
        self,
        board: MemoryBoardStore,
        *,
        coordinator: str = "coordinator",
        worktrees: WorktreeManager | None = None,
        admin: AdminControls | None = None,
        on_spawn: SpawnHook | None = None,
        on_model_switch: ModelSwitchHook | None = None,
    ) -> None:
        self.board = board
        self.worktrees = worktrees
        self.admin = admin or AdminControls()
        self._on_spawn = on_spawn
        self._on_model_switch = on_model_switch
        self._exhausted_models: set[str] = set()
        if not self.board.coordinator:
            self.board.set_coordinator(coordinator)

    @property
    def coordinator(self) -> str:
        return self.board.coordinator

    def set_title(self, actor: str, title: str) -> None:
        if actor != self.coordinator:
            raise OwnershipError("only the coordinator can set the swarm title")
        self.board.set_title(title)

    def record_quota_exhausted(self, model: str) -> None:
        if model:
            self._exhausted_models.add(model)

    def clear_quota_exhausted(self, model: str) -> None:
        self._exhausted_models.discard(model)

    def is_model_exhausted(self, model: str) -> bool:
        return bool(model and model in self._exhausted_models)

    async def add_worker(
        self,
        actor: str,
        name: str,
        brief: str,
        *,
        role: str = "worker",
        model: str = "inherit",
        workspace: WorkspaceMode = WorkspaceMode.INHERIT,
        n: int = 1,
        tasks: list[str] | None = None,
        fork_from: str | None = None,
    ) -> list[BoardMember]:
        """Spawn one worker, ``n`` homogeneous copies, or ``len(tasks)`` sharded workers."""
        self.admin.assert_spawn_allowed(actor)
        caller = self.board.get_member(actor)
        if caller.killed:
            raise MemberKilledError("you were killed and cannot add workers")
        if model != "inherit" and self.is_model_exhausted(model):
            raise OrchestrationError(f"model {model!r} is currently quota-exhausted")
        if fork_from is not None:
            self.board.get_member(fork_from)

        targets: list[tuple[str, str]] = []
        if tasks:
            for idx, slice_target in enumerate(tasks, start=1):
                wname = f"{name}-{idx}"
                validate_worker_name(wname)
                targets.append((wname, f"@{wname} [slice: {slice_target}]\n{brief}"))
        elif n > 1:
            for idx in range(1, n + 1):
                wname = f"{name}-{idx}"
                validate_worker_name(wname)
                targets.append((wname, f"@{wname} {brief}"))
        else:
            validate_worker_name(name)
            targets.append((name, f"@{name} {brief}"))

        created: list[BoardMember] = []
        for wname, assignment in targets:
            ws_path = ""
            if self.worktrees is not None and workspace != WorkspaceMode.INHERIT:
                handle = await self.worktrees.provision(wname, mode=workspace)
                ws_path = str(handle.path)
            member = BoardMember(
                name=wname,
                role=role,
                model=model,
                state=MemberState.WAITING,
                owner=actor,
                workspace_mode=workspace,
                workspace_path=ws_path,
            )
            self.board.add_member(member)
            self.board.post(
                actor, MessageKind.FYI, assignment, channel=member.home_channel
            )
            if self._on_spawn is not None:
                await self._on_spawn(member, assignment, fork_from)
            created.append(member)
        return created

    def _resolve_manageable_targets(self, actor: str, target: str) -> list[BoardMember]:
        """Resolve a single name, a ``<base>-<k>`` group, or ``all``."""
        if target == "all":
            candidates = [
                m
                for m in self.board.members()
                if not m.killed and m.name != self.coordinator
            ]
            if actor != self.coordinator:
                candidates = [m for m in candidates if m.owner == actor]
            return candidates
        try:
            return [self.board.get_member(target)]
        except OrchestrationError:
            prefix = f"{target}-"
            group = [
                m
                for m in self.board.members()
                if m.name.startswith(prefix) and not m.killed
            ]
            if not group:
                raise OrchestrationError(f"unknown swarm target {target!r}")
            return group

    def _assert_manage_authority(self, actor: str, target: BoardMember) -> None:
        if actor == self.coordinator:
            return
        if target.name == actor:
            return
        if target.owner != actor:
            raise OwnershipError(
                f"{actor!r} cannot manage {target.name!r} (owned by {target.owner!r})"
            )

    async def switch_model(
        self, actor: str, target: str, model: str, *, reason: str = ""
    ) -> list[BoardMember]:
        """Switch model for a waiting/stopped worker, group, or all live workers."""
        if self.is_model_exhausted(model):
            raise OrchestrationError(f"model {model!r} is currently quota-exhausted")
        resolved = self._resolve_manageable_targets(actor, target)
        for member in resolved:
            self._assert_manage_authority(actor, member)
            if member.killed:
                raise MemberKilledError(
                    f"cannot switch model of killed member {member.name!r}"
                )
            if member.state == MemberState.WORKING:
                raise OrchestrationError(
                    f"worker {member.name!r} is mid-turn; wait until waiting/stopped"
                )
        for member in resolved:
            member.model = model
            member.quota_exhausted = False
            if self._on_model_switch is not None:
                await self._on_model_switch(member, model, reason)
            note = f"@{member.name} switched model to {model}"
            if reason:
                note += f" ({reason})"
            self.board.post(
                actor, MessageKind.DECISION, note, channel=member.home_channel
            )
        return resolved

    async def kill_worker(self, actor: str, target: str) -> BoardMember:
        """Permanently kill a worker (non-cascading) and clean up its worktree."""
        member = self.board.get_member(target)
        if member.name == self.coordinator:
            raise OwnershipError("cannot kill the swarm coordinator")
        if actor != self.coordinator and member.owner != actor:
            raise OwnershipError(
                f"{actor!r} cannot kill {member.name!r} (owned by {member.owner!r})"
            )
        self.board.mark_killed(member.name)
        if (
            self.worktrees is not None
            and member.workspace_mode != WorkspaceMode.INHERIT
        ):
            await self.worktrees.cleanup(member.name)
        return member

    def set_member_state(self, name: str, state: MemberState) -> None:
        member = self.board.get_member(name)
        if member.killed and state != MemberState.KILLED:
            raise MemberKilledError(f"member {name!r} is permanently killed")
        member.state = state

    def status(self) -> list[SwarmStatusEntry]:
        return [
            SwarmStatusEntry(
                name=m.name,
                role=m.role,
                model=m.model,
                state=m.state,
                owner=m.owner,
                killed=m.killed,
                unread=self.board.unread_count(m.name),
                workspace_mode=m.workspace_mode,
                workspace_path=m.workspace_path,
            )
            for m in self.board.members()
        ]


class StandingMemberRunner:
    """Always-on worker loop with fenced lease renewal, kill preemption, and drain.

    Addresses all Jetski fleet ledger findings:
    - Feeds prior checkpoint notes + task body into the worker callback.
    - Cancels in-flight work immediately when killed or when the lease fence is lost.
    - Persists failure count on the task so 3-failure auto-block survives restarts.
    - Rejects empty final answers so failed runs never falsely settle as DONE.
    - Drains in-flight work back to READY cleanly on cancellation/shutdown.
    """

    def __init__(
        self,
        board: MemoryBoardStore,
        member_name: str,
        worker_fn: TaskWorkerFn,
        *,
        labels: list[str] | None = None,
        match_all_labels: bool = False,
        lease_ttl_s: float = DEFAULT_LEASE_TTL_S,
        idle_wait_s: float = 5.0,
        session_url: str = "",
    ) -> None:
        self.board = board
        self.member_name = member_name
        self.worker_fn = worker_fn
        self.labels = list(labels or [])
        self.match_all_labels = match_all_labels
        self.lease_ttl_s = lease_ttl_s
        self.idle_wait_s = idle_wait_s
        self.session_url = session_url
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    def _build_prompt(self, task: BoardTask) -> str:
        if not task.notes:
            return task.body
        history = "\n".join(f"- {n}" for n in task.notes)
        return f"{task.body}\n\n[Prior handoff notes]\n{history}"

    async def run_once(self) -> BoardTask | None:
        """Attempt to claim and execute one task; return None if none ready."""
        if self.board.is_killed(self.member_name):
            raise MemberKilledError(f"member {self.member_name!r} was killed")
        try:
            task = self.board.claim_task(
                self.member_name,
                labels=self.labels,
                ttl_s=self.lease_ttl_s,
                session_url=self.session_url,
                match_all_labels=self.match_all_labels,
            )
        except TaskNotReadyError:
            return None

        fence = task.fence
        member = self.board.get_member(self.member_name)
        member.state = MemberState.WORKING
        prompt = self._build_prompt(task)
        work_task = asyncio.create_task(self.worker_fn(task, prompt))
        renew_interval = max(0.05, self.lease_ttl_s / 3.0)
        kill_ev = self.board.kill_event(self.member_name)

        async def _watchdog() -> None:
            while not work_task.done():
                kill_wait = asyncio.create_task(kill_ev.wait())
                sleep_wait = asyncio.create_task(asyncio.sleep(renew_interval))
                done, pending = await asyncio.wait(
                    {kill_wait, sleep_wait}, return_when=asyncio.FIRST_COMPLETED
                )
                for p in pending:
                    p.cancel()
                if kill_ev.is_set() or self.board.is_killed(self.member_name):
                    work_task.cancel()
                    return
                if not work_task.done():
                    try:
                        self.board.renew_lease(
                            task.task_id,
                            self.member_name,
                            fence,
                            ttl_s=self.lease_ttl_s,
                        )
                    except (FenceLostError, MemberKilledError):
                        work_task.cancel()
                        return

        watchdog = asyncio.create_task(_watchdog())
        try:
            output = await work_task
            if not isinstance(output, str) or not output.strip():
                raise EmptyFinalAnswerError(
                    f"worker {self.member_name!r} produced empty final answer"
                )
            self.board.complete_task(task.task_id, self.member_name, fence, output)
            return self.board.get_task(task.task_id)
        except asyncio.CancelledError:
            if not self.board.is_killed(self.member_name):
                try:
                    self.board.release_task(
                        task.task_id,
                        self.member_name,
                        fence,
                        reason="member shutting down",
                        count_failure=False,
                    )
                except (FenceLostError, MemberKilledError):
                    pass
            raise
        except (FenceLostError, MemberKilledError):
            raise
        except Exception as exc:
            try:
                self.board.checkpoint_note(
                    task.task_id,
                    self.member_name,
                    fence,
                    f"failure: {exc}",
                    ttl_s=self.lease_ttl_s,
                )
                self.board.release_task(
                    task.task_id,
                    self.member_name,
                    fence,
                    reason=str(exc),
                    count_failure=True,
                )
            except (FenceLostError, MemberKilledError):
                pass
            return self.board.get_task(task.task_id)
        finally:
            watchdog.cancel()
            try:
                await watchdog
            except asyncio.CancelledError:
                pass
            if not member.killed:
                member.state = MemberState.WAITING

    async def run_forever(self) -> None:
        """Run until ``stop()`` is called or this member is permanently killed."""
        while not self._stop.is_set():
            if self.board.is_killed(self.member_name):
                raise MemberKilledError(f"member {self.member_name!r} was killed")
            ran = await self.run_once()
            if ran is not None:
                continue
            await self.board.wait_task_ready(
                labels=self.labels,
                match_all_labels=self.match_all_labels,
                timeout_s=self.idle_wait_s,
            )
