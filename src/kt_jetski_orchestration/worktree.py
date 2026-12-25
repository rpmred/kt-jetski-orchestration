"""Git worktree lifecycle management for isolated swarm workers and battle arms."""

from __future__ import annotations

import asyncio
import hashlib
import re
import shutil
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path

from kt_jetski_orchestration.models import (
    OrchestrationError,
    WorkspaceMode,
)
from kohakuterrarium.utils.logging import get_logger

_logger = get_logger(__name__)
_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


class MergeStrategy(str, Enum):
    """Promotion strategy when merging a worktree back to the base repo."""

    SAFE_MERGE = "safe_merge"
    MERGE_WITH_CONFLICTS = "merge_with_conflicts"
    OVERWRITE = "overwrite"
    DISCARD = "discard"


@dataclass(frozen=True)
class WorktreeHandle:
    """Reference to a provisioned workspace or git worktree."""

    name: str
    path: Path
    branch: str
    base_ref: str
    mode: WorkspaceMode
    repo_root: Path
    created_at: float = field(default_factory=time.time)


@dataclass(frozen=True)
class MergeResult:
    """Outcome of promoting a worktree's changes into the base repository."""

    promoted: bool
    strategy: MergeStrategy
    branch: str
    changed_files: tuple[str, ...] = ()
    conflicts: tuple[str, ...] = ()
    detail: str = ""


class WorktreeManager:
    """Creates, diffs, promotes, and cleans up isolated git worktrees."""

    def __init__(
        self,
        repo_root: str | Path,
        *,
        worktrees_dir: str | Path | None = None,
    ) -> None:
        self.repo_root = Path(repo_root).resolve()
        self.worktrees_dir = (
            Path(worktrees_dir).resolve()
            if worktrees_dir is not None
            else self.repo_root / ".kt-worktrees"
        )
        self._handles: dict[str, WorktreeHandle] = {}

    async def _git(self, cwd: Path, *args: str) -> tuple[int, str, str]:
        proc = await asyncio.create_subprocess_exec(
            "git",
            *args,
            cwd=str(cwd),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_b, stderr_b = await proc.communicate()
        return (
            proc.returncode or 0,
            stdout_b.decode("utf-8", errors="replace"),
            stderr_b.decode("utf-8", errors="replace"),
        )

    async def provision(
        self,
        name: str,
        *,
        mode: WorkspaceMode = WorkspaceMode.BRANCH,
        base_ref: str = "HEAD",
    ) -> WorktreeHandle:
        """Provision a workspace according to ``mode`` (inherit, share, branch)."""
        if mode == WorkspaceMode.INHERIT:
            handle = WorktreeHandle(
                name=name,
                path=self.repo_root,
                branch="",
                base_ref=base_ref,
                mode=mode,
                repo_root=self.repo_root,
            )
            self._handles[name] = handle
            return handle

        safe_name = _SAFE_SEGMENT_RE.sub("-", name).strip("-") or "worker"
        self.worktrees_dir.mkdir(parents=True, exist_ok=True)
        target_path = self.worktrees_dir / safe_name
        if target_path.exists():
            raise OrchestrationError(f"worktree path already exists: {target_path}")

        branch = ""
        if mode == WorkspaceMode.BRANCH:
            branch = f"kt-orch/{safe_name}-{int(time.time() * 1000) % 100000}"
            rc, _out, err = await self._git(
                self.repo_root,
                "worktree",
                "add",
                "-b",
                branch,
                str(target_path),
                base_ref,
            )
        else:
            rc, _out, err = await self._git(
                self.repo_root,
                "worktree",
                "add",
                "--detach",
                str(target_path),
                base_ref,
            )
        if rc != 0:
            raise OrchestrationError(
                f"git worktree add failed for {name!r}: {err.strip()}"
            )
        handle = WorktreeHandle(
            name=name,
            path=target_path,
            branch=branch,
            base_ref=base_ref,
            mode=mode,
            repo_root=self.repo_root,
        )
        self._handles[name] = handle
        return handle

    async def tree_hash(self, handle: WorktreeHandle) -> str:
        """Compute a deterministic hash of the worktree's tracked + untracked state."""
        rc, head_out, _ = await self._git(handle.path, "rev-parse", "HEAD")
        head = head_out.strip() if rc == 0 else "no-head"
        _rc2, status_out, _ = await self._git(handle.path, "status", "--porcelain")
        _rc3, diff_out, _ = await self._git(handle.path, "diff", "HEAD")
        _rc4, untracked_out, _ = await self._git(
            handle.path, "ls-files", "--others", "--exclude-standard"
        )

        h = hashlib.sha256()
        h.update(head.encode("utf-8"))
        h.update(b"\0")
        h.update(status_out.encode("utf-8"))
        h.update(b"\0")
        h.update(diff_out.encode("utf-8"))
        for rel in sorted(
            line.strip() for line in untracked_out.splitlines() if line.strip()
        ):
            file_path = handle.path / rel
            if file_path.is_file():
                h.update(b"\0")
                h.update(rel.encode("utf-8"))
                h.update(b"\0")
                h.update(file_path.read_bytes())
        return h.hexdigest()

    async def diff(self, handle: WorktreeHandle) -> str:
        """Return unified diff against ``handle.base_ref``."""
        _rc, out, _err = await self._git(handle.path, "diff", handle.base_ref)
        return out

    async def changed_files(self, handle: WorktreeHandle) -> list[str]:
        """Return files modified or added in the worktree."""
        _rc, out, _ = await self._git(handle.path, "status", "--porcelain")
        files: list[str] = []
        for line in out.splitlines():
            if len(line) >= 4:
                files.append(line[3:].strip())
        _rc2, committed, _ = await self._git(
            handle.path, "diff", "--name-only", handle.base_ref, "HEAD"
        )
        for line in committed.splitlines():
            item = line.strip()
            if item and item not in files:
                files.append(item)
        return files

    async def commit_all(self, handle: WorktreeHandle, message: str) -> bool:
        """Stage and commit dirty files inside an isolated worktree."""
        if handle.mode == WorkspaceMode.INHERIT:
            return False
        _rc, status_out, _ = await self._git(handle.path, "status", "--porcelain")
        if not status_out.strip():
            return False
        await self._git(handle.path, "add", "-A")
        rc, _out, err = await self._git(
            handle.path,
            "-c",
            "user.name=KohakuTerrarium",
            "-c",
            "user.email=orchestrator@kohakuterrarium.local",
            "commit",
            "-m",
            message,
        )
        if rc != 0:
            raise OrchestrationError(f"worktree commit failed: {err.strip()}")
        return True

    async def promote(
        self,
        handle: WorktreeHandle,
        *,
        strategy: MergeStrategy = MergeStrategy.SAFE_MERGE,
    ) -> MergeResult:
        """Promote changes from ``handle`` into ``repo_root``."""
        if strategy == MergeStrategy.DISCARD or handle.mode == WorkspaceMode.INHERIT:
            return MergeResult(
                promoted=False,
                strategy=strategy,
                branch=handle.branch,
                detail="discarded or inherit workspace",
            )
        files = tuple(await self.changed_files(handle))
        await self.commit_all(handle, f"orchestration: promote {handle.name}")
        target_ref = handle.branch
        if not target_ref:
            _rc, head_out, _ = await self._git(handle.path, "rev-parse", "HEAD")
            target_ref = head_out.strip()

        if strategy == MergeStrategy.OVERWRITE:
            rc, _out, err = await self._git(
                self.repo_root, "checkout", target_ref, "--", "."
            )
            if rc != 0:
                return MergeResult(
                    promoted=False,
                    strategy=strategy,
                    branch=target_ref,
                    changed_files=files,
                    detail=err.strip(),
                )
            return MergeResult(
                promoted=True,
                strategy=strategy,
                branch=target_ref,
                changed_files=files,
                detail="overwrote working tree from winner",
            )

        rc, _out, err = await self._git(
            self.repo_root, "merge", "--no-ff", "--no-edit", target_ref
        )
        if rc == 0:
            return MergeResult(
                promoted=True,
                strategy=strategy,
                branch=target_ref,
                changed_files=files,
                detail="merged cleanly",
            )
        _rc_c, conflict_out, _ = await self._git(
            self.repo_root, "diff", "--name-only", "--diff-filter=U"
        )
        conflicts = tuple(
            line.strip() for line in conflict_out.splitlines() if line.strip()
        )
        if strategy == MergeStrategy.SAFE_MERGE:
            await self._git(self.repo_root, "merge", "--abort")
            return MergeResult(
                promoted=False,
                strategy=strategy,
                branch=target_ref,
                changed_files=files,
                conflicts=conflicts,
                detail=f"safe_merge aborted due to conflicts: {err.strip()}",
            )
        return MergeResult(
            promoted=True,
            strategy=strategy,
            branch=target_ref,
            changed_files=files,
            conflicts=conflicts,
            detail="merged with conflict markers preserved",
        )

    async def cleanup(self, name_or_handle: str | WorktreeHandle) -> None:
        """Remove an isolated worktree and its temporary branch."""
        handle = (
            name_or_handle
            if isinstance(name_or_handle, WorktreeHandle)
            else self._handles.get(name_or_handle)
        )
        if handle is None:
            return
        self._handles.pop(handle.name, None)
        if handle.mode == WorkspaceMode.INHERIT:
            return
        await self._git(
            self.repo_root, "worktree", "remove", "--force", str(handle.path)
        )
        if handle.path.exists():
            shutil.rmtree(handle.path, ignore_errors=True)
        if handle.branch:
            await self._git(self.repo_root, "branch", "-D", handle.branch)

    async def cleanup_all(self) -> None:
        for handle in list(self._handles.values()):
            await self.cleanup(handle)

    def get(self, name: str) -> WorktreeHandle | None:
        return self._handles.get(name)

    def list_handles(self) -> list[WorktreeHandle]:
        return list(self._handles.values())
