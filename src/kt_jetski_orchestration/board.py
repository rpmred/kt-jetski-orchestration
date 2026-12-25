"""Shared append-only swarm board with per-member cursors, fenced leases, and facts."""

from __future__ import annotations

import asyncio
import json
import os
import secrets
import time
import uuid
from pathlib import Path
from typing import Any

from kt_jetski_orchestration.models import (
    DEFAULT_LEASE_TTL_S,
    DEFAULT_MAX_TASK_FAILURES,
    DEFAULT_RATE_LIMIT_PER_MIN,
    MAX_CHECKPOINT_NOTE_BYTES,
    BoardFact,
    BoardMember,
    BoardMessage,
    BoardRateLimitError,
    BoardTask,
    FactVerdict,
    FenceLostError,
    MemberInvite,
    MemberKilledError,
    MemberState,
    MessageKind,
    OrchestrationError,
    OwnershipError,
    RateLimiter,
    TaskNotReadyError,
    TaskState,
    extract_mentions,
)
from kohakuterrarium.utils.logging import get_logger

_logger = get_logger(__name__)


class MemoryBoardStore:
    """In-process swarm board implementing append-only log, fenced leases, and facts."""

    def __init__(
        self,
        swarm_id: str = "default",
        *,
        rate_limit_per_min: int = DEFAULT_RATE_LIMIT_PER_MIN,
    ) -> None:
        self.swarm_id = swarm_id
        self._coordinator: str = ""
        self._title: str = ""
        self._members: dict[str, BoardMember] = {}
        self._messages: list[BoardMessage] = []
        self._tasks: dict[str, BoardTask] = {}
        self._task_order: list[str] = []
        self._facts: dict[str, BoardFact] = {}
        self._invites: dict[str, MemberInvite] = {}
        self._idempotency: dict[str, str] = {}
        self._rate_limiter = RateLimiter(max_per_window=rate_limit_per_min)
        self._message_event = asyncio.Event()
        self._task_event = asyncio.Event()
        self._member_killed_events: dict[str, asyncio.Event] = {}

    # -- Roster & coordinator --

    @property
    def coordinator(self) -> str:
        return self._coordinator

    @property
    def title(self) -> str:
        return self._title

    def set_title(self, title: str) -> None:
        self._title = title.strip()
        self._persist()

    def set_coordinator(self, name: str) -> None:
        if self._coordinator and self._coordinator != name:
            raise OwnershipError(
                f"swarm {self.swarm_id!r} already has coordinator {self._coordinator!r}"
            )
        self._coordinator = name
        if name not in self._members:
            self._members[name] = BoardMember(
                name=name, role="coordinator", owner=name, state=MemberState.WAITING
            )
        self._persist()

    def add_member(self, member: BoardMember) -> BoardMember:
        if member.name in self._members:
            raise OrchestrationError(
                f"failed to add {member.name!r} to swarm {self.swarm_id!r}: duplicate"
            )
        self._members[member.name] = member
        self._member_killed_events[member.name] = asyncio.Event()
        self._persist()
        return member

    def get_member(self, name: str) -> BoardMember:
        member = self._members.get(name)
        if member is None:
            raise OrchestrationError(f"unknown swarm member {name!r}")
        return member

    def roster(self) -> list[str]:
        return list(self._members.keys())

    def members(self) -> list[BoardMember]:
        return list(self._members.values())

    def mark_killed(self, name: str) -> None:
        member = self.get_member(name)
        if name == self._coordinator:
            raise OwnershipError("cannot kill the swarm coordinator (last_admin)")
        member.killed = True
        member.state = MemberState.KILLED
        ev = self._member_killed_events.setdefault(name, asyncio.Event())
        ev.set()
        self._persist()

    def is_killed(self, name: str) -> bool:
        member = self._members.get(name)
        return bool(member and member.killed)

    def kill_event(self, name: str) -> asyncio.Event:
        """Return an event set immediately when ``name`` is killed."""
        ev = self._member_killed_events.setdefault(name, asyncio.Event())
        if self.is_killed(name):
            ev.set()
        return ev

    # -- Append-only message board --

    def post(
        self,
        author: str,
        kind: MessageKind | str,
        text: str,
        channel: str = "",
    ) -> BoardMessage:
        member = self.get_member(author)
        if member.killed:
            raise MemberKilledError("you were killed and cannot post to the board")
        try:
            msg_kind = kind if isinstance(kind, MessageKind) else MessageKind(kind)
        except ValueError as exc:
            raise OrchestrationError(f"unknown message kind {kind!r}") from exc
        if not self._rate_limiter.allow(author):
            raise BoardRateLimitError("board rate limit exceeded")
        target_channel = channel.strip() or member.home_channel
        mentions = extract_mentions(text)
        msg = BoardMessage(
            seq=len(self._messages) + 1,
            author=author,
            kind=msg_kind,
            text=text,
            channel=target_channel,
            mentions=mentions,
        )
        self._messages.append(msg)
        self._signal_messages()
        self._persist()
        return msg

    def read(
        self, member_name: str, *, advance: bool = True, since: int | None = None
    ) -> list[BoardMessage]:
        member = self.get_member(member_name)
        cursor = member.read_head if since is None else since
        visible = [m for m in self._messages if m.seq > cursor and member.sees(m)]
        if advance and self._messages:
            member.read_head = self._messages[-1].seq
            self._persist()
        return visible

    def unread_count(self, member_name: str) -> int:
        member = self.get_member(member_name)
        return sum(
            1 for m in self._messages if m.seq > member.read_head and member.sees(m)
        )

    def messages(self) -> list[BoardMessage]:
        return list(self._messages)

    async def wait_for_messages(
        self,
        member_name: str,
        *,
        since: int | None = None,
        mentions_only: bool = True,
        timeout_s: float = 30.0,
    ) -> list[BoardMessage]:
        """Wait until matching messages arrive after ``since`` (or member cursor)."""
        member = self.get_member(member_name)
        cursor = member.read_head if since is None else since
        deadline = time.monotonic() + max(0.0, timeout_s)
        while True:
            if member.killed:
                raise MemberKilledError(f"member {member_name!r} was killed")
            matched = [
                m
                for m in self._messages
                if m.seq > cursor
                and (member.is_mentioned_by(m) if mentions_only else member.sees(m))
            ]
            if matched:
                return matched
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return []
            self._message_event.clear()
            try:
                await asyncio.wait_for(self._message_event.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                return []

    # -- Fenced task leases --

    def make_task(
        self,
        title: str,
        body: str,
        *,
        labels: list[str] | None = None,
        max_failures: int = DEFAULT_MAX_TASK_FAILURES,
        idempotency_key: str = "",
    ) -> BoardTask:
        if idempotency_key and idempotency_key in self._idempotency:
            existing_id = self._idempotency[idempotency_key]
            return self._tasks[existing_id]
        task_id = f"task-{uuid.uuid4().hex[:10]}"
        task = BoardTask(
            task_id=task_id,
            title=title,
            body=body,
            labels=list(labels or []),
            max_failures=max(1, max_failures),
            idempotency_key=idempotency_key,
        )
        self._tasks[task_id] = task
        self._task_order.append(task_id)
        if idempotency_key:
            self._idempotency[idempotency_key] = task_id
        self._signal_tasks()
        self._persist()
        return task

    def get_task(self, task_id: str) -> BoardTask:
        task = self._tasks.get(task_id)
        if task is None:
            raise OrchestrationError(f"unknown task {task_id!r}")
        return task

    def list_tasks(self, *, state: TaskState | None = None) -> list[BoardTask]:
        self.reap_expired_leases()
        tasks = [self._tasks[tid] for tid in self._task_order]
        if state is not None:
            tasks = [t for t in tasks if t.state == state]
        return tasks

    def reap_expired_leases(self, now: float | None = None) -> list[str]:
        """Return expired claimed tasks back to READY so successors can claim them."""
        ts = time.time() if now is None else now
        reaped: list[str] = []
        for task in self._tasks.values():
            if task.state == TaskState.CLAIMED and task.lease_expires_at <= ts:
                task.state = TaskState.READY
                task.lease_owner = ""
                task.lease_expires_at = 0.0
                task.updated_at = ts
                reaped.append(task.task_id)
        if reaped:
            self._signal_tasks()
            self._persist()
        return reaped

    def claim_task(
        self,
        actor: str,
        *,
        labels: list[str] | None = None,
        ttl_s: float = DEFAULT_LEASE_TTL_S,
        session_url: str = "",
        match_all_labels: bool = False,
        now: float | None = None,
    ) -> BoardTask:
        """Atomically claim the oldest READY task matching labels with a new fence."""
        if actor in self._members and self._members[actor].killed:
            raise MemberKilledError(f"member {actor!r} was killed")
        ts = time.time() if now is None else now
        self.reap_expired_leases(now=ts)
        wanted = set(labels or [])
        for tid in self._task_order:
            task = self._tasks[tid]
            if task.state != TaskState.READY:
                continue
            if wanted:
                task_labels = set(task.labels)
                if match_all_labels and not wanted.issubset(task_labels):
                    continue
                if not match_all_labels and not (wanted & task_labels):
                    continue
            task.state = TaskState.CLAIMED
            task.fence += 1
            task.lease_owner = actor
            task.lease_expires_at = ts + max(0.05, ttl_s)
            task.session_url = session_url
            task.updated_at = ts
            self._persist()
            return task
        raise TaskNotReadyError("no ready task matches requested labels")

    def _require_holder(
        self, task_id: str, actor: str, fence: int, now: float | None = None
    ) -> BoardTask:
        ts = time.time() if now is None else now
        self.reap_expired_leases(now=ts)
        if actor in self._members and self._members[actor].killed:
            raise MemberKilledError(f"member {actor!r} was killed")
        task = self.get_task(task_id)
        if (
            task.state != TaskState.CLAIMED
            or task.lease_owner != actor
            or task.fence != fence
        ):
            raise FenceLostError(
                f"fence {fence} for task {task_id!r} is no longer held by {actor!r} "
                f"(current owner={task.lease_owner!r}, fence={task.fence}, state={task.state.value})"
            )
        return task

    def renew_lease(
        self,
        task_id: str,
        actor: str,
        fence: int,
        *,
        ttl_s: float = DEFAULT_LEASE_TTL_S,
        now: float | None = None,
    ) -> BoardTask:
        ts = time.time() if now is None else now
        task = self._require_holder(task_id, actor, fence, now=ts)
        task.lease_expires_at = ts + max(0.05, ttl_s)
        task.updated_at = ts
        self._persist()
        return task

    def checkpoint_note(
        self,
        task_id: str,
        actor: str,
        fence: int,
        note: str,
        *,
        ttl_s: float = DEFAULT_LEASE_TTL_S,
        now: float | None = None,
    ) -> BoardTask:
        """Persist a fenced handoff checkpoint note (<=32KB) and renew the lease."""
        ts = time.time() if now is None else now
        task = self._require_holder(task_id, actor, fence, now=ts)
        encoded = note.encode("utf-8")
        if len(encoded) > MAX_CHECKPOINT_NOTE_BYTES:
            note = encoded[:MAX_CHECKPOINT_NOTE_BYTES].decode("utf-8", errors="ignore")
        task.notes.append(note)
        task.lease_expires_at = ts + max(0.05, ttl_s)
        task.updated_at = ts
        self._persist()
        return task

    def complete_task(
        self,
        task_id: str,
        actor: str,
        fence: int,
        result: str,
        *,
        now: float | None = None,
    ) -> BoardTask:
        ts = time.time() if now is None else now
        task = self._require_holder(task_id, actor, fence, now=ts)
        task.state = TaskState.DONE
        task.result = result
        task.lease_owner = ""
        task.lease_expires_at = 0.0
        task.updated_at = ts
        self._persist()
        return task

    def release_task(
        self,
        task_id: str,
        actor: str,
        fence: int,
        reason: str = "",
        *,
        count_failure: bool = False,
        now: float | None = None,
    ) -> BoardTask:
        """Release a claimed task back to READY, or auto-BLOCK after max_failures."""
        ts = time.time() if now is None else now
        task = self._require_holder(task_id, actor, fence, now=ts)
        if reason:
            task.notes.append(f"[release:{actor}] {reason}")
        if count_failure:
            task.failure_count += 1
        task.lease_owner = ""
        task.lease_expires_at = 0.0
        task.updated_at = ts
        if count_failure and task.failure_count >= task.max_failures:
            task.state = TaskState.BLOCKED
            task.block_ask = (
                f"Task failed {task.failure_count} times; last reason: {reason}"
            )
        else:
            task.state = TaskState.READY
            self._signal_tasks()
        self._persist()
        return task

    def block_task(
        self,
        task_id: str,
        actor: str,
        fence: int,
        ask: str,
        *,
        now: float | None = None,
    ) -> BoardTask:
        ts = time.time() if now is None else now
        task = self._require_holder(task_id, actor, fence, now=ts)
        task.state = TaskState.BLOCKED
        task.block_ask = ask
        task.lease_owner = ""
        task.lease_expires_at = 0.0
        task.updated_at = ts
        self._persist()
        return task

    def unblock_task(
        self, task_id: str, resolution: str = "", *, reset_failures: bool = True
    ) -> BoardTask:
        """Return a BLOCKED task to READY with the lead's resolution note."""
        task = self.get_task(task_id)
        if task.state != TaskState.BLOCKED:
            raise OrchestrationError(f"task {task_id!r} is not blocked")
        if resolution:
            task.notes.append(f"[unblock] {resolution}")
        if reset_failures:
            task.failure_count = 0
        task.block_ask = ""
        task.state = TaskState.READY
        task.updated_at = time.time()
        self._signal_tasks()
        self._persist()
        return task

    async def wait_task_ready(
        self,
        *,
        labels: list[str] | None = None,
        match_all_labels: bool = False,
        timeout_s: float = 50.0,
    ) -> bool:
        """Event-driven wait until a matching READY task is available."""
        wanted = set(labels or [])
        deadline = time.monotonic() + max(0.0, timeout_s)
        while True:
            self.reap_expired_leases()
            for tid in self._task_order:
                task = self._tasks[tid]
                if task.state != TaskState.READY:
                    continue
                if not wanted:
                    return True
                task_labels = set(task.labels)
                if match_all_labels and wanted.issubset(task_labels):
                    return True
                if not match_all_labels and (wanted & task_labels):
                    return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self._task_event.clear()
            try:
                await asyncio.wait_for(self._task_event.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                return False

    # -- Shared fact graph with independent witness verification --

    def assert_fact(
        self,
        author: str,
        subject: str,
        predicate: str,
        value: Any,
        *,
        confidence: float = 1.0,
        evidence: str = "",
    ) -> BoardFact:
        if author in self._members and self._members[author].killed:
            raise MemberKilledError(f"member {author!r} was killed")
        fact_id = f"fact-{uuid.uuid4().hex[:10]}"
        fact = BoardFact(
            fact_id=fact_id,
            subject=subject,
            predicate=predicate,
            value=value,
            author=author,
            confidence=confidence,
            evidence=evidence,
        )
        self._facts[fact_id] = fact
        self._persist()
        return fact

    def verify_fact(
        self,
        fact_id: str,
        witness: str,
        verdict: FactVerdict | str,
        notes: str = "",
    ) -> BoardFact:
        """Record an independent witness verdict; author cannot verify own fact."""
        fact = self._facts.get(fact_id)
        if fact is None:
            raise OrchestrationError(f"unknown fact {fact_id!r}")
        if witness == fact.author:
            raise OwnershipError(
                f"witness {witness!r} cannot verify their own fact {fact_id!r}"
            )
        if witness in self._members and self._members[witness].killed:
            raise MemberKilledError(f"witness {witness!r} was killed")
        parsed = verdict if isinstance(verdict, FactVerdict) else FactVerdict(verdict)
        fact.verified_by = witness
        fact.verdict = parsed
        fact.verification_notes = notes
        self._persist()
        return fact

    def query_facts(
        self,
        *,
        subject: str | None = None,
        predicate: str | None = None,
        verified_only: bool = False,
    ) -> list[BoardFact]:
        results: list[BoardFact] = []
        for fact in self._facts.values():
            if subject is not None and fact.subject != subject:
                continue
            if predicate is not None and fact.predicate != predicate:
                continue
            if verified_only and fact.verdict != FactVerdict.VERIFIED:
                continue
            results.append(fact)
        return results

    # -- Standing fleet 1-use invites --

    def create_invite(
        self,
        name: str,
        *,
        created_by: str = "",
        ttl_s: float = 86400.0,
    ) -> MemberInvite:
        creator = created_by or self._coordinator
        if self._coordinator and creator != self._coordinator:
            raise OwnershipError("only the coordinator can mint fleet invites")
        code = secrets.token_urlsafe(24)
        invite = MemberInvite(
            code=code,
            name=name,
            created_by=creator,
            uses_remaining=1,
            expires_at=time.time() + max(1.0, ttl_s),
        )
        self._invites[code] = invite
        self._persist()
        return invite

    def redeem_invite(self, code: str, *, role: str = "worker") -> BoardMember:
        invite = self._invites.get(code)
        if invite is None or invite.uses_remaining <= 0:
            raise OrchestrationError("invalid or already-consumed fleet invite")
        if time.time() > invite.expires_at:
            raise OrchestrationError("fleet invite expired")
        invite.uses_remaining -= 1
        member = BoardMember(
            name=invite.name,
            role=role,
            owner=invite.created_by or self._coordinator or "coordinator",
        )
        self.add_member(member)
        return member

    # -- Internal signaling & persistence hook --

    def _signal_messages(self) -> None:
        self._message_event.set()

    def _signal_tasks(self) -> None:
        self._task_event.set()

    def _persist(self) -> None:
        return None


class FileBoardStore(MemoryBoardStore):
    """Durable board persisted atomically to ``board.jsonl`` and ``state.json``."""

    def __init__(
        self,
        directory: str | Path,
        swarm_id: str = "default",
        *,
        rate_limit_per_min: int = DEFAULT_RATE_LIMIT_PER_MIN,
    ) -> None:
        self._dir = Path(directory)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._log_path = self._dir / "board.jsonl"
        self._state_path = self._dir / "board_state.json"
        super().__init__(swarm_id=swarm_id, rate_limit_per_min=rate_limit_per_min)
        self._persisted_seq = 0
        self._load()

    def _load(self) -> None:
        if self._log_path.exists():
            with self._log_path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        self._messages.append(BoardMessage.from_dict(json.loads(line)))
            self._persisted_seq = len(self._messages)
        if self._state_path.exists():
            data = json.loads(self._state_path.read_text(encoding="utf-8"))
            self.swarm_id = str(data.get("swarm_id", self.swarm_id))
            self._coordinator = str(data.get("coordinator", ""))
            self._title = str(data.get("title", ""))
            for row in data.get("members", []):
                member = BoardMember.from_dict(row)
                self._members[member.name] = member
                ev = asyncio.Event()
                if member.killed:
                    ev.set()
                self._member_killed_events[member.name] = ev
            for row in data.get("tasks", []):
                task = BoardTask.from_dict(row)
                self._tasks[task.task_id] = task
                self._task_order.append(task.task_id)
                if task.idempotency_key:
                    self._idempotency[task.idempotency_key] = task.task_id
            for row in data.get("facts", []):
                fact = BoardFact.from_dict(row)
                self._facts[fact.fact_id] = fact
            for row in data.get("invites", []):
                invite = MemberInvite.from_dict(row)
                self._invites[invite.code] = invite

    def _persist(self) -> None:
        if len(self._messages) > self._persisted_seq:
            with self._log_path.open("a", encoding="utf-8") as handle:
                for msg in self._messages[self._persisted_seq :]:
                    handle.write(
                        json.dumps(msg.to_dict(), separators=(",", ":")) + "\n"
                    )
            self._persisted_seq = len(self._messages)
        payload = {
            "swarm_id": self.swarm_id,
            "coordinator": self._coordinator,
            "title": self._title,
            "members": [m.to_dict() for m in self._members.values()],
            "tasks": [self._tasks[tid].to_dict() for tid in self._task_order],
            "facts": [f.to_dict() for f in self._facts.values()],
            "invites": [i.to_dict() for i in self._invites.values()],
        }
        tmp_path = self._state_path.with_suffix(".json.tmp")
        tmp_path.write_text(
            json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8"
        )
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, self._state_path)
