"""Core domain models, enums, and exceptions for swarm orchestration."""

from __future__ import annotations

import re
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from kohakuterrarium.errors import KTError

DEFAULT_RATE_LIMIT_PER_MIN = 60
DEFAULT_LEASE_TTL_S = 300.0
DEFAULT_MAX_TASK_FAILURES = 3
MAX_CHECKPOINT_NOTE_BYTES = 32 * 1024

_MENTION_RE = re.compile(r"@(#?[A-Za-z0-9][A-Za-z0-9_-]*)")
_WORKER_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,23}$")
RESERVED_MEMBER_NAMES = frozenset({"all", "coordinator"})


class OrchestrationError(KTError):
    """Base error for swarm, board, lease, gate, and governance operations."""


class BoardRateLimitError(OrchestrationError):
    """Raised when an author exceeds the board posting rate limit."""


class MemberKilledError(OrchestrationError):
    """Raised when a permanently killed member attempts an operation."""


class FenceLostError(OrchestrationError):
    """Raised when a stale lease holder uses an invalidated fencing token."""


class TaskNotReadyError(OrchestrationError):
    """Raised when no claimable task matches the requested labels."""


class OwnershipError(OrchestrationError):
    """Raised when a member violates swarm ownership or coordinator rules."""


class AdminOverrideError(OrchestrationError):
    """Raised when an operation is refused by enterprise admin controls."""


class EmptyFinalAnswerError(OrchestrationError):
    """Raised when a worker finishes a run without a truthful final answer."""


class MessageKind(str, Enum):
    """Structured message categories on the shared swarm board."""

    DECISION = "decision"
    FAILURE = "failure"
    REVIEW = "review"
    STUCK = "stuck"
    QUOTA = "quota"
    ERROR = "error"
    FYI = "fyi"
    DONE = "done"


class MemberState(str, Enum):
    """Lifecycle states of a swarm member."""

    WAITING = "waiting"
    WORKING = "working"
    STOPPED = "stopped"
    KILLED = "killed"


class TaskState(str, Enum):
    """Lifecycle states of a leased task on the board."""

    READY = "ready"
    CLAIMED = "claimed"
    BLOCKED = "blocked"
    DONE = "done"
    CANCELLED = "cancelled"


class WorkspaceMode(str, Enum):
    """Workspace isolation mode for a worker or battle arm."""

    INHERIT = "inherit"
    SHARE = "share"
    BRANCH = "branch"


class FactVerdict(str, Enum):
    """Verification verdict for a board fact."""

    UNVERIFIED = "unverified"
    VERIFIED = "verified"
    REFUTED = "refuted"
    DISPUTED = "disputed"


def extract_mentions(text: str) -> tuple[str, ...]:
    """Extract unique ``@target`` tokens from message text in order."""
    seen: set[str] = set()
    ordered: list[str] = []
    for match in _MENTION_RE.finditer(text):
        token = match.group(1)
        if token not in seen:
            seen.add(token)
            ordered.append(token)
    return tuple(ordered)


def validate_worker_name(name: str) -> None:
    """Validate a worker roster name against Jetski naming rules."""
    if not name or name in RESERVED_MEMBER_NAMES or name.startswith("coordinator-"):
        raise OwnershipError(f"member name {name!r} is reserved for coordinators")
    if not _WORKER_NAME_RE.match(name):
        raise ValueError(
            f"invalid worker name {name!r}: must match ^[a-z0-9][a-z0-9_-]{{0,23}}$"
        )


def slugify_channel(name: str) -> str:
    """Normalize a member or channel name to a safe channel slug."""
    cleaned = re.sub(r"[^a-z0-9_-]+", "-", name.strip().lower()).strip("-")
    return cleaned or "main"


class RateLimiter:
    """Per-author sliding-window rate limiter (default 60 posts/minute)."""

    def __init__(
        self, max_per_window: int = DEFAULT_RATE_LIMIT_PER_MIN, window_s: float = 60.0
    ) -> None:
        self.max_per_window = max_per_window
        self.window_s = window_s
        self._hits: dict[str, deque[float]] = {}

    def allow(self, author: str, now: float | None = None) -> bool:
        """Record a hit if under the limit; return False when throttled."""
        if self.max_per_window <= 0:
            return True
        ts = time.monotonic() if now is None else now
        bucket = self._hits.setdefault(author, deque())
        cutoff = ts - self.window_s
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()
        if len(bucket) >= self.max_per_window:
            return False
        bucket.append(ts)
        return True


@dataclass(frozen=True)
class BoardMessage:
    """Immutable append-only message posted to the swarm board."""

    seq: int
    author: str
    kind: MessageKind
    text: str
    channel: str
    mentions: tuple[str, ...] = ()
    at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "author": self.author,
            "kind": self.kind.value,
            "text": self.text,
            "channel": self.channel,
            "mentions": list(self.mentions),
            "at": self.at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BoardMessage:
        return cls(
            seq=int(data["seq"]),
            author=str(data["author"]),
            kind=MessageKind(data["kind"]),
            text=str(data["text"]),
            channel=str(data["channel"]),
            mentions=tuple(data.get("mentions") or ()),
            at=float(data.get("at", 0.0)),
        )


@dataclass
class BoardMember:
    """Roster entry for a swarm coordinator or worker."""

    name: str
    role: str = "worker"
    model: str = "inherit"
    state: MemberState = MemberState.WAITING
    killed: bool = False
    owner: str = "coordinator"
    home_channel: str = ""
    channels: list[str] = field(default_factory=list)
    read_head: int = 0
    workspace_mode: WorkspaceMode = WorkspaceMode.INHERIT
    workspace_path: str = ""
    quota_exhausted: bool = False

    def __post_init__(self) -> None:
        if not self.home_channel:
            self.home_channel = slugify_channel(self.name)
        if not self.channels:
            defaults = [self.home_channel]
            if "main" not in defaults:
                defaults.append("main")
            self.channels = defaults

    def sees(self, message: BoardMessage) -> bool:
        """Return whether ``message`` is visible to this member."""
        if message.author == self.name:
            return False
        if message.channel in self.channels:
            return True
        for mention in message.mentions:
            if mention == "all" or mention == self.name:
                return True
            if mention.startswith("#") and mention[1:] in self.channels:
                return True
            if self.name.startswith(f"{mention}-"):
                return True
        return False

    def is_mentioned_by(self, message: BoardMessage) -> bool:
        """Return whether ``message`` explicitly mentions this member."""
        if message.author == self.name:
            return False
        for mention in message.mentions:
            if mention == "all" or mention == self.name:
                return True
            if mention.startswith("#") and mention[1:] in self.channels:
                return True
            if self.name.startswith(f"{mention}-"):
                return True
        return False

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "role": self.role,
            "model": self.model,
            "state": self.state.value,
            "killed": self.killed,
            "owner": self.owner,
            "home_channel": self.home_channel,
            "channels": list(self.channels),
            "read_head": self.read_head,
            "workspace_mode": self.workspace_mode.value,
            "workspace_path": self.workspace_path,
            "quota_exhausted": self.quota_exhausted,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BoardMember:
        return cls(
            name=str(data["name"]),
            role=str(data.get("role", "worker")),
            model=str(data.get("model", "inherit")),
            state=MemberState(data.get("state", MemberState.WAITING.value)),
            killed=bool(data.get("killed", False)),
            owner=str(data.get("owner", "coordinator")),
            home_channel=str(data.get("home_channel", "")),
            channels=list(data.get("channels") or []),
            read_head=int(data.get("read_head", 0)),
            workspace_mode=WorkspaceMode(
                data.get("workspace_mode", WorkspaceMode.INHERIT.value)
            ),
            workspace_path=str(data.get("workspace_path", "")),
            quota_exhausted=bool(data.get("quota_exhausted", False)),
        )


@dataclass
class BoardTask:
    """Leased unit of work with monotonic fencing token and checkpoint notes."""

    task_id: str
    title: str
    body: str
    labels: list[str] = field(default_factory=list)
    state: TaskState = TaskState.READY
    fence: int = 0
    lease_owner: str = ""
    lease_expires_at: float = 0.0
    session_url: str = ""
    notes: list[str] = field(default_factory=list)
    result: str = ""
    block_ask: str = ""
    failure_count: int = 0
    max_failures: int = DEFAULT_MAX_TASK_FAILURES
    idempotency_key: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "title": self.title,
            "body": self.body,
            "labels": list(self.labels),
            "state": self.state.value,
            "fence": self.fence,
            "lease_owner": self.lease_owner,
            "lease_expires_at": self.lease_expires_at,
            "session_url": self.session_url,
            "notes": list(self.notes),
            "result": self.result,
            "block_ask": self.block_ask,
            "failure_count": self.failure_count,
            "max_failures": self.max_failures,
            "idempotency_key": self.idempotency_key,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BoardTask:
        return cls(
            task_id=str(data["task_id"]),
            title=str(data["title"]),
            body=str(data["body"]),
            labels=list(data.get("labels") or []),
            state=TaskState(data.get("state", TaskState.READY.value)),
            fence=int(data.get("fence", 0)),
            lease_owner=str(data.get("lease_owner", "")),
            lease_expires_at=float(data.get("lease_expires_at", 0.0)),
            session_url=str(data.get("session_url", "")),
            notes=list(data.get("notes") or []),
            result=str(data.get("result", "")),
            block_ask=str(data.get("block_ask", "")),
            failure_count=int(data.get("failure_count", 0)),
            max_failures=int(data.get("max_failures", DEFAULT_MAX_TASK_FAILURES)),
            idempotency_key=str(data.get("idempotency_key", "")),
            created_at=float(data.get("created_at", 0.0)),
            updated_at=float(data.get("updated_at", 0.0)),
        )


@dataclass
class BoardFact:
    """Structured fact in the shared target model with independent witness state."""

    fact_id: str
    subject: str
    predicate: str
    value: Any
    author: str
    confidence: float = 1.0
    evidence: str = ""
    verified_by: str = ""
    verdict: FactVerdict = FactVerdict.UNVERIFIED
    verification_notes: str = ""
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {
            "fact_id": self.fact_id,
            "subject": self.subject,
            "predicate": self.predicate,
            "value": self.value,
            "author": self.author,
            "confidence": self.confidence,
            "evidence": self.evidence,
            "verified_by": self.verified_by,
            "verdict": self.verdict.value,
            "verification_notes": self.verification_notes,
            "created_at": self.created_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BoardFact:
        return cls(
            fact_id=str(data["fact_id"]),
            subject=str(data["subject"]),
            predicate=str(data["predicate"]),
            value=data.get("value"),
            author=str(data["author"]),
            confidence=float(data.get("confidence", 1.0)),
            evidence=str(data.get("evidence", "")),
            verified_by=str(data.get("verified_by", "")),
            verdict=FactVerdict(data.get("verdict", FactVerdict.UNVERIFIED.value)),
            verification_notes=str(data.get("verification_notes", "")),
            created_at=float(data.get("created_at", 0.0)),
        )


@dataclass
class MemberInvite:
    """Single-use invite credential for joining a standing fleet member."""

    code: str
    name: str
    created_by: str
    uses_remaining: int = 1
    expires_at: float = 0.0
    created_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "name": self.name,
            "created_by": self.created_by,
            "uses_remaining": self.uses_remaining,
            "expires_at": self.expires_at,
            "created_at": self.created_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> MemberInvite:
        return cls(
            code=str(data["code"]),
            name=str(data["name"]),
            created_by=str(data.get("created_by", "coordinator")),
            uses_remaining=int(data.get("uses_remaining", 1)),
            expires_at=float(data.get("expires_at", 0.0)),
            created_at=float(data.get("created_at", 0.0)),
        )
