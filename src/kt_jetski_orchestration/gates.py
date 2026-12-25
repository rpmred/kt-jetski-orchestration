"""Plan-execute state machine and dual-gate independent witness verification."""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from kt_jetski_orchestration.models import OwnershipError


class PlanMode(str, Enum):
    ON = "PLAN_MODE_ON"
    OFF = "PLAN_MODE_OFF"


class PlanState(str, Enum):
    IDLE = "idle"
    PLANNING = "planning"
    EXECUTING = "executing"
    BLOCKED = "blocked"
    WAITING_FOR_SUBAGENT = "STATE_WAITING_FOR_SUBAGENT"


class ReviewVerdict(str, Enum):
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    PENDING = "PENDING"


@dataclass(frozen=True)
class GateDecision:
    allowed: bool
    reason: str = ""


@dataclass(frozen=True)
class HandoffStep:
    to: str
    reason: str
    context: dict[str, Any] = field(default_factory=dict)
    at: float = field(default_factory=time.time)


@dataclass(frozen=True)
class HandbackStep:
    sender: str
    result: str
    at: float = field(default_factory=time.time)


@dataclass(frozen=True)
class ReviewStep:
    reviewer: str
    verdict: ReviewVerdict
    notes: str = ""
    tree_hash: str = ""
    at: float = field(default_factory=time.time)


GateHook = Callable[[dict[str, Any]], GateDecision]


class PlanExecutor:
    """Plan-execute state machine with gate hooks, handoffs, and reviews."""

    def __init__(self, *, gate: GateHook | None = None) -> None:
        self.mode: PlanMode = PlanMode.OFF
        self.state: PlanState = PlanState.IDLE
        self.plan: dict[str, Any] = {}
        self.gate: GateHook = gate or (lambda _plan: GateDecision(True, "allow"))
        self.handoffs: list[HandoffStep] = []
        self.handbacks: list[HandbackStep] = []
        self.reviews: list[ReviewStep] = []

    def enter_plan_mode(self, plan: dict[str, Any]) -> None:
        self.mode = PlanMode.ON
        self.state = PlanState.PLANNING
        self.plan = dict(plan)

    def exit_plan_mode(self) -> GateDecision:
        decision = self.gate(self.plan)
        if decision.allowed:
            self.mode = PlanMode.OFF
            self.state = PlanState.EXECUTING
        else:
            self.state = PlanState.BLOCKED
        return decision

    def handoff(
        self, to: str, reason: str, context: dict[str, Any] | None = None
    ) -> HandoffStep:
        step = HandoffStep(to=to, reason=reason, context=dict(context or {}))
        self.handoffs.append(step)
        self.state = PlanState.WAITING_FOR_SUBAGENT
        return step

    def handback(self, sender: str, result: str) -> HandbackStep:
        step = HandbackStep(sender=sender, result=result)
        self.handbacks.append(step)
        self.state = PlanState.EXECUTING
        return step

    def review(
        self,
        reviewer: str,
        verdict: ReviewVerdict | str,
        notes: str = "",
        *,
        tree_hash: str = "",
    ) -> ReviewStep:
        parsed = (
            verdict if isinstance(verdict, ReviewVerdict) else ReviewVerdict(verdict)
        )
        step = ReviewStep(
            reviewer=reviewer, verdict=parsed, notes=notes, tree_hash=tree_hash
        )
        self.reviews.append(step)
        return step


@dataclass(frozen=True)
class GateAttestation:
    """Cryptographically hashed evidence record from a Gate 1 verification check."""

    name: str
    passed: bool
    exit_code: int
    output: str
    digest_sha256: str
    tree_hash: str
    at: float = field(default_factory=time.time)


@dataclass(frozen=True)
class DualGateResult:
    """Combined outcome of Gate 1 (automated checks) + Gate 2 (independent witnesses)."""

    passed: bool
    tree_hash: str
    gate1_attestations: tuple[GateAttestation, ...]
    gate2_reviews: tuple[ReviewStep, ...]
    blocking_reasons: tuple[str, ...] = ()


CheckFn = Callable[[], Awaitable[tuple[bool, int, str]]]


class WitnessGateEngine:
    """Enforces Jetski's dual-gate milestone contract on one exact tree hash.

    - **Gate 1 (Verification)**: executes declarative checks (shell commands or
      async callables) and records SHA-256 attestations bound to ``tree_hash``.
    - **Gate 2 (Witness/Auditor)**: collects independent reviews from actors who
      did NOT author the work (``reviewer != author``), also bound to the exact
      same ``tree_hash``. Any tree drift invalidates prior attestations/reviews.
    """

    def __init__(self, *, author: str, min_witnesses: int = 1) -> None:
        self.author = author
        self.min_witnesses = max(1, min_witnesses)
        self._attestations: list[GateAttestation] = []
        self._reviews: list[ReviewStep] = []

    async def run_check(
        self, name: str, check_fn: CheckFn, *, tree_hash: str
    ) -> GateAttestation:
        """Execute an async verification check and record its attestation."""
        passed, exit_code, output = await check_fn()
        digest = hashlib.sha256(
            f"{name}|{tree_hash}|{exit_code}|{output}".encode("utf-8")
        ).hexdigest()
        att = GateAttestation(
            name=name,
            passed=passed,
            exit_code=exit_code,
            output=output,
            digest_sha256=digest,
            tree_hash=tree_hash,
        )
        self._attestations.append(att)
        return att

    async def run_command_check(
        self,
        name: str,
        command: list[str],
        *,
        cwd: str,
        tree_hash: str,
        timeout_s: float = 120.0,
    ) -> GateAttestation:
        """Execute a real subprocess verification command for Gate 1."""

        async def _exec() -> tuple[bool, int, str]:
            proc = await asyncio.create_subprocess_exec(
                *command,
                cwd=cwd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            try:
                stdout_b, _ = await asyncio.wait_for(
                    proc.communicate(), timeout=timeout_s
                )
            except asyncio.TimeoutError:
                proc.kill()
                await proc.communicate()
                return False, -1, f"command timed out after {timeout_s}s"
            rc = proc.returncode if proc.returncode is not None else -1
            return rc == 0, rc, stdout_b.decode("utf-8", errors="replace")

        return await self.run_check(name, _exec, tree_hash=tree_hash)

    def record_witness_review(
        self,
        reviewer: str,
        verdict: ReviewVerdict | str,
        *,
        tree_hash: str,
        notes: str = "",
    ) -> ReviewStep:
        """Record an independent witness review; author cannot certify own work."""
        if reviewer == self.author:
            raise OwnershipError(
                f"author {reviewer!r} cannot act as independent witness for own work"
            )
        parsed = (
            verdict if isinstance(verdict, ReviewVerdict) else ReviewVerdict(verdict)
        )
        step = ReviewStep(
            reviewer=reviewer, verdict=parsed, notes=notes, tree_hash=tree_hash
        )
        self._reviews.append(step)
        return step

    def evaluate(
        self, current_tree_hash: str, *, required_checks: list[str] | None = None
    ) -> DualGateResult:
        """Verify Gate 1 and Gate 2 both passed on ``current_tree_hash``."""
        matching_g1 = [
            a for a in self._attestations if a.tree_hash == current_tree_hash
        ]
        matching_g2 = [r for r in self._reviews if r.tree_hash == current_tree_hash]
        reasons: list[str] = []

        if not matching_g1:
            reasons.append("Gate 1 has no attestations for current tree hash")
        else:
            latest_by_name: dict[str, GateAttestation] = {}
            for att in matching_g1:
                latest_by_name[att.name] = att
            for req in required_checks or []:
                if req not in latest_by_name:
                    reasons.append(f"Gate 1 missing required check {req!r}")
            for att in latest_by_name.values():
                if not att.passed:
                    reasons.append(
                        f"Gate 1 check {att.name!r} failed (exit={att.exit_code})"
                    )

        latest_by_reviewer: dict[str, ReviewStep] = {}
        for rev in matching_g2:
            latest_by_reviewer[rev.reviewer] = rev
        rejected = [
            r
            for r in latest_by_reviewer.values()
            if r.verdict == ReviewVerdict.REJECTED
        ]
        approved = [
            r
            for r in latest_by_reviewer.values()
            if r.verdict == ReviewVerdict.APPROVED
        ]
        if rejected:
            reasons.append(
                f"Gate 2 rejected by {', '.join(r.reviewer for r in rejected)}"
            )
        if len(approved) < self.min_witnesses:
            reasons.append(
                f"Gate 2 requires {self.min_witnesses} independent witness approvals, "
                f"got {len(approved)}"
            )

        return DualGateResult(
            passed=not reasons,
            tree_hash=current_tree_hash,
            gate1_attestations=tuple(matching_g1),
            gate2_reviews=tuple(matching_g2),
            blocking_reasons=tuple(reasons),
        )
