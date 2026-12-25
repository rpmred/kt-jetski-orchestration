"""Dual-plane Agent-as-Server, Private A2A Extended Cards, and UCP/AP2 orchestration."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from dataclasses import dataclass, field
from typing import Any

from kt_jetski_orchestration.board import MemoryBoardStore
from kt_jetski_orchestration.gates import (
    DualGateResult,
    WitnessGateEngine,
)
from kt_jetski_orchestration.models import (
    DEFAULT_LEASE_TTL_S,
    BoardTask,
    OrchestrationError,
    OwnershipError,
)


def _canonical_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


@dataclass(frozen=True)
class AgentSkill:
    """Public or private capability advertised on an Agent Card."""

    id: str
    name: str
    description: str
    tags: tuple[str, ...] = ()
    private: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "tags": list(self.tags),
        }


@dataclass(frozen=True)
class AgentCard:
    """Public Agent-as-Server discovery card (``/.well-known/agent-card.json``).

    Enforces opaque execution: never exposes system prompts, internal tools,
    or private swarm skills on the public card.
    """

    name: str
    description: str
    url: str
    version: str = "1.0.0"
    provider: str = "KohakuTerrarium"
    protocols: tuple[str, ...] = ("http+json", "jsonrpc-2.0", "sse")
    security_schemes: tuple[str, ...] = ("bearer", "mtls")
    skills: tuple[AgentSkill, ...] = ()
    supports_extended_card: bool = True
    ucp_manifest_url: str = ""

    def public_payload(self) -> dict[str, Any]:
        """Return strictly public, opaque server metadata (private skills filtered)."""
        data: dict[str, Any] = {
            "name": self.name,
            "description": self.description,
            "url": self.url.rstrip("/"),
            "version": self.version,
            "provider": {"organization": self.provider},
            "capabilities": {
                "streaming": "sse" in self.protocols,
                "pushNotifications": False,
                "stateTransitionHistory": True,
                "authenticatedExtendedCard": self.supports_extended_card,
            },
            "interfaces": list(self.protocols),
            "securitySchemes": list(self.security_schemes),
            "skills": [s.to_dict() for s in self.skills if not s.private],
        }
        if self.ucp_manifest_url:
            data["ucpManifestUrl"] = self.ucp_manifest_url
        return data

    def signed_card(self, signing_secret: str) -> dict[str, Any]:
        """Sign canonicalized public card payload with compact HMAC-SHA256 JWS."""
        payload = self.public_payload()
        header = _b64url(_canonical_json({"alg": "HS256", "typ": "JWS"}))
        body = _b64url(_canonical_json(payload))
        sig_input = f"{header}.{body}".encode("ascii")
        sig = _b64url(
            hmac.new(signing_secret.encode("utf-8"), sig_input, hashlib.sha256).digest()
        )
        return {**payload, "signature": f"{header}.{body}.{sig}"}

    def extended_payload(self, *, private_board_url: str = "") -> dict[str, Any]:
        """Authenticated Extended Card for private peer-to-peer A2A interactions."""
        base = self.public_payload()
        base["skills"] = [s.to_dict() for s in self.skills]
        base["privateA2A"] = {
            "mode": "authenticated_extended_card",
            "boardUrl": private_board_url or self.url.rstrip("/"),
            "opaqueExecution": True,
        }
        return base


def verify_signed_card(card: dict[str, Any], signing_secret: str) -> bool:
    """Verify a JWS-signed ``AgentCard`` payload."""
    sig_str = str(card.get("signature") or "")
    parts = sig_str.split(".")
    if len(parts) != 3:
        return False
    header, body, sig = parts
    expected_sig = _b64url(
        hmac.new(
            signing_secret.encode("utf-8"),
            f"{header}.{body}".encode("ascii"),
            hashlib.sha256,
        ).digest()
    )
    if not hmac.compare_digest(sig, expected_sig):
        return False
    payload_copy = {k: v for k, v in card.items() if k != "signature"}
    return _b64url(_canonical_json(payload_copy)) == body


@dataclass(frozen=True)
class UcpManifest:
    """Universal Commerce Protocol manifest (``/.well-known/ucp-config.json``)."""

    merchant_name: str
    endpoint_url: str
    schema_version: str = "dev.ucp.shopping/1.0"
    capabilities: tuple[str, ...] = (
        "catalog",
        "checkout",
        "order_management",
        "identity_linking",
    )
    extensions: tuple[str, ...] = ("discounts", "fulfillment")
    transports: tuple[str, ...] = ("rest", "mcp", "a2a")
    payment_handlers: tuple[str, ...] = ("ap2",)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema_version,
            "merchant": {"name": self.merchant_name, "merchantOfRecord": True},
            "endpoint": self.endpoint_url.rstrip("/"),
            "capabilities": list(self.capabilities),
            "extensions": list(self.extensions),
            "transports": list(self.transports),
            "paymentHandlers": list(self.payment_handlers),
        }


@dataclass(frozen=True)
class UcpCheckoutSession:
    """Fenced, idempotent UCP checkout session backed by a BoardTask."""

    session_id: str
    task_id: str
    fence: int
    buyer_agent: str
    items: tuple[dict[str, Any], ...]
    total_cents: int
    currency: str = "USD"
    settled: bool = False
    ap2_authorization_id: str = ""
    created_at: float = field(default_factory=time.time)


class UcpCheckoutOrchestrator:
    """Optimizes UCP checkout & AP2 payment settlement over fenced BoardTasks.

    - Every checkout session is backed by a fenced, idempotent ``BoardTask``
      (preventing duplicate charges or stale-worker mutations).
    - AP2 payment settlement is treated as an **irreversible** action gated by
      an independent ``WitnessGateEngine`` (Gate 1 checks + Gate 2 witness).
    """

    def __init__(self, board: MemoryBoardStore) -> None:
        self.board = board
        self._sessions: dict[str, UcpCheckoutSession] = {}

    def open_checkout(
        self,
        buyer_agent: str,
        *,
        idempotency_key: str,
        items: list[dict[str, Any]],
        total_cents: int,
        currency: str = "USD",
        ttl_s: float = DEFAULT_LEASE_TTL_S,
    ) -> UcpCheckoutSession:
        """Create and claim an idempotent, fenced UCP checkout task."""
        if not idempotency_key:
            raise OrchestrationError(
                "UCP checkout requires a non-empty idempotency_key"
            )
        if total_cents < 0:
            raise OrchestrationError("UCP checkout total_cents must be >= 0")
        if idempotency_key in self._sessions:
            return self._sessions[idempotency_key]

        body = json.dumps(
            {
                "protocol": "dev.ucp.shopping",
                "buyer_agent": buyer_agent,
                "items": items,
                "total_cents": total_cents,
                "currency": currency,
            },
            sort_keys=True,
        )
        task: BoardTask = self.board.make_task(
            title=f"ucp:checkout:{idempotency_key}",
            body=body,
            labels=["ucp", "checkout", f"key:{idempotency_key}"],
            idempotency_key=f"ucp-checkout-{idempotency_key}",
        )
        claimed = self.board.claim_task(
            buyer_agent,
            labels=[f"key:{idempotency_key}"],
            ttl_s=ttl_s,
            match_all_labels=True,
        )
        session = UcpCheckoutSession(
            session_id=idempotency_key,
            task_id=task.task_id,
            fence=claimed.fence,
            buyer_agent=buyer_agent,
            items=tuple(items),
            total_cents=total_cents,
            currency=currency,
        )
        self._sessions[idempotency_key] = session
        return session

    def settle_ap2_payment(
        self,
        session_id: str,
        *,
        actor: str,
        fence: int,
        ap2_authorization_id: str,
        witness_gate: WitnessGateEngine,
        cart_digest: str,
        required_checks: list[str] | None = None,
    ) -> tuple[UcpCheckoutSession, DualGateResult]:
        """Settle an irreversible AP2 payment only after dual witness gates pass."""
        session = self._sessions.get(session_id)
        if session is None:
            raise OrchestrationError(f"unknown UCP checkout session {session_id!r}")
        if session.settled:
            raise OrchestrationError(
                f"UCP checkout session {session_id!r} is already settled"
            )
        if not ap2_authorization_id.strip():
            raise OrchestrationError("AP2 settlement requires ap2_authorization_id")
        if actor != session.buyer_agent:
            raise OwnershipError(
                f"actor {actor!r} does not own UCP checkout session {session_id!r}"
            )
        gate_result = witness_gate.evaluate(
            cart_digest, required_checks=required_checks
        )
        if not gate_result.passed:
            raise OrchestrationError(
                "AP2 payment settlement blocked by witness gate: "
                + "; ".join(gate_result.blocking_reasons)
            )
        receipt = json.dumps(
            {
                "session_id": session_id,
                "ap2_authorization_id": ap2_authorization_id,
                "total_cents": session.total_cents,
                "currency": session.currency,
                "cart_digest": cart_digest,
            },
            sort_keys=True,
        )
        self.board.complete_task(session.task_id, actor, fence, receipt)
        settled = UcpCheckoutSession(
            session_id=session.session_id,
            task_id=session.task_id,
            fence=session.fence,
            buyer_agent=session.buyer_agent,
            items=session.items,
            total_cents=session.total_cents,
            currency=session.currency,
            settled=True,
            ap2_authorization_id=ap2_authorization_id,
            created_at=session.created_at,
        )
        self._sessions[session_id] = settled
        return settled, gate_result
