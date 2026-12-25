"""HTTP control plane for Jetski-grade swarm orchestration, boards, leases, and facts."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, Field

from kt_jetski_orchestration import (
    AdminControls,
    AdminOverrideError,
    AgentCard,
    AgentSkill,
    BoardRateLimitError,
    FactVerdict,
    FenceLostError,
    FileBoardStore,
    MemberKilledError,
    MemoryBoardStore,
    OrchestrationError,
    OwnershipError,
    SwarmManager,
    TaskNotReadyError,
    TaskState,
    UcpManifest,
    WorkspaceMode,
)

router = APIRouter()
well_known_router = APIRouter()


class CreateSwarmBody(BaseModel):
    swarm_id: str
    coordinator: str = "coordinator"
    title: str = ""
    directory: str | None = None


class AddWorkerBody(BaseModel):
    actor: str = "coordinator"
    name: str
    brief: str
    role: str = "worker"
    model: str = "inherit"
    workspace: str = "inherit"
    n: int = 1
    tasks: list[str] | None = None
    fork_from: str | None = None


class SwitchModelBody(BaseModel):
    actor: str = "coordinator"
    model: str
    reason: str = ""


class PostMessageBody(BaseModel):
    author: str
    kind: str = "fyi"
    text: str
    channel: str = ""


class CreateTaskBody(BaseModel):
    title: str
    body: str
    labels: list[str] = Field(default_factory=list)
    idempotency_key: str = ""


class ClaimTaskBody(BaseModel):
    actor: str
    labels: list[str] = Field(default_factory=list)
    ttl_s: float = 300.0
    match_all_labels: bool = False


class SettleTaskBody(BaseModel):
    actor: str
    fence: int
    result: str = ""
    reason: str = ""
    ask: str = ""
    note: str = ""
    ttl_s: float = 300.0


class AssertFactBody(BaseModel):
    author: str
    subject: str
    predicate: str
    value: Any
    confidence: float = 1.0
    evidence: str = ""


class VerifyFactBody(BaseModel):
    witness: str
    verdict: str
    notes: str = ""


class InviteBody(BaseModel):
    name: str
    created_by: str = "coordinator"
    ttl_s: float = 86400.0


class RedeemInviteBody(BaseModel):
    code: str
    role: str = "worker"


def _registry(request: Request) -> dict[str, SwarmManager]:
    store = getattr(request.app.state, "orchestration_swarms", None)
    if store is None:
        store = {}
        request.app.state.orchestration_swarms = store
    return store


def _get_swarm(request: Request, swarm_id: str) -> SwarmManager:
    swarm = _registry(request).get(swarm_id)
    if swarm is None:
        raise HTTPException(status_code=404, detail=f"unknown swarm {swarm_id!r}")
    return swarm


def _http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, (OwnershipError, AdminOverrideError, MemberKilledError)):
        return HTTPException(status_code=403, detail=str(exc))
    if isinstance(exc, BoardRateLimitError):
        return HTTPException(status_code=429, detail=str(exc))
    if isinstance(exc, FenceLostError):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, TaskNotReadyError):
        return HTTPException(status_code=404, detail=str(exc))
    return HTTPException(status_code=400, detail=str(exc))


@router.get("/swarms")
async def list_swarms(request: Request) -> dict[str, Any]:
    reg = _registry(request)
    return {
        "swarms": [
            {
                "swarm_id": sid,
                "title": s.board.title,
                "coordinator": s.coordinator,
                "members": len(s.board.members()),
            }
            for sid, s in reg.items()
        ]
    }


@router.post("/swarms")
async def create_swarm(request: Request, body: CreateSwarmBody) -> dict[str, Any]:
    reg = _registry(request)
    if body.swarm_id in reg:
        raise HTTPException(
            status_code=409, detail=f"swarm {body.swarm_id!r} already exists"
        )
    board: MemoryBoardStore = (
        FileBoardStore(body.directory, swarm_id=body.swarm_id)
        if body.directory
        else MemoryBoardStore(swarm_id=body.swarm_id)
    )
    admin = getattr(request.app.state, "orchestration_admin", None) or AdminControls()
    swarm = SwarmManager(board, coordinator=body.coordinator, admin=admin)
    if body.title:
        swarm.set_title(body.coordinator, body.title)
    reg[body.swarm_id] = swarm
    return {
        "swarm_id": body.swarm_id,
        "coordinator": swarm.coordinator,
        "title": swarm.board.title,
    }


@router.get("/swarms/{swarm_id}/status")
async def swarm_status(request: Request, swarm_id: str) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    return {
        "swarm_id": swarm_id,
        "title": swarm.board.title,
        "coordinator": swarm.coordinator,
        "members": [
            {
                "name": e.name,
                "role": e.role,
                "model": e.model,
                "state": e.state.value,
                "owner": e.owner,
                "killed": e.killed,
                "unread": e.unread,
                "workspace_mode": e.workspace_mode.value,
            }
            for e in swarm.status()
        ],
    }


@router.post("/swarms/{swarm_id}/workers")
async def add_worker(
    request: Request, swarm_id: str, body: AddWorkerBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        added = await swarm.add_worker(
            body.actor,
            body.name,
            body.brief,
            role=body.role,
            model=body.model,
            workspace=WorkspaceMode(body.workspace),
            n=body.n,
            tasks=body.tasks,
            fork_from=body.fork_from,
        )
        return {"added": [m.to_dict() for m in added]}
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/workers/{name}/model")
async def switch_worker_model(
    request: Request, swarm_id: str, name: str, body: SwitchModelBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        updated = await swarm.switch_model(
            body.actor, name, body.model, reason=body.reason
        )
        return {"updated": [m.to_dict() for m in updated]}
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.delete("/swarms/{swarm_id}/workers/{name}")
async def kill_worker(
    request: Request, swarm_id: str, name: str, actor: str = "coordinator"
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        killed = await swarm.kill_worker(actor, name)
        return {"killed": killed.to_dict()}
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/messages")
async def post_message(
    request: Request, swarm_id: str, body: PostMessageBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        msg = swarm.board.post(body.author, body.kind, body.text, channel=body.channel)
        return msg.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.get("/swarms/{swarm_id}/messages")
async def read_messages(
    request: Request,
    swarm_id: str,
    member: str,
    advance: bool = True,
    since: int | None = None,
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        msgs = swarm.board.read(member, advance=advance, since=since)
        return {"messages": [m.to_dict() for m in msgs]}
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/tasks")
async def create_task(
    request: Request, swarm_id: str, body: CreateTaskBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    task = swarm.board.make_task(
        body.title,
        body.body,
        labels=body.labels,
        idempotency_key=body.idempotency_key,
    )
    return task.to_dict()


@router.get("/swarms/{swarm_id}/tasks")
async def list_tasks(
    request: Request, swarm_id: str, state: str | None = None
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        parsed = TaskState(state) if state else None
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"tasks": [t.to_dict() for t in swarm.board.list_tasks(state=parsed)]}


@router.post("/swarms/{swarm_id}/tasks/claim")
async def claim_task(
    request: Request, swarm_id: str, body: ClaimTaskBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        task = swarm.board.claim_task(
            body.actor,
            labels=body.labels,
            ttl_s=body.ttl_s,
            match_all_labels=body.match_all_labels,
        )
        return task.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/tasks/{task_id}/complete")
async def complete_task(
    request: Request, swarm_id: str, task_id: str, body: SettleTaskBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        task = swarm.board.complete_task(task_id, body.actor, body.fence, body.result)
        return task.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/tasks/{task_id}/release")
async def release_task(
    request: Request, swarm_id: str, task_id: str, body: SettleTaskBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        task = swarm.board.release_task(
            task_id, body.actor, body.fence, reason=body.reason
        )
        return task.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/tasks/{task_id}/block")
async def block_task(
    request: Request, swarm_id: str, task_id: str, body: SettleTaskBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        task = swarm.board.block_task(task_id, body.actor, body.fence, ask=body.ask)
        return task.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/facts")
async def assert_fact(
    request: Request, swarm_id: str, body: AssertFactBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        fact = swarm.board.assert_fact(
            body.author,
            body.subject,
            body.predicate,
            body.value,
            confidence=body.confidence,
            evidence=body.evidence,
        )
        return fact.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/facts/{fact_id}/verify")
async def verify_fact(
    request: Request, swarm_id: str, fact_id: str, body: VerifyFactBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        fact = swarm.board.verify_fact(
            fact_id, body.witness, FactVerdict(body.verdict), notes=body.notes
        )
        return fact.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.get("/swarms/{swarm_id}/facts")
async def query_facts(
    request: Request,
    swarm_id: str,
    subject: str | None = None,
    predicate: str | None = None,
    verified_only: bool = False,
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    facts = swarm.board.query_facts(
        subject=subject, predicate=predicate, verified_only=verified_only
    )
    return {"facts": [f.to_dict() for f in facts]}


@router.post("/swarms/{swarm_id}/invites")
async def create_invite(
    request: Request, swarm_id: str, body: InviteBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        invite = swarm.board.create_invite(
            body.name, created_by=body.created_by, ttl_s=body.ttl_s
        )
        return invite.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


@router.post("/swarms/{swarm_id}/invites/redeem")
async def redeem_invite(
    request: Request, swarm_id: str, body: RedeemInviteBody
) -> dict[str, Any]:
    swarm = _get_swarm(request, swarm_id)
    try:
        member = swarm.board.redeem_invite(body.code, role=body.role)
        return member.to_dict()
    except (OrchestrationError, ValueError) as exc:
        raise _http_error(exc) from exc


def _default_agent_card(request: Request) -> AgentCard:
    configured = getattr(request.app.state, "orchestration_agent_card", None)
    if isinstance(configured, AgentCard):
        return configured
    base = str(request.base_url).rstrip("/")
    return AgentCard(
        name="KohakuTerrarium Orchestrator",
        description="Multi-swarm orchestration server with fenced leases and witness gates",
        url=base,
        skills=(
            AgentSkill(
                id="swarm.orchestrate",
                name="Swarm Orchestration",
                description="Public opaque task execution endpoint",
                tags=("swarm", "tasks"),
            ),
            AgentSkill(
                id="swarm.internal.board",
                name="Internal Board Control",
                description="Private peer-to-peer A2A board & lease coordination",
                tags=("a2a", "private"),
                private=True,
            ),
        ),
        ucp_manifest_url=f"{base}/.well-known/ucp-config.json",
    )


@well_known_router.get("/.well-known/agent-card.json")
async def get_agent_card(request: Request) -> dict[str, Any]:
    """Public Agent-as-Server discovery card (opaque execution, private skills hidden)."""
    card = _default_agent_card(request)
    secret = getattr(request.app.state, "orchestration_card_secret", "")
    return card.signed_card(secret) if secret else card.public_payload()


@well_known_router.get("/.well-known/ucp-config.json")
async def get_ucp_config(request: Request) -> dict[str, Any]:
    """Universal Commerce Protocol manifest for agentic commerce capabilities."""
    configured = getattr(request.app.state, "orchestration_ucp_manifest", None)
    if isinstance(configured, UcpManifest):
        return configured.to_dict()
    base = str(request.base_url).rstrip("/")
    return UcpManifest(
        merchant_name="KohakuTerrarium Agent Server",
        endpoint_url=f"{base}/api/orchestration",
    ).to_dict()


@router.get("/a2a/extended-card")
async def get_extended_a2a_card(
    request: Request, authorization: str | None = Header(default=None)
) -> dict[str, Any]:
    """Authenticated Extended Card for private peer-to-peer A2A interactions."""
    expected = getattr(request.app.state, "orchestration_a2a_token", "")
    if not expected:
        raise HTTPException(
            status_code=503, detail="private A2A token not configured on server"
        )
    if authorization != f"Bearer {expected}":
        raise HTTPException(
            status_code=401, detail="invalid or missing private A2A bearer token"
        )
    card = _default_agent_card(request)
    base = str(request.base_url).rstrip("/")
    return card.extended_payload(private_board_url=f"{base}/api/orchestration")
