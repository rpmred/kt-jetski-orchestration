"""End-to-end smoke test for standalone kt-jetski-orchestration package."""

from fastapi import FastAPI
from fastapi.testclient import TestClient

from kt_jetski_orchestration import (
    AdminControls,
    MemoryBoardStore,
    SwarmManager,
    UcpCheckoutOrchestrator,
    WitnessGateEngine,
    ReviewVerdict,
    verify_signed_card,
)
from kt_jetski_orchestration.api_routes import router, well_known_router
from kt_jetski_orchestration.plugins.policy_guardian import PolicyGuardianPlugin


async def test_standalone_package_end_to_end():
    board = MemoryBoardStore("pkg-smoke")
    swarm = SwarmManager(board, admin=AdminControls())
    workers = await swarm.add_worker("coordinator", "w1", "audit")
    assert workers[0].name == "w1"

    ucp = UcpCheckoutOrchestrator(board)
    s = ucp.open_checkout("w1", idempotency_key="ord-1", items=[{"sku": "A"}], total_cents=100)
    gate = WitnessGateEngine(author="w1", min_witnesses=1)
    await gate.run_check("c1", _ok, tree_hash="h1")
    gate.record_witness_review("auditor", ReviewVerdict.APPROVED, tree_hash="h1")
    settled, _ = ucp.settle_ap2_payment(
        "ord-1", actor="w1", fence=s.fence, ap2_authorization_id="ap2-1",
        witness_gate=gate, cart_digest="h1", required_checks=["c1"],
    )
    assert settled.settled

    app = FastAPI()
    app.state.orchestration_card_secret = "s"
    app.include_router(router, prefix="/api/orchestration")
    app.include_router(well_known_router)
    client = TestClient(app)
    assert verify_signed_card(client.get("/.well-known/agent-card.json").json(), "s")
    assert "checkout" in client.get("/.well-known/ucp-config.json").json()["capabilities"]
    assert PolicyGuardianPlugin().name == "policy_guardian"


async def _ok():
    return True, 0, "ok"
