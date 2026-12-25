# kt-jetski-orchestration

Standalone installable KohakuTerrarium package (`kohaku.yaml`) delivering the full Jetski + Agent-as-Server + Private A2A + UCP/AP2 orchestration stack without modifying KohakuTerrarium core.

## Install

```bash
kt install https://github.com/rpmred/kt-jetski-orchestration.git
# or in Python:
pip install git+https://github.com/rpmred/kt-jetski-orchestration.git
```

## Included Capabilities
- **Shared Swarm Board**: `MemoryBoardStore`, durable `FileBoardStore` (`board.jsonl` + `0600`), remote `AbbBoardStore`, `@mention` wakeups, rate limits, fenced task leases, checkpoint handoffs, witness-verified fact graph, 1-use fleet invites.
- **Swarm & Fleet**: `SwarmManager` (sharding, model switching, ownership ACL, non-cascading kill), `StandingMemberRunner`, and 6 agent `BaseTool`s (`orchestration_tools`).
- **Isolation, Battle Mode & Gates**: `WorktreeManager`, `BattleRunner`, `PlanExecutor`, `WitnessGateEngine`, `RollbackToolRegistry`, `OrchestratorCheckpoint`.
- **Protocols & Governance**: Dual-plane Agent-as-Server (`/.well-known/agent-card.json` JWS), Private A2A (`/a2a/extended-card`), UCP/AP2 (`/.well-known/ucp-config.json` + `UcpCheckoutOrchestrator`), `PolicyGuardianPlugin` + `make_llm_judge`, `BoardSyncPlugin`, `AdminControls`, and FastAPI `api_routes.py`.
