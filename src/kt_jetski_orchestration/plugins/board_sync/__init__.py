"""BoardSyncPlugin for controller-level board lag nudges and park-guard hooks."""

from kt_jetski_orchestration.plugins.board_sync.plugin import (
    BOARD_LAG_NUDGE_TEXT,
    BOARD_LAG_SLIP_KEY,
    BoardSyncPlugin,
    clone_agent_history,
)

__all__ = [
    "BOARD_LAG_NUDGE_TEXT",
    "BOARD_LAG_SLIP_KEY",
    "BoardSyncPlugin",
    "clone_agent_history",
]
