"""BoardSyncPlugin: controller-level boardLagNudge slip and ParkGuardStopHook."""

from __future__ import annotations

from typing import Any

from kohakuterrarium.modules.plugin.base import BasePlugin, PluginContext
from kt_jetski_orchestration.board import MemoryBoardStore
from kt_jetski_orchestration.models import TaskState

BOARD_LAG_SLIP_KEY = "board_lag_nudge"
BOARD_LAG_NUDGE_TEXT = (
    "[board] new messages call on you; call board_read before ending your turn."
)


class BoardSyncPlugin(BasePlugin):
    """Wires Jetski's ``HeadHook`` (lag nudge) and ``ParkGuardStopHook`` into a KT agent."""

    name = "board_sync"
    priority = 20

    def __init__(
        self,
        board: MemoryBoardStore,
        member_name: str,
        *,
        is_coordinator: bool = False,
    ) -> None:
        super().__init__()
        self.board = board
        self.member_name = member_name
        self.is_coordinator = is_coordinator
        self._context: PluginContext | None = None
        self._last_slip_id: str = ""

    async def on_load(self, context: PluginContext) -> None:
        self._context = context

    async def pre_llm_call(
        self, messages: list[dict], **kwargs: Any
    ) -> list[dict] | None:
        """Inject or withdraw the ``boardLagNudge`` slip based on unread board messages."""
        ctx = self._context
        if ctx is None:
            return None
        unread = self.board.unread_count(self.member_name)
        if unread > 0:
            self._last_slip_id = ctx.add_slip(
                f"{BOARD_LAG_NUDGE_TEXT} ({unread} unread)",
                key=BOARD_LAG_SLIP_KEY,
                meta={"unread": unread, "member": self.member_name},
            )
        elif self._last_slip_id:
            ctx.withdraw_slip(self._last_slip_id)
            self._last_slip_id = ""
        return None

    def park_guard_reason(self) -> str | None:
        """Return a non-empty reason if this member must not park yet."""
        unread = self.board.unread_count(self.member_name)
        if unread > 0:
            return f"{unread} unread board message(s) pending for {self.member_name!r}"
        if self.is_coordinator:
            active_tasks = [
                t
                for t in self.board.list_tasks()
                if t.state in (TaskState.READY, TaskState.CLAIMED)
            ]
            if active_tasks:
                return (
                    f"coordinator cannot park while {len(active_tasks)} board task(s) "
                    "are still ready or claimed"
                )
        return None

    def contribute_termination_check(self):
        """Return a termination checker that vetoes parking while board work remains."""

        def _check(_state: Any) -> bool:
            return self.park_guard_reason() is None

        return _check


def clone_agent_history(source_agent: Any, target_agent: Any) -> int:
    """Clone conversation history from ``source_agent`` into ``target_agent`` for ``fork_from``."""
    src_ctrl = getattr(source_agent, "controller", None)
    dst_ctrl = getattr(target_agent, "controller", None)
    if src_ctrl is None or dst_ctrl is None:
        return 0
    src_conv = getattr(src_ctrl, "conversation", None)
    dst_conv = getattr(dst_ctrl, "conversation", None)
    if (
        src_conv is not None
        and dst_conv is not None
        and callable(getattr(src_conv, "to_messages", None))
        and callable(getattr(dst_conv, "append", None))
    ):
        raw_msgs = [
            m
            for m in src_conv.to_messages()
            if isinstance(m, dict) and m.get("role") != "system"
        ]
        if callable(getattr(dst_conv, "clear", None)):
            dst_conv.clear(keep_system=True)
        for msg in raw_msgs:
            role = str(msg.get("role", "user"))
            content = msg.get("content", "")
            extras: dict[str, Any] = {}
            if role == "tool" and msg.get("tool_call_id"):
                extras["tool_call_id"] = msg["tool_call_id"]
                if msg.get("name"):
                    extras["name"] = msg["name"]
            elif role == "assistant" and msg.get("tool_calls"):
                extras["tool_calls"] = msg["tool_calls"]
            dst_conv.append(role, content, **extras)
        return len(raw_msgs)
    src_msgs = getattr(src_ctrl, "messages", None)
    dst_msgs = getattr(dst_ctrl, "messages", None)
    if not isinstance(src_msgs, list) or not isinstance(dst_msgs, list):
        return 0
    copied = [dict(m) if isinstance(m, dict) else m for m in src_msgs]
    dst_msgs[:] = copied
    return len(copied)
