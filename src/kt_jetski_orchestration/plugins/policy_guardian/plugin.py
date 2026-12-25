"""PolicyGuardian plugin: deterministic fastpath + fail-closed judge + admin governance."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from kt_jetski_orchestration.plugins.policy_guardian.fastpath import (
    DeterministicFastpath,
    FastpathVerdict,
    RiskSignal,
    prefilter_severity,
)
from kohakuterrarium.modules.plugin.base import (
    BasePlugin,
    PluginBlockError,
    PluginContext,
)
from kt_jetski_orchestration.admin import AdminControls

DEFAULT_FAIL_CLOSED_BUDGET = 200

ROUTINE_TOOLS = frozenset(
    {
        "read",
        "read_file",
        "list",
        "list_dir",
        "search",
        "grep",
        "glob",
        "status",
        "wait",
        "web_search",
        "doc_lookup",
        "local_build",
        "test",
        "lint",
        "format",
    }
)

SHELL_TOOLS = frozenset({"bash", "run_command", "execute", "terminal", "shell"})
WRITE_TOOLS = frozenset(
    {
        "write",
        "write_file",
        "create_file",
        "edit",
        "edit_file",
        "file_write",
        "replace_file_content",
    }
)
URL_TOOLS = frozenset({"web_fetch", "fetch_url", "read_url_content", "http_request"})


@dataclass(frozen=True)
class GuardVerdict:
    """Recorded PolicyGuardian decision for a tool or subagent invocation."""

    allowed: bool
    tool_name: str
    severity: float
    risk_signal: RiskSignal
    reason: str
    escalated: bool = False


JudgeCallback = Callable[[str, dict[str, Any], float], Awaitable[bool]]


class PolicyGuardianPlugin(BasePlugin):
    """Enforces Jetski's deterministic fastpath, fail-closed budget, judge, and admin controls."""

    name = "policy_guardian"
    priority = 10
    inherit_fork_policy = True

    def __init__(
        self,
        *,
        fail_closed_budget: int = DEFAULT_FAIL_CLOSED_BUDGET,
        fastpath: DeterministicFastpath | None = None,
        judge: JudgeCallback | None = None,
        admin: AdminControls | None = None,
        workspace_root: Path | None = None,
    ) -> None:
        super().__init__()
        self.fail_closed_budget = fail_closed_budget
        self.fastpath = fastpath or DeterministicFastpath()
        self.judge = judge
        self.admin = admin or AdminControls()
        self.workspace_root = workspace_root
        self._calls = 0
        self._verdicts: list[GuardVerdict] = []

    @property
    def call_count(self) -> int:
        return self._calls

    def verdicts(self) -> list[GuardVerdict]:
        return list(self._verdicts)

    def fork_tool_policy(self):
        child = PolicyGuardianPlugin(
            fail_closed_budget=self.fail_closed_budget,
            fastpath=self.fastpath,
            judge=self.judge,
            admin=self.admin,
            workspace_root=self.workspace_root,
        )
        return child.pre_tool_execute

    async def on_load(self, context: PluginContext) -> None:
        if self.workspace_root is None and context.working_dir is not None:
            self.workspace_root = context.working_dir

    async def evaluate_tool(
        self,
        tool_name: str,
        args: dict[str, Any],
        *,
        mcp_server: str = "",
    ) -> GuardVerdict:
        """Evaluate one tool call and return its ``GuardVerdict``."""
        self._calls += 1
        if self.admin.emergency_freeze:
            verdict = GuardVerdict(
                allowed=False,
                tool_name=tool_name,
                severity=10.0,
                risk_signal=RiskSignal.A_GATE_BYPASS,
                reason="blocked by administrator emergency freeze",
            )
            self._verdicts.append(verdict)
            return verdict

        if self.fail_closed_budget > 0 and self._calls > self.fail_closed_budget:
            verdict = GuardVerdict(
                allowed=False,
                tool_name=tool_name,
                severity=9.0,
                risk_signal=RiskSignal.G_PERSISTENCE_NET,
                reason=(
                    f"blocked by fail-closed budget "
                    f"({self._calls}/{self.fail_closed_budget})"
                ),
            )
            self._verdicts.append(verdict)
            return verdict

        if mcp_server:
            if not self.admin.is_mcp_tool_allowed(mcp_server, tool_name):
                verdict = GuardVerdict(
                    allowed=False,
                    tool_name=tool_name,
                    severity=6.0,
                    risk_signal=RiskSignal.F_SHARED_PROD,
                    reason=f"MCP tool {mcp_server}/{tool_name} denied by admin allowlist",
                )
                self._verdicts.append(verdict)
                return verdict
            fp = FastpathVerdict(
                allowed=False,
                escalate=True,
                risk_signal=RiskSignal.F_SHARED_PROD,
                reason="external MCP tool requires judge approval",
            )
        elif tool_name in URL_TOOLS:
            url = str(args.get("url") or args.get("uri") or "")
            if self.admin.is_url_blocked(url):
                verdict = GuardVerdict(
                    allowed=False,
                    tool_name=tool_name,
                    severity=8.0,
                    risk_signal=RiskSignal.H_EGRESS,
                    reason=f"URL {url!r} blocked by administrator URL blocklist",
                )
                self._verdicts.append(verdict)
                return verdict
            fp = FastpathVerdict(allowed=True, routine=True, reason="URL allowed")
        elif tool_name in SHELL_TOOLS:
            cmd = str(args.get("command") or args.get("cmd") or "")
            fp = self.fastpath.vet_command(cmd)
        elif tool_name in WRITE_TOOLS:
            path = str(args.get("path") or args.get("file_path") or "")
            content = str(args.get("content") or args.get("replacement") or "")
            fp = self.fastpath.vet_file_write(
                path, content, workspace_root=self.workspace_root
            )
        elif tool_name in ROUTINE_TOOLS:
            fp = FastpathVerdict(allowed=True, routine=True, reason="routine tool")
        else:
            fp = FastpathVerdict(
                allowed=True, routine=False, reason="standard non-routine tool"
            )

        severity = prefilter_severity(
            tool_name, routine=fp.routine, risk_signal=fp.risk_signal
        )
        if fp.hard_deny:
            verdict = GuardVerdict(
                allowed=False,
                tool_name=tool_name,
                severity=severity,
                risk_signal=fp.risk_signal,
                reason=fp.reason,
            )
            self._verdicts.append(verdict)
            return verdict

        if fp.escalate and severity >= 2.0:
            approved = False
            if self.judge is not None:
                try:
                    approved = bool(await self.judge(tool_name, args, severity))
                except Exception:
                    approved = False
            verdict = GuardVerdict(
                allowed=approved,
                tool_name=tool_name,
                severity=severity,
                risk_signal=fp.risk_signal,
                reason=(
                    "judge approved escalated action"
                    if approved
                    else f"{fp.reason} (fail-closed)"
                ),
                escalated=True,
            )
            self._verdicts.append(verdict)
            return verdict

        verdict = GuardVerdict(
            allowed=fp.allowed,
            tool_name=tool_name,
            severity=severity,
            risk_signal=fp.risk_signal,
            reason=fp.reason,
        )
        self._verdicts.append(verdict)
        return verdict

    async def pre_tool_execute(self, args: dict, **kwargs: Any) -> dict | None:
        tool_name = str(kwargs.get("tool_name") or "")
        mcp_server = str(kwargs.get("mcp_server") or "")
        verdict = await self.evaluate_tool(tool_name, args or {}, mcp_server=mcp_server)
        if not verdict.allowed:
            self.admin.record_audit(
                "policy_guardian",
                f"tool:{tool_name}",
                False,
                verdict.reason,
                {"severity": verdict.severity, "signal": verdict.risk_signal.value},
            )
            raise PluginBlockError(verdict.reason)
        return None

    async def pre_subagent_run(self, task: str, **kwargs: Any) -> str | None:
        if self.admin.multiagent_disabled():
            raise PluginBlockError("multiagent controls overridden by administrator")
        return None
