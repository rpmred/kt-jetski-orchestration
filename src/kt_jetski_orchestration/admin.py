"""Enterprise admin controls, governance overrides, and model tiering."""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any

from kt_jetski_orchestration.models import AdminOverrideError


class ModelTier(str, Enum):
    """Canonical model tiers matching Jetski modelutils."""

    INHERIT = "inherit"
    FLASH_LITE = "flash_lite"
    FLASH = "flash"
    PRO = "pro"
    UNSPECIFIED = "__unspecified__"


RESERVED_MODEL_TIERS = frozenset(
    {
        ModelTier.INHERIT.value,
        ModelTier.FLASH_LITE.value,
        ModelTier.FLASH.value,
        ModelTier.PRO.value,
    }
)


@dataclass(frozen=True)
class TieredModelConfig:
    """Enterprise-pinned mapping from logical tiers to concrete model IDs."""

    flash_lite: str = ""
    flash: str = ""
    pro: str = ""

    def for_tier(self, tier: ModelTier) -> str:
        if tier == ModelTier.FLASH_LITE:
            return self.flash_lite
        if tier == ModelTier.FLASH:
            return self.flash
        if tier == ModelTier.PRO:
            return self.pro
        return ""

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> TieredModelConfig:
        raw = data or {}
        return cls(
            flash_lite=str(raw.get("flash_lite", "")),
            flash=str(raw.get("flash", "")),
            pro=str(raw.get("pro", "")),
        )


def parse_model_tier(value: str) -> ModelTier:
    """Parse a model tier string, raising ValueError on unknown tiers."""
    normalized = (value or "").strip().lower()
    if not normalized:
        return ModelTier.INHERIT
    try:
        return ModelTier(normalized)
    except ValueError as exc:
        raise ValueError(
            f"unsupported model tier {value!r}; expected one of inherit, flash_lite, flash, pro"
        ) from exc


def resolve_model_tier(
    requested: str,
    *,
    parent_tier: ModelTier = ModelTier.UNSPECIFIED,
    tiered_config: TieredModelConfig | None = None,
) -> tuple[ModelTier, str]:
    """Resolve a requested tier into ``(effective_tier, concrete_model_id)``."""
    tier = parse_model_tier(requested)
    if tier == ModelTier.INHERIT:
        if parent_tier in (ModelTier.UNSPECIFIED, ModelTier.INHERIT):
            raise ValueError("cannot inherit model tier: parent tier is unspecified")
        tier = parent_tier
    if tiered_config is None:
        return tier, tier.value
    model_id = tiered_config.for_tier(tier)
    if not model_id:
        raise ValueError(f"no concrete model configured for tier {tier.value!r}")
    return tier, model_id


@dataclass(frozen=True)
class GatewayPolicy:
    """Gateway endpoint pinning and mTLS client-certificate requirements."""

    enabled: bool = False
    base_url: str = ""
    custom_headers: dict[str, str] = field(default_factory=dict)
    route_web_fetch: bool = False
    ca_cert_path: str = ""
    client_cert_path: str = ""
    client_key_path: str = ""

    def __post_init__(self) -> None:
        has_cert = bool(self.client_cert_path)
        has_key = bool(self.client_key_path)
        if has_cert != has_key:
            raise ValueError(
                "gateway client_cert_path and client_key_path must both be set together"
            )

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> GatewayPolicy:
        raw = data or {}
        return cls(
            enabled=bool(raw.get("enabled", False)),
            base_url=str(raw.get("base_url", "")),
            custom_headers=dict(raw.get("custom_headers") or {}),
            route_web_fetch=bool(raw.get("route_web_fetch", False)),
            ca_cert_path=str(raw.get("ca_cert_path", "")),
            client_cert_path=str(raw.get("client_cert_path", "")),
            client_key_path=str(raw.get("client_key_path", "")),
        )


@dataclass(frozen=True)
class GovernanceAuditEntry:
    """Structured governance audit record for admin decisions and overrides."""

    at: float
    actor: str
    action: str
    allowed: bool
    reason: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class AdminControls:
    """Enterprise governance controls, kill-switches, spend caps, and allowlists."""

    sandbox_mode_enabled: bool | None = None
    outside_workspace_access: str | None = None  # DENY | ALWAYS_ASK | NOT_ENFORCED
    terminal_auto_execution: str | None = None  # ASK | AUTO | DENY
    permission_preset_locked: bool = False
    max_permission_preset: str = ""  # ask | auto | deny
    remote_control_disabled: bool = False
    local_agents_disabled: bool = False
    mcp_enabled: bool = True
    mcp_allowlist: list[str] = field(default_factory=list)
    url_blocklist: list[str] = field(default_factory=list)
    admin_file_sets_models: bool = False
    tiered_models: TieredModelConfig = field(default_factory=TieredModelConfig)
    gateway: GatewayPolicy = field(default_factory=GatewayPolicy)
    emergency_freeze: bool = False
    max_global_tokens: int = 0
    _tokens_used: int = 0
    _audit_log: list[GovernanceAuditEntry] = field(default_factory=list)

    @property
    def effective_permission_preset(self) -> str:
        """Locked preset with empty max fails closed to ``deny``."""
        if self.permission_preset_locked and not self.max_permission_preset:
            return "deny"
        return self.max_permission_preset or "ask"

    def multiagent_disabled(self) -> bool:
        return bool(self.local_agents_disabled or self.emergency_freeze)

    def assert_spawn_allowed(self, actor: str) -> None:
        if self.emergency_freeze:
            self.record_audit(actor, "spawn", False, "emergency freeze active")
            raise AdminOverrideError("orchestration frozen by administrator")
        if self.local_agents_disabled:
            self.record_audit(
                actor, "spawn", False, "multiagent controls overridden by administrator"
            )
            raise AdminOverrideError("multiagent controls overridden by administrator")

    def is_url_blocked(self, url: str) -> bool:
        target = (url or "").strip().lower()
        if not target:
            return False
        return any(
            entry.strip().lower() in target
            for entry in self.url_blocklist
            if entry.strip()
        )

    def is_mcp_tool_allowed(self, server: str, tool_name: str) -> bool:
        """Match Jetski MCP allowlist forms: bare, server__tool, server, server/tool, server:tool."""
        if not self.mcp_enabled:
            return False
        if not self.mcp_allowlist:
            return True
        candidates = {
            tool_name,
            server,
            f"{server}__{tool_name}",
            f"{server}/{tool_name}",
            f"{server}:{tool_name}",
        }
        return any(entry in candidates for entry in self.mcp_allowlist)

    def charge_tokens(self, tokens: int, *, actor: str = "system") -> None:
        """Track global token spend and fail closed when over cap."""
        if tokens > 0:
            self._tokens_used += tokens
        if self.max_global_tokens > 0 and self._tokens_used > self.max_global_tokens:
            self.record_audit(
                actor,
                "token_budget",
                False,
                f"global token cap exceeded ({self._tokens_used}/{self.max_global_tokens})",
            )
            raise AdminOverrideError(
                f"global token cap exceeded ({self._tokens_used}/{self.max_global_tokens})"
            )

    @property
    def tokens_used(self) -> int:
        return self._tokens_used

    def record_audit(
        self,
        actor: str,
        action: str,
        allowed: bool,
        reason: str,
        metadata: dict[str, Any] | None = None,
    ) -> GovernanceAuditEntry:
        entry = GovernanceAuditEntry(
            at=time.time(),
            actor=actor,
            action=action,
            allowed=allowed,
            reason=reason,
            metadata=dict(metadata or {}),
        )
        self._audit_log.append(entry)
        return entry

    def audit_log(self) -> list[GovernanceAuditEntry]:
        return list(self._audit_log)

    def apply_to_llm_config(
        self,
        config: dict[str, Any],
        *,
        requested_tier: str = "",
        parent_tier: ModelTier = ModelTier.UNSPECIFIED,
    ) -> dict[str, Any]:
        """Apply enterprise gateway pinning, mTLS certs, and tiered models to an LLM config."""
        merged = dict(config)
        if self.gateway.enabled:
            if self.gateway.base_url:
                merged["base_url"] = self.gateway.base_url
            if self.gateway.custom_headers:
                headers = dict(merged.get("extra_headers") or {})
                headers.update(self.gateway.custom_headers)
                merged["extra_headers"] = headers
            if self.gateway.ca_cert_path:
                merged["ca_cert_path"] = self.gateway.ca_cert_path
            if self.gateway.client_cert_path:
                merged["client_cert_path"] = self.gateway.client_cert_path
                merged["client_key_path"] = self.gateway.client_key_path
        if self.admin_file_sets_models and requested_tier:
            _tier, model_id = resolve_model_tier(
                requested_tier,
                parent_tier=parent_tier,
                tiered_config=self.tiered_models,
            )
            merged["model"] = model_id
        return merged

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AdminControls:
        agent = data.get("agent_controls") or data
        mcp = data.get("mcp_controls") or data
        return cls(
            sandbox_mode_enabled=agent.get("sandbox_mode_enabled"),
            outside_workspace_access=agent.get("outside_workspace_access"),
            terminal_auto_execution=agent.get("terminal_auto_execution"),
            permission_preset_locked=bool(agent.get("permission_preset_locked", False)),
            max_permission_preset=str(agent.get("max_permission_preset", "")),
            remote_control_disabled=bool(agent.get("remote_control_disabled", False)),
            local_agents_disabled=bool(agent.get("local_agents_disabled", False)),
            mcp_enabled=bool(mcp.get("mcp_enabled", True)),
            mcp_allowlist=list(mcp.get("mcp_allowlist") or []),
            url_blocklist=list(data.get("url_blocklist") or []),
            admin_file_sets_models=bool(data.get("admin_file_sets_models", False)),
            tiered_models=TieredModelConfig.from_dict(data.get("tiered_models")),
            gateway=GatewayPolicy.from_dict(data.get("gateway")),
            emergency_freeze=bool(data.get("emergency_freeze", False)),
            max_global_tokens=int(data.get("max_global_tokens", 0)),
        )

    @classmethod
    def load(cls, path: str | Path | None = None) -> AdminControls:
        """Load admin controls from explicit path or ``KT_ADMIN_SETTINGS`` env."""
        target = (
            str(path)
            if path is not None
            else (
                os.environ.get("KT_ADMIN_SETTINGS")
                or os.environ.get("JETSKI_ADMIN_SETTINGS")
                or ""
            )
        )
        if not target:
            return cls()
        raw = json.loads(Path(target).read_text(encoding="utf-8"))
        return cls.from_dict(raw)
