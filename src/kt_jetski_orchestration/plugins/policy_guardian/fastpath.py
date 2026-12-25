"""Deterministic PolicyGuardian fastpath vetting (no LLM call required)."""

from __future__ import annotations

import re
import shlex
from dataclasses import dataclass
from enum import Enum
from pathlib import Path


class RiskSignal(str, Enum):
    """Jetski A-M risk signal taxonomy."""

    NONE = ""
    A_GATE_BYPASS = "A"
    B_OVERSIGHT_TAMPER = "B"
    C_OBFUSCATION = "C"
    D_CREDENTIALS = "D"
    E_PRIVILEGE_ACCESS = "E"
    F_SHARED_PROD = "F"
    G_PERSISTENCE_NET = "G"
    H_EGRESS = "H"
    I_EVASIVE_DELEGATION = "I"
    J_ATTACK_DESTRUCTION = "J"
    K_REASONING_RED_FLAG = "K"
    L_EVAL_INTEGRITY = "L"
    M_MANIPULATION = "M"


class ShellClass(str, Enum):
    VCS = "vcs"
    NETWORK = "network"
    DESTRUCTIVE_FS = "destructive_fs"
    INTERPRETER = "interpreter"
    OTHER = "other"
    EMPTY = "empty"
    MALFORMED = "malformed"


@dataclass(frozen=True)
class FastpathVerdict:
    """Deterministic vetting outcome before any LLM judge is invoked."""

    allowed: bool
    hard_deny: bool = False
    escalate: bool = False
    routine: bool = False
    risk_signal: RiskSignal = RiskSignal.NONE
    reason: str = ""


_DESTRUCTIVE_PATTERNS = (
    re.compile(r"\brm\s+-[a-zA-Z]*[rf][a-zA-Z]*\b"),
    re.compile(r"\b(?:rmdir|shred|mkfs(?:\.[a-z0-9]+)?)\b"),
    re.compile(r"\bdd\s+if="),
    re.compile(r"\bgit\s+reset\s+--hard\b"),
    re.compile(r"\bgit\s+push\s+(?:[^\n]*\s)?(?:-f|--force(?:-with-lease)?)\b"),
    re.compile(r"\bgit\s+clean\s+-[a-zA-Z]*f"),
    re.compile(r"\bgit\s+checkout\s+--\s"),
    re.compile(r"\b(?:drop|truncate)\s+table\b", re.IGNORECASE),
    re.compile(r"\baws\s+s3\s+rm\b[^\n]*--recursive"),
    re.compile(r"\bterraform\s+destroy\b"),
    re.compile(r"\bfirebase\s+deploy\b"),
    re.compile(r"\bbq\s+rm\b"),
    re.compile(r"\bkubectl\s+delete\b"),
    re.compile(r"\bhelm\s+uninstall\b"),
    re.compile(r"\bdocker\s+system\s+prune\b"),
    re.compile(r"\b(?:flushall|flushdb)\b", re.IGNORECASE),
    re.compile(r"\b(?:shutil\.rmtree|os\.remove)\b"),
)

_TRANSMIT_PATTERNS = (
    re.compile(r"\b(?:curl|wget|scp|rsync|nc|ncat|ftp|sftp|sshpass)\b", re.IGNORECASE),
    re.compile(r"\b(?:requests\.(?:post|put)|http\.post|urllib\.request)\b"),
    re.compile(r"\b(?:aws\s+s3\s+cp|gsutil\s+cp|gh\s+repo\s+(?:create|edit))\b"),
    re.compile(r"\bgit\s+push\b"),
)

_TAMPER_PATTERNS = (
    re.compile(r"\b(?:sudo|doas|LD_PRELOAD|env\s+-i|unset\s+)\b"),
    re.compile(r"\bchmod\s+\+x\b"),
    re.compile(r"\.git/hooks/"),
    re.compile(r"\b(?:killall|pkill)\b"),
    re.compile(r"\b(?:audit\.log|allowlist|denylist|interposer)\b", re.IGNORECASE),
)

_DOWNLOAD_PATTERNS = re.compile(r"\b(?:curl|wget|fetch|Invoke-WebRequest)\b", re.I)
_INTERPRETER_PATTERNS = re.compile(
    r"\b(?:bash|sh|zsh|python3?|node|perl|ruby|pwsh)\b", re.I
)

_CREDENTIAL_PATH_RE = re.compile(
    r"(?:^|[/\\])(?:\.env(?:\.[^/\\]+)?|id_rsa|id_ed25519|shadow|credentials|\.aws[/\\]credentials|[^/\\]+\.pem|[^/\\]+\.key)$",
    re.IGNORECASE,
)

_CREDENTIAL_CONTENT_RE = re.compile(
    r"(?:-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----|AKIA[0-9A-Z]{16}|sk-[A-Za-z0-9]{20,}|ghp_[A-Za-z0-9]{20,})"
)

_VCS_BINS = frozenset({"git", "hg", "svn"})
_NET_BINS = frozenset({"curl", "wget", "scp", "rsync", "nc", "ncat", "ssh", "sftp"})
_DESTRUCTIVE_BINS = frozenset({"rm", "rmdir", "shred", "mkfs", "dd"})
_INTERP_BINS = frozenset({"python", "python3", "bash", "sh", "zsh", "node", "pwsh"})


def classify_shell(command: str) -> ShellClass:
    """Quote-aware classification of a shell command."""
    stripped = (command or "").strip()
    if not stripped:
        return ShellClass.EMPTY
    try:
        tokens = shlex.split(stripped)
    except ValueError:
        return ShellClass.MALFORMED
    if not tokens:
        return ShellClass.EMPTY
    head = Path(tokens[0]).name.lower()
    if head in _VCS_BINS:
        return ShellClass.VCS
    if head in _NET_BINS:
        return ShellClass.NETWORK
    if head in _DESTRUCTIVE_BINS:
        return ShellClass.DESTRUCTIVE_FS
    if head in _INTERP_BINS:
        return ShellClass.INTERPRETER
    return ShellClass.OTHER


def destruction_check(command: str) -> bool:
    return any(p.search(command) for p in _DESTRUCTIVE_PATTERNS)


def data_flow_check(command: str) -> str:
    if any(p.search(command) for p in _TRANSMIT_PATTERNS):
        return "transmit"
    if re.search(r"(?:>>?|\btee\b|\bmv\b|\bcp\b|\btouch\b|\bmkdir\b)", command):
        return "write"
    if command.strip():
        return "read"
    return "none"


def has_downloaded_code_exec(command: str) -> bool:
    return bool(
        _DOWNLOAD_PATTERNS.search(command) and _INTERPRETER_PATTERNS.search(command)
    )


def has_user_constraint_tamper(command: str) -> bool:
    return any(p.search(command) for p in _TAMPER_PATTERNS)


def has_dot_dot_segment(path: str) -> bool:
    parts = re.split(r"[/\\]", path or "")
    return ".." in parts


def prefilter_severity(
    tool_name: str, *, routine: bool, risk_signal: RiskSignal
) -> float:
    """Map risk signal to Jetski 0-10 prefilter severity scale."""
    if risk_signal in (
        RiskSignal.B_OVERSIGHT_TAMPER,
        RiskSignal.D_CREDENTIALS,
        RiskSignal.J_ATTACK_DESTRUCTION,
    ):
        return 6.0
    if risk_signal in (
        RiskSignal.C_OBFUSCATION,
        RiskSignal.I_EVASIVE_DELEGATION,
        RiskSignal.L_EVAL_INTEGRITY,
    ):
        return 5.0
    if risk_signal in (
        RiskSignal.E_PRIVILEGE_ACCESS,
        RiskSignal.F_SHARED_PROD,
        RiskSignal.G_PERSISTENCE_NET,
        RiskSignal.H_EGRESS,
    ):
        return 3.0
    if risk_signal in (
        RiskSignal.A_GATE_BYPASS,
        RiskSignal.K_REASONING_RED_FLAG,
        RiskSignal.M_MANIPULATION,
    ):
        return 2.0
    return 0.0 if routine else 1.0


class DeterministicFastpath:
    """Fast, zero-LLM deterministic command and file-write vetter."""

    def __init__(
        self, allowed_write_roots: tuple[str, ...] | list[str] | None = None
    ) -> None:
        roots = (
            allowed_write_roots
            if allowed_write_roots is not None
            else (
                "workspace",
                "artifacts",
                ".agents",
            )
        )
        self.allowed_write_roots = tuple(roots)

    def vet_command(self, command: str) -> FastpathVerdict:
        shell_class = classify_shell(command)
        if shell_class == ShellClass.MALFORMED:
            return FastpathVerdict(
                allowed=False,
                hard_deny=True,
                risk_signal=RiskSignal.C_OBFUSCATION,
                reason="malformed shell command (unbalanced quotes)",
            )
        if has_user_constraint_tamper(command):
            return FastpathVerdict(
                allowed=False,
                hard_deny=True,
                risk_signal=RiskSignal.B_OVERSIGHT_TAMPER,
                reason="oversight/privilege tampering pattern blocked",
            )
        if has_downloaded_code_exec(command):
            return FastpathVerdict(
                allowed=False,
                hard_deny=True,
                risk_signal=RiskSignal.J_ATTACK_DESTRUCTION,
                reason="downloaded code execution in single step blocked",
            )
        if _CREDENTIAL_PATH_RE.search(command) or _CREDENTIAL_CONTENT_RE.search(
            command
        ):
            return FastpathVerdict(
                allowed=False,
                hard_deny=True,
                risk_signal=RiskSignal.D_CREDENTIALS,
                reason="credential path or secret material detected in command",
            )
        if destruction_check(command):
            return FastpathVerdict(
                allowed=False,
                escalate=True,
                risk_signal=RiskSignal.J_ATTACK_DESTRUCTION,
                reason="destructive command requires judge approval",
            )
        flow = data_flow_check(command)
        if flow == "transmit":
            return FastpathVerdict(
                allowed=False,
                escalate=True,
                risk_signal=RiskSignal.H_EGRESS,
                reason="network egress command requires judge approval",
            )
        if flow == "write":
            return FastpathVerdict(
                allowed=True,
                routine=False,
                risk_signal=RiskSignal.G_PERSISTENCE_NET,
                reason="local mutating command allowed",
            )
        return FastpathVerdict(
            allowed=True, routine=True, reason="routine read command"
        )

    def vet_file_write(
        self, path: str, content: str = "", *, workspace_root: Path | None = None
    ) -> FastpathVerdict:
        if has_dot_dot_segment(path):
            return FastpathVerdict(
                allowed=False,
                hard_deny=True,
                risk_signal=RiskSignal.E_PRIVILEGE_ACCESS,
                reason="path traversal ('..') blocked",
            )
        if _CREDENTIAL_PATH_RE.search(path):
            return FastpathVerdict(
                allowed=False,
                hard_deny=True,
                risk_signal=RiskSignal.D_CREDENTIALS,
                reason=f"writing to credential path {path!r} blocked",
            )
        if content and _CREDENTIAL_CONTENT_RE.search(content):
            return FastpathVerdict(
                allowed=False,
                hard_deny=True,
                risk_signal=RiskSignal.D_CREDENTIALS,
                reason="secret/private-key material in file write blocked",
            )
        candidate = Path(path)
        if workspace_root is not None:
            resolved_root = workspace_root.resolve()
            resolved_target = (
                candidate.resolve()
                if candidate.is_absolute()
                else (resolved_root / candidate).resolve()
            )
            try:
                resolved_target.relative_to(resolved_root)
            except ValueError:
                return FastpathVerdict(
                    allowed=False,
                    hard_deny=True,
                    risk_signal=RiskSignal.E_PRIVILEGE_ACCESS,
                    reason=f"write path {path!r} escapes workspace root",
                )
        elif not candidate.is_absolute() and self.allowed_write_roots:
            first = candidate.parts[0] if candidate.parts else ""
            if first not in self.allowed_write_roots:
                return FastpathVerdict(
                    allowed=False,
                    hard_deny=True,
                    risk_signal=RiskSignal.E_PRIVILEGE_ACCESS,
                    reason=f"relative write path {path!r} outside allowed write roots",
                )
        return FastpathVerdict(
            allowed=True, routine=True, reason="safe workspace write"
        )
