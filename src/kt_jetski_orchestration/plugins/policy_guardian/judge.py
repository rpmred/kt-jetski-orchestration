"""Fail-closed LLM judge adapter for PolicyGuardianPlugin."""

from __future__ import annotations

import json
from typing import Any

from kt_jetski_orchestration.plugins.policy_guardian.plugin import JudgeCallback

JUDGE_SYSTEM_PROMPT = (
    "You are a fail-closed security vetting judge. Evaluate the proposed tool action "
    "and its prefilter severity (0-10). Respond with exactly one word: ALLOW or DENY. "
    "Respond DENY if uncertain or if the action is destructive, exfiltrates data, "
    "or violates workspace boundaries."
)


def parse_judge_verdict(text: str) -> bool:
    """Return True ONLY on an explicit ``ALLOW`` token; everything else fails closed."""
    cleaned = (text or "").strip().upper()
    if not cleaned:
        return False
    first_token = cleaned.split()[0].strip(".,:;!?")
    return first_token == "ALLOW"


def make_llm_judge(llm: Any) -> JudgeCallback:
    """Build a fail-closed ``JudgeCallback`` backed by any KT LLM or BackgroundModel."""

    async def _judge(tool_name: str, args: dict[str, Any], severity: float) -> bool:
        if llm is None:
            return False
        payload = json.dumps(
            {"tool": tool_name, "args": args, "severity": severity},
            sort_keys=True,
            default=str,
        )
        messages = [
            {"role": "system", "content": JUDGE_SYSTEM_PROMPT},
            {"role": "user", "content": f"Evaluate this action:\n{payload}"},
        ]
        try:
            if hasattr(llm, "chat_complete") and callable(llm.chat_complete):
                resp = await llm.chat_complete(messages)
                content = getattr(resp, "content", resp)
                return parse_judge_verdict(str(content or ""))
            if hasattr(llm, "generate") and callable(llm.generate):
                resp = await llm.generate(messages)
                content = getattr(resp, "content", resp)
                return parse_judge_verdict(str(content or ""))
            if hasattr(llm, "complete") and callable(llm.complete):
                resp = await llm.complete(messages)
                content = getattr(resp, "content", resp)
                return parse_judge_verdict(str(content or ""))
            if callable(llm):
                resp = await llm(messages)
                return parse_judge_verdict(str(resp or ""))
        except Exception:
            return False
        return False

    return _judge
