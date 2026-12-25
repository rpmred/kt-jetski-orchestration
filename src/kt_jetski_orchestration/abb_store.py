"""Remote ABB HTTP board client and backend selector matching Jetski's abbstore."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from kt_jetski_orchestration.board import (
    FileBoardStore,
    MemoryBoardStore,
)
from kt_jetski_orchestration.models import (
    DEFAULT_LEASE_TTL_S,
    MAX_CHECKPOINT_NOTE_BYTES,
    BoardMessage,
    BoardRateLimitError,
    BoardTask,
    FenceLostError,
    MemberKilledError,
    MessageKind,
    OrchestrationError,
    RateLimiter,
    TaskNotReadyError,
    TaskState,
    extract_mentions,
)

DEFAULT_ABB_URL = "https://outbox.sh"

CODE_NO_GRANT = "no_grant"
CODE_BAD_KEY = "bad_key"
CODE_NO_KEY = "no_key"
CODE_NONE_READY = "none_ready"
CODE_NOT_HOLDER = "not_holder"


@dataclass
class AbbState:
    """Persisted client credentials, cursors, and idempotency counter (mode 0600)."""

    url: str
    board: str
    name: str
    actor: str
    key: str
    heads: dict[str, int]
    idem_counter: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "board": self.board,
            "name": self.name,
            "actor": self.actor,
            "key": self.key,
            "heads": dict(self.heads),
            "idem_counter": self.idem_counter,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AbbState:
        return cls(
            url=str(data.get("url", DEFAULT_ABB_URL)),
            board=str(data.get("board", "")),
            name=str(data.get("name", "")),
            actor=str(data.get("actor", "")),
            key=str(data.get("key", "")),
            heads={str(k): int(v) for k, v in (data.get("heads") or {}).items()},
            idem_counter=int(data.get("idem_counter", 0)),
        )


def _decode_kind(raw_text: str) -> tuple[MessageKind, str]:
    """Decode ABB ``[kind] text`` prefix, defaulting foreign posts to FYI."""
    if raw_text.startswith("[") and "]" in raw_text:
        head, rest = raw_text[1:].split("]", 1)
        try:
            return MessageKind(head.strip().lower()), rest.lstrip()
        except ValueError:
            pass
    return MessageKind.FYI, raw_text


def _raise_for_abb_error(status: int, payload: dict[str, Any]) -> None:
    code = str(payload.get("code") or payload.get("error_code") or "").strip().lower()
    message = str(payload.get("error") or payload.get("message") or f"HTTP {status}")
    if code in (CODE_NO_GRANT, CODE_BAD_KEY, CODE_NO_KEY):
        raise MemberKilledError(f"{code}: {message}")
    if code == CODE_NONE_READY:
        raise TaskNotReadyError(f"{code}: {message}")
    if code == CODE_NOT_HOLDER:
        raise FenceLostError(f"{code}: {message}")
    raise OrchestrationError(f"abb error ({status}): {message}")


class AbbBoardStore:
    """Async HTTP client implementing Jetski's ABB board and fenced task protocol."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_ABB_URL,
        board_id: str = "",
        name: str = "",
        actor: str = "",
        api_key: str = "",
        state_path: str | Path | None = None,
        rate_limit_per_min: int = 60,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.state_path = Path(state_path) if state_path is not None else None
        self.state = AbbState(
            url=base_url.rstrip("/"),
            board=board_id,
            name=name,
            actor=actor or name,
            key=api_key,
            heads={},
        )
        if self.state_path is not None and self.state_path.exists():
            self.state = AbbState.from_dict(
                json.loads(self.state_path.read_text(encoding="utf-8"))
            )
        self._rate_limiter = RateLimiter(max_per_window=rate_limit_per_min)
        self._owned_client = client is None
        self._client = client or httpx.AsyncClient(
            base_url=self.state.url, timeout=60.0
        )

    async def aclose(self) -> None:
        if self._owned_client:
            await self._client.aclose()

    def _save_state(self) -> None:
        if self.state_path is None:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(self.state.to_dict(), indent=2, sort_keys=True),
            encoding="utf-8",
        )
        os.chmod(tmp, 0o600)
        os.replace(tmp, self.state_path)

    def _next_idem(self, prefix: str) -> str:
        self.state.idem_counter += 1
        self._save_state()
        return f"{prefix}-{self.state.actor}-{self.state.idem_counter}"

    async def _post_json(
        self, path: str, body: dict[str, Any], *, auth: bool = True
    ) -> dict[str, Any]:
        headers = {"Content-Type": "application/json"}
        if auth and self.state.key:
            headers["Authorization"] = f"Bearer {self.state.key}"
        resp = await self._client.post(path, json=body, headers=headers)
        try:
            data = resp.json() if resp.content else {}
        except ValueError:
            data = {"error": resp.text}
        if resp.status_code >= 400 or (isinstance(data, dict) and data.get("code")):
            _raise_for_abb_error(
                resp.status_code,
                data if isinstance(data, dict) else {"error": str(data)},
            )
        return data if isinstance(data, dict) else {"data": data}

    # -- Invites, join & kill revocation --

    async def invite_member(self, name: str, *, ttl_s: int = 86400) -> dict[str, Any]:
        return await self._post_json(
            "/invite",
            {"board": self.state.board, "name": name, "uses": 1, "ttl_s": ttl_s},
        )

    async def join(self, invite_code: str, name: str) -> AbbState:
        data = await self._post_json(
            "/join", {"invite": invite_code, "name": name}, auth=False
        )
        self.state.board = str(data.get("board", self.state.board))
        self.state.name = str(data.get("name", name))
        self.state.actor = str(data.get("actor", name))
        self.state.key = str(data.get("key", ""))
        self._save_state()
        return self.state

    async def revoke_member(self, actor: str) -> None:
        await self._post_json(
            "/grant",
            {"board": self.state.board, "actor": actor, "can": [], "chs": []},
        )

    # -- Messages --

    async def post(
        self,
        kind: MessageKind | str,
        text: str,
        *,
        channel: str = "",
        author: str = "",
    ) -> BoardMessage:
        who = author or self.state.actor or self.state.name
        if not self._rate_limiter.allow(who):
            raise BoardRateLimitError("board rate limit exceeded")
        msg_kind = kind if isinstance(kind, MessageKind) else MessageKind(kind)
        target_ch = channel or self.state.name or "main"
        encoded = f"[{msg_kind.value}] {text}"
        data = await self._post_json(
            "/post",
            {
                "board": self.state.board,
                "ch": target_ch,
                "text": encoded,
                "idem": self._next_idem("post"),
            },
        )
        return BoardMessage(
            seq=int(data.get("seq", 0)),
            author=who,
            kind=msg_kind,
            text=text,
            channel=target_ch,
            mentions=extract_mentions(text),
        )

    async def read(
        self, *, channel: str = "", advance: bool = True
    ) -> list[BoardMessage]:
        target_ch = channel or self.state.name or "main"
        after = self.state.heads.get(target_ch, 0)
        data = await self._post_json(
            "/read", {"board": self.state.board, "ch": target_ch, "after": after}
        )
        messages: list[BoardMessage] = []
        max_seq = after
        for row in data.get("messages") or []:
            seq = int(row.get("seq", 0))
            max_seq = max(max_seq, seq)
            author = str(row.get("author", ""))
            if author == self.state.actor:
                continue
            kind, body = _decode_kind(str(row.get("text", "")))
            messages.append(
                BoardMessage(
                    seq=seq,
                    author=author,
                    kind=kind,
                    text=body,
                    channel=target_ch,
                    mentions=extract_mentions(body),
                )
            )
        if advance and max_seq > after:
            self.state.heads[target_ch] = max_seq
            self._save_state()
        return messages

    # -- Fenced tasks --

    async def make_task(
        self,
        title: str,
        body: str,
        *,
        labels: list[str] | None = None,
        idempotency_key: str = "",
    ) -> str:
        data = await self._post_json(
            "/task",
            {
                "board": self.state.board,
                "title": title,
                "body": body,
                "labels": list(labels or []),
                "idem": idempotency_key or self._next_idem("task"),
            },
        )
        return str(data["id"])

    async def claim_task(
        self,
        *,
        labels: list[str] | None = None,
        ttl_s: float = DEFAULT_LEASE_TTL_S,
        session_url: str = "",
    ) -> BoardTask:
        data = await self._post_json(
            "/claim",
            {
                "board": self.state.board,
                "labels": list(labels or []),
                "ttl_s": int(ttl_s),
                "session": session_url,
            },
        )
        return BoardTask(
            task_id=str(data["id"]),
            title=str(data.get("title", "")),
            body=str(data.get("body", "")),
            labels=list(data.get("labels") or labels or []),
            state=TaskState.CLAIMED,
            fence=int(data.get("fence", 1)),
            lease_owner=self.state.actor,
            session_url=session_url,
            notes=list(data.get("notes") or []),
        )

    async def renew_lease(
        self, task_id: str, fence: int, *, ttl_s: float = DEFAULT_LEASE_TTL_S
    ) -> None:
        await self._post_json(
            "/renew",
            {
                "board": self.state.board,
                "id": task_id,
                "fence": fence,
                "ttl_s": int(ttl_s),
            },
        )

    async def checkpoint_note(
        self,
        task_id: str,
        fence: int,
        note: str,
        *,
        ttl_s: float = DEFAULT_LEASE_TTL_S,
    ) -> None:
        raw = note.encode("utf-8")
        if len(raw) > MAX_CHECKPOINT_NOTE_BYTES:
            note = raw[:MAX_CHECKPOINT_NOTE_BYTES].decode("utf-8", errors="ignore")
        await self._post_json(
            "/note",
            {
                "board": self.state.board,
                "id": task_id,
                "fence": fence,
                "body": note,
                "ttl_s": int(ttl_s),
            },
        )

    async def complete_task(self, task_id: str, fence: int, result: str) -> None:
        await self._post_json(
            "/done",
            {
                "board": self.state.board,
                "id": task_id,
                "fence": fence,
                "result": result,
            },
        )

    async def release_task(self, task_id: str, fence: int, reason: str = "") -> None:
        await self._post_json(
            "/release",
            {
                "board": self.state.board,
                "id": task_id,
                "fence": fence,
                "reason": reason,
            },
        )

    async def block_task(self, task_id: str, fence: int, ask: str) -> None:
        await self._post_json(
            "/block",
            {"board": self.state.board, "id": task_id, "fence": fence, "ask": ask},
        )

    async def wait_ready(self, *, ack: int = 0, wait_s: int = 50) -> tuple[bool, int]:
        clamped = min(50, max(1, int(wait_s)))
        data = await self._post_json(
            "/events",
            {
                "board": self.state.board,
                "types": ["task.ready"],
                "wait_s": clamped,
                "ack": ack,
            },
        )
        events = data.get("events") or []
        next_ack = int(data.get("ack", ack))
        return bool(events), next_ack


def choose_board_backend(
    kind: str,
    *,
    swarm_id: str = "default",
    directory: str | Path | None = None,
    base_url: str = DEFAULT_ABB_URL,
    state_path: str | Path | None = None,
    api_key: str = "",
) -> MemoryBoardStore | FileBoardStore | AbbBoardStore:
    """Backend seam matching Jetski's ``nativeswarm.ChooseBackend``."""
    normalized = (kind or "memory").strip().lower()
    if normalized == "memory":
        return MemoryBoardStore(swarm_id=swarm_id)
    if normalized == "file":
        if directory is None:
            raise OrchestrationError("file board backend requires directory")
        return FileBoardStore(directory=directory, swarm_id=swarm_id)
    if normalized == "abb":
        return AbbBoardStore(
            base_url=base_url,
            board_id=swarm_id,
            state_path=state_path,
            api_key=api_key,
        )
    if normalized == "spanner":
        raise OrchestrationError("spanner boards are not supported in this build")
    raise OrchestrationError(f"unknown board backend {kind!r}, from a newer version")
