"""LLM backends. `OfflineBackend` is a deterministic stand-in for CI/kind (no API key, no spend)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

from apr.core import rules
from apr.core.schemas import Evidence

from .config import AgentConfig
from .prompts import SYSTEM, TOOLS


@dataclass
class ToolCall:
    id: str
    name: str
    input: dict


@dataclass
class Turn:
    tool_calls: list[ToolCall] = field(default_factory=list)
    tokens_in: int = 0
    tokens_out: int = 0
    raw_content: Any = None  # provider-native assistant content, echoed back into history


class Backend(Protocol):
    def step(self, messages: list[dict]) -> Turn: ...


class OfflineBackend:
    """Rule-based stand-in: tries the rules classifier, otherwise reports 'no safe fix'."""

    def __init__(self, ev: Evidence) -> None:
        self.ev = ev

    def step(self, messages: list[dict]) -> Turn:
        rep = rules.classify(self.ev)
        args = (
            rep.model_dump()
            if rep
            else {"root_cause": "no deterministic fix; needs human review", "fix_sql": None,
                  "confidence": 0.2, "notes": "offline backend"}
        )
        call = ToolCall(id="offline-1", name="submit_report", input=args)
        return Turn(tool_calls=[call], raw_content=[
            {"type": "tool_use", "id": call.id, "name": call.name, "input": args}])


class AnthropicBackend:
    def __init__(self, cfg: AgentConfig) -> None:
        import anthropic  # optional dependency (extra: agent)

        self.client = anthropic.Anthropic()
        self.cfg = cfg
        # Cache the static prefix (tools + system): cheap re-reads across steps and incidents.
        self.tools = [dict(t) for t in TOOLS]
        self.tools[-1]["cache_control"] = {"type": "ephemeral"}
        self.system = [{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}]

    def step(self, messages: list[dict]) -> Turn:
        resp = self.client.messages.create(
            model=self.cfg.model,
            max_tokens=self.cfg.max_output_tokens,
            system=self.system,
            tools=self.tools,
            messages=messages,
        )
        calls = [ToolCall(b.id, b.name, dict(b.input)) for b in resp.content if b.type == "tool_use"]
        u = resp.usage
        tokens_in = (u.input_tokens or 0) + (getattr(u, "cache_creation_input_tokens", 0) or 0) \
            + (getattr(u, "cache_read_input_tokens", 0) or 0)
        return Turn(
            tool_calls=calls,
            tokens_in=tokens_in,
            tokens_out=u.output_tokens or 0,
            raw_content=[b.model_dump() for b in resp.content],
        )


def make_backend(cfg: AgentConfig, ev: Evidence) -> Backend:
    if cfg.backend == "anthropic":
        return AnthropicBackend(cfg)
    return OfflineBackend(ev)
