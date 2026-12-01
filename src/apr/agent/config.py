"""Agent configuration read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _f(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class AgentConfig:
    backend: str = "offline"  # "offline" | "anthropic"
    model: str = "claude-haiku-5-5"
    rules_first: bool = True
    max_steps: int = 8
    max_total_tokens: int = 40_000
    max_output_tokens: int = 1_024
    max_tool_output_chars: int = 2_000
    # USD per million tokens. Check against current pricing; override via env.
    price_in_per_mtok: float = 1.0
    price_out_per_mtok: float = 5.0

    @classmethod
    def from_env(cls) -> AgentConfig:
        return cls(
            backend=os.environ.get("APR_BACKEND", "offline"),
            model=os.environ.get("APR_MODEL", "claude-haiku-5-5"),
            rules_first=os.environ.get("APR_RULES_FIRST", "1") == "1",
            max_steps=int(_f("APR_MAX_STEPS", 8)),
            max_total_tokens=int(_f("APR_MAX_TOTAL_TOKENS", 40_000)),
            price_in_per_mtok=_f("APR_PRICE_IN", 1.0),
            price_out_per_mtok=_f("APR_PRICE_OUT", 5.0),
        )

    def cost_usd(self, tokens_in: int, tokens_out: int) -> float:
        return (tokens_in * self.price_in_per_mtok + tokens_out * self.price_out_per_mtok) / 1e6
