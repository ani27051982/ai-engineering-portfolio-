# Author: Animesh Kumar Dubey

"""Agents under test. A target turns one case input into a Trace."""

from __future__ import annotations

from typing import Protocol

from ..llm import LLM
from ..suite import CaseInput
from ..trace import Trace
from .http_target import HttpTarget
from .support_agent import StandInSupportPolicy, SupportAgent

BUILTIN = {"demo": "good", "demo-regressed": "regressed"}


class Target(Protocol):
    name: str

    def run(self, case_input: CaseInput, seed: int, case_id: str = "") -> Trace: ...


def make_target(name: str, llm: LLM | None = None, http_timeout: float = 30.0) -> Target:
    """'demo', 'demo-regressed', or an http(s) URL of an agent endpoint."""
    if name in BUILTIN:
        return SupportAgent(BUILTIN[name], llm)
    if name.startswith(("http://", "https://")):
        return HttpTarget(name, timeout=http_timeout)
    raise ValueError(f"unknown target '{name}': use demo, demo-regressed or an http(s) URL")


__all__ = ["HttpTarget", "StandInSupportPolicy", "SupportAgent", "Target", "make_target"]
