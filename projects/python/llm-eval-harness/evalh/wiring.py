"""Builds the agent under test and the judge from the environment. Used by `run` and by Kafka workers."""

from __future__ import annotations

from collections.abc import Mapping

from .judge import LLMJudge, StandInJudge, make_judge
from .llm import make_llm, resolve_provider
from .targets import BUILTIN, Target, make_target


def build_target(target_name: str, env: Mapping[str, str]) -> tuple[Target, str]:
    """The target plus a label for the model that drives it (written into every report)."""
    if target_name in BUILTIN:
        agent_llm = make_llm(resolve_provider(env), env)
        label = agent_llm.label if agent_llm else f"stand-in support policy ({BUILTIN[target_name]}), not a model"
    else:
        agent_llm, label = None, "external agent over HTTP"
    target = make_target(target_name, agent_llm, float(env.get("EVAL_HTTP_TIMEOUT_S", "30")))
    return target, label


def build_judge(env: Mapping[str, str]) -> LLMJudge | StandInJudge:
    provider = resolve_provider(env, "JUDGE_PROVIDER") if env.get("JUDGE_PROVIDER") else resolve_provider(env)
    return make_judge(make_llm(provider, env))
