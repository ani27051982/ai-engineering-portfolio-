# Author: Animesh Kumar Dubey

"""What every node gets (``RunContext``) and the agent loop shared by the model-driven agents.

``run_agent`` is a ReAct loop: the model either calls tools (each call goes through the tool
registry: allowlist, schema validation, untrusted wrapping, evidence, audit) or gives a final
answer, which must be one JSON object that validates against the agent's output model. An invalid
answer gets one corrective retry; a second invalid answer, too many invalid tool calls in a row or
no answer within the iteration limit raise ``InvalidModelOutput`` and the node escalates.
"""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from typing import Any, TypeVar

from pydantic import BaseModel, ValidationError

from ..config import Settings
from ..coord.coordination import Coordinator
from ..events.bus import Publisher
from ..llm.base import ChatModel, Message, ModelReply, estimate_tokens
from ..llm.guard import InvalidModelOutput, parse_reply
from ..models import IncidentState, SimSnapshot, TimelineEntry
from ..policy.engine import PolicyEngine
from ..sim.environment import SimEnvironment, iso
from ..sim.scenarios import Scenario
from ..store.base import Store
from ..tools.runtime import ToolRegistry
from ..tools.specs import specs_for

M = TypeVar("M", bound=BaseModel)
MAX_INVALID_TOOL_CALLS = 3


@dataclass
class RunContext:
    settings: Settings
    scenario: Scenario
    model: ChatModel
    tools: ToolRegistry
    policy: PolicyEngine
    store: Store
    coord: Coordinator
    publisher: Publisher
    knowledge: Any
    approval_wait_minutes: int = 5
    extra: dict[str, Any] = field(default_factory=dict)
    cancel: threading.Event = field(default_factory=threading.Event)

    def env(self, state: IncidentState) -> SimEnvironment:
        """The simulated estate as of this state (rebuilt from the snapshot, so resume works)."""
        return SimEnvironment(
            self.scenario, clock=state.sim.clock, applied_actions=state.sim.applied_actions
        )


def save_env(state: IncidentState, env: SimEnvironment) -> None:
    state.sim = SimSnapshot(**env.snapshot())


def note(state: IncidentState, node: str, text: str) -> None:
    state.timeline.append(TimelineEntry(sim_time=iso(state.sim.clock), node=node, text=text))


def account(state: IncidentState, reply: ModelReply, messages: list[Message]) -> None:
    state.budget.model_calls += 1
    usage = reply.usage
    if usage.input_tokens == 0 and usage.output_tokens == 0:
        # providers always report usage; this is the stand-in
        usage.input_tokens = sum(estimate_tokens(m.content) for m in messages)
        usage.output_tokens = estimate_tokens(
            reply.content + json.dumps([c.arguments for c in reply.tool_calls])
        )
        usage.estimated = True
    state.budget.tokens_in += usage.input_tokens
    state.budget.tokens_out += usage.output_tokens
    state.budget.tokens_estimated = state.budget.tokens_estimated or usage.estimated


def user_input(payload: dict[str, Any]) -> str:
    return (
        "Input for this step, produced by the platform (trusted):\n```json\n"
        + json.dumps(payload, indent=1, default=str)
        + "\n```"
    )


def run_agent(
    ctx: RunContext,
    state: IncidentState,
    env: SimEnvironment,
    agent: str,
    system: str,
    payload: dict[str, Any],
    output_type: type[M],
    max_iterations: int | None = None,
) -> M:
    messages = [Message("system", system), Message("user", user_input(payload))]
    tools = specs_for(agent)
    invalid_in_a_row = 0
    corrected = False
    limit = max_iterations or ctx.settings.max_react_iterations
    for _ in range(limit):
        if ctx.cancel.is_set():
            raise InvalidModelOutput("run cancelled", 0)
        reply = ctx.model.complete(messages, tools or None)
        account(state, reply, messages)
        if reply.tool_calls:
            messages.append(Message("assistant", reply.content, tool_calls=reply.tool_calls))
            for call in reply.tool_calls:
                result = ctx.tools.call(
                    state, env, agent, call.name, call.arguments, call.raw_arguments
                )
                messages.append(
                    Message("tool", result.content, tool_call_id=call.id, name=call.name)
                )
                invalid_in_a_row = 0 if result.ok else invalid_in_a_row + 1
            if invalid_in_a_row >= MAX_INVALID_TOOL_CALLS:
                state.budget.invalid_outputs += 1
                raise InvalidModelOutput(
                    f"{agent}: {invalid_in_a_row} invalid tool calls in a row", invalid_in_a_row
                )
            continue
        try:
            return parse_reply(reply.content, output_type)
        except (ValueError, ValidationError) as exc:
            state.budget.invalid_outputs += 1
            if corrected:
                raise InvalidModelOutput(
                    f"{agent}: invalid {output_type.__name__} twice: {str(exc)[:200]}", 2
                ) from exc
            corrected = True
            messages += [
                Message("assistant", reply.content),
                Message(
                    "user",
                    f"Your answer could not be used ({str(exc)[:300]}). "
                    "Reply with exactly one JSON object matching the output schema.",
                ),
            ]
    raise InvalidModelOutput(f"{agent}: no final answer after {limit} model calls", limit)
