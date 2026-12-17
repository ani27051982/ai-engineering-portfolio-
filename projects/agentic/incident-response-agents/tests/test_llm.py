# Tests for the OpenAI and Anthropic HTTP clients, retries, JSON extraction,
# structured calls and rate limiting.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import httpx
import pytest
import respx

from incident_agents.llm.base import LLMError, Message, ToolCall, ToolSpec
from incident_agents.llm.factory import RateLimitedModel, make_model
from incident_agents.llm.guard import InvalidModelOutput, extract_json, structured_call
from incident_agents.llm.http import AnthropicChatModel, OpenAIChatModel
from incident_agents.models import TriageDecision

from .conftest import make_settings

TOOLS = [ToolSpec("query_metrics", "metrics", {"type": "object", "properties": {}})]
CONVO = [
    Message("system", "[agent:investigator] be careful"),
    Message("user", "go"),
    Message(
        "assistant",
        "",
        tool_calls=[
            ToolCall("c1", "query_metrics", {"service": "x"}),
            ToolCall("c2", "search_logs", {"service": "x"}),
        ],
    ),
    Message("tool", "<tool_output>a</tool_output>", tool_call_id="c1", name="query_metrics"),
    Message("tool", "<tool_output>b</tool_output>", tool_call_id="c2", name="search_logs"),
]


def no_sleep(_: float) -> None:
    return None


@respx.mock
def test_openai_tool_calls_usage_and_wire_format():
    route = respx.post("https://api.openai.test/v1/chat/completions").mock(
        return_value=httpx.Response(
            200,
            json={
                "model": "gpt-4o-mini",
                "choices": [
                    {
                        "finish_reason": "tool_calls",
                        "message": {
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "call_9",
                                    "type": "function",
                                    "function": {
                                        "name": "query_metrics",
                                        "arguments": '{"service": "checkout"}',
                                    },
                                },
                                {
                                    "id": "call_10",
                                    "type": "function",
                                    "function": {"name": "search_logs", "arguments": "{not json"},
                                },
                            ],
                        },
                    }
                ],
                "usage": {"prompt_tokens": 120, "completion_tokens": 30},
            },
        )
    )
    model = OpenAIChatModel("sk-test", base_url="https://api.openai.test/v1", sleep=no_sleep)
    reply = model.complete(CONVO, TOOLS)
    assert [c.name for c in reply.tool_calls] == ["query_metrics", "search_logs"]
    assert reply.tool_calls[0].arguments == {"service": "checkout"}
    assert reply.tool_calls[1].raw_arguments == "{not json"  # reaches the registry as invalid
    assert (reply.usage.input_tokens, reply.usage.output_tokens) == (120, 30)
    body = json.loads(route.calls[0].request.content)
    assert body["tools"][0]["function"]["name"] == "query_metrics"
    assert body["messages"][2]["tool_calls"][1]["function"]["name"] == "search_logs"
    assert body["messages"][3] == {
        "role": "tool",
        "tool_call_id": "c1",
        "content": "<tool_output>a</tool_output>",
    }
    assert route.calls[0].request.headers["authorization"] == "Bearer sk-test"


@respx.mock
def test_anthropic_tool_use_and_tool_results_in_one_user_turn():
    route = respx.post("https://api.anthropic.test/v1/messages").mock(
        return_value=httpx.Response(
            200,
            json={
                "model": "claude-sonnet-5-5",
                "stop_reason": "tool_use",
                "content": [
                    {"type": "text", "text": "checking"},
                    {
                        "type": "tool_use",
                        "id": "tu_1",
                        "name": "query_metrics",
                        "input": {"service": "payments"},
                    },
                ],
                "usage": {"input_tokens": 200, "output_tokens": 15},
            },
        )
    )
    model = AnthropicChatModel("key", base_url="https://api.anthropic.test/v1", sleep=no_sleep)
    reply = model.complete(CONVO, TOOLS)
    assert reply.content == "checking"
    assert reply.tool_calls[0].arguments == {"service": "payments"}
    assert reply.usage.input_tokens == 200
    body = json.loads(route.calls[0].request.content)
    assert body["system"].startswith("[agent:investigator]")
    assert body["tools"][0]["input_schema"] == {"type": "object", "properties": {}}
    last = body["messages"][-1]
    assert last["role"] == "user" and [b["tool_use_id"] for b in last["content"]] == ["c1", "c2"]
    assert route.calls[0].request.headers["anthropic-version"] == "2023-06-01"


@respx.mock
def test_retries_on_429_and_5xx_then_succeeds():
    route = respx.post("https://api.openai.test/v1/chat/completions").mock(
        side_effect=[
            httpx.Response(429, headers={"retry-after": "0"}, json={}),
            httpx.Response(503, json={}),
            httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]}),
        ]
    )
    slept: list[float] = []
    model = OpenAIChatModel(
        "k", base_url="https://api.openai.test/v1", max_retries=2, sleep=slept.append
    )
    assert model.complete([Message("user", "hi")]).content == "ok"
    assert route.call_count == 3 and model.retries == 2 and len(slept) == 2


@respx.mock
def test_gives_up_after_retries_and_on_client_errors():
    respx.post("https://api.openai.test/v1/chat/completions").mock(
        return_value=httpx.Response(500, json={})
    )
    model = OpenAIChatModel(
        "k", base_url="https://api.openai.test/v1", max_retries=1, sleep=no_sleep
    )
    with pytest.raises(LLMError, match="HTTP 500"):
        model.complete([Message("user", "hi")])
    respx.post("https://api.anthropic.test/v1/messages").mock(
        return_value=httpx.Response(400, json={"error": "bad"})
    )
    with pytest.raises(LLMError, match="HTTP 400"):
        AnthropicChatModel("k", base_url="https://api.anthropic.test/v1", sleep=no_sleep).complete(
            [Message("user", "hi")]
        )


@respx.mock
def test_timeouts_are_retried():
    route = respx.post("https://api.openai.test/v1/chat/completions").mock(
        side_effect=[
            httpx.ReadTimeout("slow"),
            httpx.Response(200, json={"choices": [{"message": {"content": "late"}}]}),
        ]
    )
    model = OpenAIChatModel("k", base_url="https://api.openai.test/v1", sleep=no_sleep)
    assert model.complete([Message("user", "hi")]).content == "late"
    assert route.call_count == 2


def test_extract_json_variants():
    assert extract_json('```json\n{"a": 1}\n```') == {"a": 1}
    assert extract_json('Here you go: {"a": {"b": "}"}} thanks') == {"a": {"b": "}"}}
    with pytest.raises(ValueError):
        extract_json("no json here")


class _Seq:
    name = "seq"

    def __init__(self, replies):
        from incident_agents.llm.base import ModelReply, Usage

        self.replies = [ModelReply(r, [], Usage(), "seq") for r in replies]
        self.calls = 0

    def complete(self, messages, tools=None):
        self.calls += 1
        return self.replies.pop(0)


def test_structured_call_retries_once_then_gives_up():
    good = '{"severity": "SEV2", "category": "availability"}'
    model = _Seq(["not json", good])
    assert structured_call(model, [Message("user", "x")], TriageDecision).severity == "SEV2"
    model = _Seq(['{"severity": "SEV9", "category": "x"}', "still not json"])
    with pytest.raises(InvalidModelOutput):
        structured_call(model, [Message("user", "x")], TriageDecision)
    assert model.calls == 2


def test_model_factory_and_rate_limit():
    s = make_settings()
    assert make_model(s, "standin").name == "standin"
    assert make_model(s, "reckless").name == "standin-reckless"
    with pytest.raises(ValueError, match="OPENAI_API_KEY"):
        make_model(s, "openai")
    with pytest.raises(ValueError, match="unknown"):
        make_model(s, "gpt-9")

    class Limiter:
        def __init__(self):
            self.n = 0

        def hit(self, key, limit, window):
            self.n += 1
            return self.n > 2  # the first two attempts find the window used up

    slept: list[float] = []
    limited = RateLimitedModel(
        make_model(s, "standin"), Limiter(), 1, sleep=slept.append, clock=lambda: 30.0
    )
    reply = limited.complete([Message("system", "[agent:unknown]"), Message("user", "{}")])
    assert reply.content and limited.waits == 2 and slept == [30.0, 30.0]
    stuck = RateLimitedModel(
        make_model(s, "standin"),
        type("L", (), {"hit": lambda self, key, limit, window: False})(),
        1,
        max_wait_s=1,
        sleep=no_sleep,
        clock=lambda: 0.0,
    )
    with pytest.raises(LLMError, match="rate limit"):
        stuck.complete([Message("user", "{}")])
