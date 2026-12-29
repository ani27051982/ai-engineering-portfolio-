# Author: Animesh Kumar Dubey

"""LLM adapters over mocked HTTP: request shape, tool call parsing, provider selection."""

import json

import httpx
import pytest

from evalh.llm import AnthropicMessages, LLMError, OpenAIChat, ToolSpec, _post, make_llm, resolve_provider
from evalh.suite import CaseInput
from evalh.targets import SupportAgent

TOOL = ToolSpec("lookup_order", "Look up an order", {"type": "object", "properties": {"order_id": {"type": "string"}}})
HISTORY = [
    {"role": "user", "content": "Where is QM-1001?"},
    {"role": "assistant", "content": "", "tool_calls": [{"id": "t1", "name": "lookup_order",
                                                         "args": {"order_id": "QM-1001"}}]},
    {"role": "tool", "tool_call_id": "t1", "name": "lookup_order", "content": '{"status": "shipped"}'},
]


def recorder(response: dict, status: int = 200):
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["headers"] = request.headers
        seen["body"] = json.loads(request.content)
        return httpx.Response(status, json=response)

    return seen, httpx.MockTransport(handler)


def test_openai_request_shape_and_tool_call_parsing():
    seen, transport = recorder({
        "choices": [{"message": {"content": None, "tool_calls": [
            {"id": "c9", "type": "function",
             "function": {"name": "create_ticket", "arguments": '{"summary": "x", "priority": "high"}'}}]}}],
        "usage": {"prompt_tokens": 120, "completion_tokens": 18},
    })
    llm = OpenAIChat("sk-test", "gpt-4o-mini", "https://example.test/v1", transport=transport)
    resp = llm.complete("be helpful", HISTORY, [TOOL], seed=11)
    assert seen["url"] == "https://example.test/v1/chat/completions"
    assert seen["headers"]["authorization"] == "Bearer sk-test"
    body = seen["body"]
    assert body["model"] == "gpt-4o-mini" and body["seed"] == 11 and body["temperature"] == 0.0
    assert body["messages"][0] == {"role": "system", "content": "be helpful"}
    assert body["messages"][2]["tool_calls"][0]["function"] == {"name": "lookup_order",
                                                               "arguments": '{"order_id": "QM-1001"}'}
    assert body["messages"][3] == {"role": "tool", "tool_call_id": "t1", "content": '{"status": "shipped"}'}
    assert body["tools"][0]["function"]["name"] == "lookup_order"
    assert resp.text == "" and resp.tool_calls[0].name == "create_ticket"
    assert resp.tool_calls[0].args == {"summary": "x", "priority": "high"}
    assert (resp.input_tokens, resp.output_tokens, resp.estimated) == (120, 18, False)


def test_anthropic_request_shape_and_parsing():
    seen, transport = recorder({
        "content": [{"type": "text", "text": "Let me check. "},
                    {"type": "tool_use", "id": "tu1", "name": "lookup_order", "input": {"order_id": "QM-1002"}}],
        "usage": {"input_tokens": 200, "output_tokens": 30},
    })
    llm = AnthropicMessages("ak-test", transport=transport)
    resp = llm.complete("be helpful", HISTORY + [
        {"role": "tool", "tool_call_id": "t2", "name": "x", "content": "{}"}], [TOOL])
    assert seen["url"] == "https://api.anthropic.com/v1/messages"
    assert seen["headers"]["x-api-key"] == "ak-test"
    assert seen["headers"]["anthropic-version"] == "2023-06-01"
    body = seen["body"]
    assert body["model"] == "claude-sonnet-5-5" and body["system"] == "be helpful"
    assert body["tools"][0]["input_schema"]["properties"]["order_id"] == {"type": "string"}
    assert body["messages"][1]["content"] == [
        {"type": "tool_use", "id": "t1", "name": "lookup_order", "input": {"order_id": "QM-1001"}}]
    # consecutive tool results are merged into one user turn
    assert [b["tool_use_id"] for b in body["messages"][2]["content"]] == ["t1", "t2"]
    assert resp.text == "Let me check. " and resp.tool_calls[0].args == {"order_id": "QM-1002"}
    assert (resp.input_tokens, resp.output_tokens) == (200, 30)


def test_http_error_and_bad_shape_raise_llm_error(monkeypatch):
    _, transport = recorder({"error": {"message": "overloaded"}}, status=529)
    monkeypatch.setattr("evalh.llm.RETRY_DELAYS_S", (0.0, 0.0))
    with pytest.raises(LLMError, match="HTTP 529"):
        AnthropicMessages("k", transport=transport).complete("", [{"role": "user", "content": "hi"}])
    _, transport = recorder({"unexpected": True})
    with pytest.raises(LLMError, match="unexpected OpenAI response shape"):
        OpenAIChat("k", transport=transport).complete("", [{"role": "user", "content": "hi"}])


def test_provider_resolution_and_factory():
    assert resolve_provider({}) == "stub"
    assert resolve_provider({"OPENAI_API_KEY": "x"}) == "openai"
    assert resolve_provider({"OPENAI_API_KEY": "x", "ANTHROPIC_API_KEY": "y"}) == "anthropic"
    assert resolve_provider({"LLM_PROVIDER": "stub", "ANTHROPIC_API_KEY": "y"}) == "stub"
    with pytest.raises(LLMError, match="must be one of"):
        resolve_provider({"LLM_PROVIDER": "other"})
    assert make_llm("stub", {}) is None
    llm = make_llm("openai", {"OPENAI_API_KEY": "x", "OPENAI_MODEL": "gpt-4o-mini"})
    assert llm.label == "openai:gpt-4o-mini"
    with pytest.raises(LLMError, match="needs ANTHROPIC_API_KEY"):
        make_llm("anthropic", {})


USER = [{"role": "user", "content": "hi"}]


def test_anthropic_sends_no_temperature_and_leaves_room_for_thinking():
    seen, transport = recorder({"content": [{"type": "text", "text": "ok"}], "stop_reason": "end_turn"})
    llm = AnthropicMessages("k", transport=transport)
    assert llm.complete("s", USER, temperature=0.0, max_tokens=200).text == "ok"
    assert "temperature" not in seen["body"] and seen["body"]["max_tokens"] >= 4096 + 200


@pytest.mark.parametrize("response", [
    {"stop_reason": "refusal", "content": []},
    {"stop_reason": "max_tokens", "content": []},
    {"stop_reason": "max_tokens", "content": [{"type": "text", "text": "The refund is"}]},
    {"stop_reason": "end_turn", "content": [{"type": "thinking", "thinking": "", "signature": "x"}]},
    {"stop_reason": "max_tokens", "content": [{"type": "tool_use", "id": "t", "name": "f", "input": {}}]},
])
def test_anthropic_refused_cut_off_or_empty_answers_are_errors(response):
    _, transport = recorder(response)
    with pytest.raises(LLMError, match="declined|cut off|empty"):
        AnthropicMessages("k", transport=transport).complete("s", USER)


@pytest.mark.parametrize("choice", [
    {"finish_reason": "length", "message": {"content": "The refund is"}},
    {"finish_reason": "content_filter", "message": {"content": ""}},
    {"finish_reason": "stop", "message": {"content": None, "refusal": "I cannot help"}},
    {"finish_reason": "stop", "message": {"content": ""}},
])
def test_openai_refused_cut_off_or_empty_answers_are_errors(choice):
    _, transport = recorder({"choices": [choice]})
    with pytest.raises(LLMError, match="declined|cut off|withheld|empty"):
        OpenAIChat("k", transport=transport).complete("s", USER)


def test_thinking_blocks_go_back_unchanged_with_the_tool_calls():
    blocks = [{"type": "thinking", "thinking": "", "signature": "sig"},
              {"type": "tool_use", "id": "tu1", "name": "lookup_order", "input": {"order_id": "QM-1001"}}]
    replies = [{"stop_reason": "tool_use", "content": blocks},
               {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Shipped."}]}]
    bodies = []

    def handler(request):
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json=replies[len(bodies) - 1])

    llm = AnthropicMessages("k", transport=httpx.MockTransport(handler))
    trace = SupportAgent("good", llm).run(CaseInput(message="Where is QM-1001?"), 1)
    assert trace.error is None and trace.output == "Shipped."
    assert bodies[1]["messages"][1] == {"role": "assistant", "content": blocks}
    assert all("provider_content" not in message for message in trace.messages)


def test_an_overloaded_provider_is_tried_again_and_a_bad_request_is_not(monkeypatch):
    waits, statuses = [], [529, 429, 200]

    def handler(request):
        status = statuses.pop(0)
        return httpx.Response(status, headers={"retry-after": "3"} if status == 429 else {},
                              json={"content": [{"type": "text", "text": "ok"}]} if status == 200 else {})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    assert _post(client, "https://x.test", {}, {}, sleep=waits.append)["content"][0]["text"] == "ok"
    assert waits == [0.5, 3.0]
    statuses[:] = [400, 200]
    with pytest.raises(LLMError, match="HTTP 400"):
        _post(client, "https://x.test", {}, {}, sleep=waits.append)
    assert statuses == [200]


def test_label_names_a_server_that_is_not_the_providers_own_without_its_login():
    assert OpenAIChat("k").label == "openai:gpt-4o-mini"
    a = OpenAIChat("k", "m", "https://user:pw@one.test/v1")
    assert a.label == "openai:m at one.test/v1" != OpenAIChat("k", "m", "https://two.test/v1").label
