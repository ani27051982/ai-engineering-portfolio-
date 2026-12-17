# Author: Animesh Kumar Dubey

"""LLM adapters over mocked HTTP: request shape, tool call parsing, provider selection."""

import json

import httpx
import pytest

from evalh.llm import AnthropicMessages, LLMError, OpenAIChat, ToolSpec, make_llm, resolve_provider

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


def test_http_error_and_bad_shape_raise_llm_error():
    _, transport = recorder({"error": {"message": "overloaded"}}, status=529)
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
