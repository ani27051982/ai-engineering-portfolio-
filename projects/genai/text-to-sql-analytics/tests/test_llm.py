# Author: Animesh Kumar Dubey

"""HTTP adapters for OpenAI and Anthropic, tested against respx mocks (no network)."""

import json

import httpx
import pytest
import respx

from sqlagent.cache import MemoryCache
from sqlagent.config import Settings
from sqlagent.llm.anthropic import AnthropicChat
from sqlagent.llm.base import LLMError, UsageMeter
from sqlagent.llm.factory import MeteredChatModel, build_chat_model, build_embedder
from sqlagent.llm.openai import OpenAIChat, OpenAIEmbedder

NO_SLEEP = {"sleep": lambda s: None}


@respx.mock
def test_openai_chat_json_mode_and_usage():
    route = respx.post("https://api.openai.com/v1/chat/completions").mock(
        return_value=httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": '{"sql": "SELECT 1"}'}}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 3},
            },
        )
    )
    chat = OpenAIChat("sk-test", "gpt-4o-mini", **NO_SLEEP)
    out = chat.complete("hi", prompt_version="v1", json_mode=True)
    assert out.text == '{"sql": "SELECT 1"}' and out.prompt_tokens == 12
    sent = route.calls.last.request
    assert sent.headers["Authorization"] == "Bearer sk-test"
    assert b'"response_format"' in sent.content and b'"temperature":0' in sent.content.replace(b" ", b"")


@respx.mock
def test_anthropic_chat_headers_and_text_blocks():
    route = respx.post("https://api.anthropic.com/v1/messages").mock(
        return_value=httpx.Response(
            200,
            json={
                "content": [{"type": "text", "text": '{"sql":'}, {"type": "text", "text": ' "SELECT 1"}'}],
                "usage": {"input_tokens": 7, "output_tokens": 2},
            },
        )
    )
    out = AnthropicChat("key", "claude-sonnet-5-5", **NO_SLEEP).complete("hi", prompt_version="v1", json_mode=True)
    assert out.text == '{"sql": "SELECT 1"}' and out.completion_tokens == 2
    headers = route.calls.last.request.headers
    assert headers["x-api-key"] == "key" and headers["anthropic-version"]
    sent = json.loads(route.calls.last.request.content)
    assert not {"temperature", "top_p", "top_k"} & set(sent)  # refused with 400 by current models
    assert sent["max_tokens"] >= 1024 + 16_000  # thinking counts towards the limit


@respx.mock
@pytest.mark.parametrize("stop_reason,message", [("refusal", "declined"), ("max_tokens", "cut off")])
def test_an_anthropic_reply_that_is_not_an_answer_is_an_error(stop_reason, message):
    body = {"content": [{"type": "thinking", "thinking": ""}], "stop_reason": stop_reason, "usage": {}}
    respx.post("https://api.anthropic.com/v1/messages").mock(return_value=httpx.Response(200, json=body))
    with pytest.raises(LLMError, match=message):
        AnthropicChat("k", **NO_SLEEP).complete("x", prompt_version="v")


@respx.mock
def test_retries_on_429_then_succeeds():
    route = respx.post("https://api.openai.com/v1/chat/completions").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "0"}),
            httpx.Response(503),
            httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}], "usage": {}}),
        ]
    )
    assert OpenAIChat("k", max_retries=3, **NO_SLEEP).complete("x", prompt_version="v").text == "ok"
    assert route.call_count == 3


@respx.mock
def test_client_errors_fail_fast_and_exhaustion_raises():
    respx.post("https://api.anthropic.com/v1/messages").mock(return_value=httpx.Response(400, json={"error": "bad"}))
    with pytest.raises(LLMError):
        AnthropicChat("k", **NO_SLEEP).complete("x", prompt_version="v")
    route = respx.post("https://api.openai.com/v1/chat/completions").mock(return_value=httpx.Response(500))
    with pytest.raises(LLMError):
        OpenAIChat("k", max_retries=2, **NO_SLEEP).complete("x", prompt_version="v")
    assert route.call_count == 3


@respx.mock
def test_unexpected_shape_is_an_error():
    respx.post("https://api.openai.com/v1/chat/completions").mock(return_value=httpx.Response(200, json={"x": 1}))
    with pytest.raises(LLMError):
        OpenAIChat("k", **NO_SLEEP).complete("x", prompt_version="v")


@respx.mock
def test_metered_model_caches_by_prompt_version_and_counts_usage():
    route = respx.post("https://api.openai.com/v1/chat/completions").mock(
        return_value=httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 1000, "completion_tokens": 100},
            },
        )
    )
    meter = UsageMeter(price_input_per_mtok=1.0, price_output_per_mtok=2.0)
    model = MeteredChatModel(OpenAIChat("k", **NO_SLEEP), meter, MemoryCache())
    model.complete("same", prompt_version="v1")
    assert model.complete("same", prompt_version="v1").cached
    model.complete("same", prompt_version="v2")
    assert route.call_count == 2
    snap = meter.snapshot()
    assert snap["llm_calls"] == 2 and snap["cached_calls"] == 1
    assert snap["cost_usd"] == pytest.approx(2 * (1000 * 1.0 + 100 * 2.0) / 1_000_000)


@respx.mock
def test_openai_embedder():
    respx.post("https://api.openai.com/v1/embeddings").mock(
        return_value=httpx.Response(
            200, json={"data": [{"index": 1, "embedding": [0.0, 1.0]}, {"index": 0, "embedding": [1.0, 0.0]}]}
        )
    )
    vectors = OpenAIEmbedder("k", "text-embedding-3-small", 2, **NO_SLEEP).embed(["a", "b"])
    assert vectors == [[1.0, 0.0], [0.0, 1.0]]


def test_factory_picks_the_configured_provider():
    assert build_chat_model(Settings.from_env({}), UsageMeter()) is None
    model = build_chat_model(Settings.from_env({"ANTHROPIC_API_KEY": "k"}), UsageMeter())
    assert model.name == "anthropic:claude-sonnet-5-5"
    assert build_embedder(Settings.from_env({})).name.startswith("hashing")
    with pytest.raises(ValueError):
        build_chat_model(Settings.from_env({"LLM_PROVIDER": "openai"}), UsageMeter())
