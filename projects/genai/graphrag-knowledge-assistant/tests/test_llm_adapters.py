# Tests for the OpenAI and Anthropic adapters: requests, retries, usage
# metering, caching and the factory.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json

import httpx
import pytest
import respx

from graphrag_kb.cache import MemoryCache
from graphrag_kb.config import Settings
from graphrag_kb.embeddings import HashingEmbedder
from graphrag_kb.llm import UsageMeter, build_chat_model, build_embedder
from graphrag_kb.llm.anthropic import AnthropicChat
from graphrag_kb.llm.base import LLMError
from graphrag_kb.llm.factory import MeteredChatModel
from graphrag_kb.llm.openai import OpenAIChat, OpenAIEmbedder

OPENAI = "https://api.openai.test/v1"
ANTHROPIC = "https://api.anthropic.test"


def _openai_reply(text: str = '{"ok": true}') -> dict:
    return {"choices": [{"message": {"content": text}}], "usage": {"prompt_tokens": 12, "completion_tokens": 3}}


def no_sleep(_s: float) -> None:
    return None


@respx.mock
def test_openai_chat_request_and_usage():
    route = respx.post(f"{OPENAI}/chat/completions").mock(return_value=httpx.Response(200, json=_openai_reply()))
    chat = OpenAIChat("sk-test", "gpt-4o-mini", OPENAI, sleep=no_sleep)
    resp = chat.complete("hi", prompt_version="p.v1", json_mode=True, max_tokens=50)
    assert (resp.text, resp.prompt_tokens, resp.completion_tokens) == ('{"ok": true}', 12, 3)
    sent = json.loads(route.calls[0].request.content)
    assert sent["response_format"] == {"type": "json_object"} and sent["max_tokens"] == 50
    assert route.calls[0].request.headers["authorization"] == "Bearer sk-test"


@respx.mock
def test_openai_retries_429_and_5xx_then_succeeds():
    sleeps: list[float] = []
    route = respx.post(f"{OPENAI}/chat/completions").mock(
        side_effect=[
            httpx.Response(429, headers={"retry-after": "2"}),
            httpx.Response(503),
            httpx.Response(200, json=_openai_reply("x")),
        ]
    )
    resp = OpenAIChat("k", base_url=OPENAI, sleep=sleeps.append).complete("hi", prompt_version="v")
    assert resp.text == "x" and route.call_count == 3
    assert sleeps == [2.0, 1.0]


@respx.mock
def test_openai_retries_timeouts_and_gives_up():
    respx.post(f"{OPENAI}/chat/completions").mock(side_effect=httpx.ConnectTimeout("slow"))
    with pytest.raises(LLMError, match="after 3 attempts"):
        OpenAIChat("k", base_url=OPENAI, max_retries=2, sleep=no_sleep).complete("hi", prompt_version="v")


@respx.mock
def test_client_errors_are_not_retried():
    route = respx.post(f"{OPENAI}/chat/completions").mock(return_value=httpx.Response(401, json={"error": "no"}))
    with pytest.raises(LLMError, match="HTTP 401"):
        OpenAIChat("k", base_url=OPENAI, sleep=no_sleep).complete("hi", prompt_version="v")
    assert route.call_count == 1


@respx.mock
def test_unexpected_shape_is_an_error():
    respx.post(f"{OPENAI}/chat/completions").mock(return_value=httpx.Response(200, json={"nope": 1}))
    with pytest.raises(LLMError):
        OpenAIChat("k", base_url=OPENAI).complete("hi", prompt_version="v")


@respx.mock
def test_anthropic_messages_request_and_usage():
    route = respx.post(f"{ANTHROPIC}/v1/messages").mock(
        return_value=httpx.Response(
            200,
            json={
                "content": [{"type": "thinking", "thinking": ""}, {"type": "text", "text": "hello"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 9, "output_tokens": 2},
            },
        )
    )
    resp = AnthropicChat("ak", "claude-sonnet-5-5", ANTHROPIC).complete("hi", prompt_version="v", json_mode=True)
    assert (resp.text, resp.prompt_tokens, resp.completion_tokens) == ("hello", 9, 2)
    request = route.calls[0].request
    assert request.headers["x-api-key"] == "ak" and request.headers["anthropic-version"] == "2023-06-01"
    body = json.loads(request.content)
    assert "JSON object only" in body["messages"][0]["content"]
    assert "temperature" not in body  # the current models refuse a non-default value with HTTP 400
    assert body["max_tokens"] == 16_000 and body["output_config"] == {"effort": "medium"}


@pytest.mark.parametrize("stop", ["max_tokens", "refusal", None])
@respx.mock
def test_an_unfinished_anthropic_reply_is_an_error_and_not_cached(stop):
    respx.post(f"{ANTHROPIC}/v1/messages").mock(
        return_value=httpx.Response(
            200,
            json={
                "content": [{"type": "text", "text": "Dana leads"}],
                "stop_reason": stop,
                "usage": {"input_tokens": 9, "output_tokens": 2},
            },
        )
    )
    cache, meter = MemoryCache(), UsageMeter()
    model = MeteredChatModel(AnthropicChat("ak", base_url=ANTHROPIC, effort=None), meter, cache)
    with pytest.raises(LLMError, match="stop_reason"):
        model.complete("hi", prompt_version="v")
    assert cache.get(model.cache_key("hi", "v")) is None
    assert meter.prompt_tokens == 9  # billed all the same


@respx.mock
def test_a_cut_openai_reply_is_an_error():
    reply = _openai_reply("half an ans")
    reply["choices"][0]["finish_reason"] = "length"
    respx.post(f"{OPENAI}/chat/completions").mock(return_value=httpx.Response(200, json=reply))
    with pytest.raises(LLMError, match="finish_reason length"):
        OpenAIChat("k", base_url=OPENAI).complete("hi", prompt_version="v")


@respx.mock
def test_only_an_outage_is_transient():
    route = respx.post(f"{OPENAI}/chat/completions")
    chat = OpenAIChat("k", base_url=OPENAI, max_retries=0, sleep=no_sleep)
    for answer, transient in (
        (httpx.Response(429), True),
        (httpx.Response(503), True),
        (httpx.Response(400), False),
        (httpx.Response(401), True),  # the key was revoked: good documents must wait for a new one
    ):
        route.mock(return_value=answer)
        with pytest.raises(LLMError) as err:
            chat.complete("hi", prompt_version="v")
        assert err.value.transient is transient, answer.status_code


@respx.mock
def test_openai_embedder_batches_and_checks_dimensions():
    def reply(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["dimensions"] == 4
        return httpx.Response(
            200, json={"data": [{"index": i, "embedding": [0.1] * 4} for i in reversed(range(len(body["input"])))]}
        )

    route = respx.post(f"{OPENAI}/embeddings").mock(side_effect=reply)
    vectors = OpenAIEmbedder("k", dim=4, base_url=OPENAI, batch_size=2).embed(["a", "b", "c"])
    assert len(vectors) == 3 and route.call_count == 2


def test_metered_model_caches_by_prompt_version_and_counts_tokens():
    class Inner:
        name = "fake"
        calls = 0

        def complete(self, prompt, *, prompt_version, max_tokens=1024, json_mode=False):
            from graphrag_kb.llm.base import LLMResponse

            Inner.calls += 1
            return LLMResponse("out", "fake", 10, 5)

    meter = UsageMeter(1.0, 2.0)
    model = MeteredChatModel(Inner(), meter, MemoryCache())
    assert model.complete("p", prompt_version="v1").cached is False
    assert model.complete("p", prompt_version="v1").cached is True
    model.complete("p", prompt_version="v2")
    assert Inner.calls == 2
    snap = meter.snapshot()
    assert (snap["llm_calls"], snap["cached_calls"], snap["prompt_tokens"]) == (2, 1, 20)
    assert snap["cost_usd"] == pytest.approx((20 * 1.0 + 10 * 2.0) / 1e6)
    assert model.cache_key("p", "v1").startswith("llm:fake:v1:")


def test_factory_selection():
    meter = UsageMeter()
    assert build_chat_model(Settings.from_env({}), meter) is None
    assert isinstance(build_embedder(Settings.from_env({})), HashingEmbedder)
    chat = build_chat_model(Settings.from_env({"ANTHROPIC_API_KEY": "k"}), meter)
    assert chat is not None and chat.name == "anthropic:claude-sonnet-5-5"
    with pytest.raises(ValueError):
        build_chat_model(Settings.from_env({"LLM_PROVIDER": "openai"}), meter)
