# Unit tests for the OpenAI and Anthropic chat adapters and the OpenAI and Voyage embedding
# adapters, all over httpx.MockTransport: no request leaves the process.
#
# Author: Animesh Kumar Dubey

import json

import httpx
import numpy as np
import pytest

from regrag.embeddings import (
    EmbeddingError,
    HashingEmbedder,
    OpenAIEmbedder,
    VoyageEmbedder,
    build_embedder,
    embed_query,
)
from regrag.generate import ExtractiveGenerator, LLMGenerator, build_generator
from regrag.llm import AnthropicChat, LLMError, OpenAIChat

from ..conftest import offline_settings


def _transport(handler):
    seen = []

    def wrap(request: httpx.Request):
        seen.append(request)
        return handler(request)

    return httpx.MockTransport(wrap), seen


def test_openai_chat_request_and_reply():
    t, seen = _transport(lambda r: httpx.Response(200, json={"choices": [{"message": {"content": "{}"}}]}))
    chat = OpenAIChat("sk-test", "gpt-4o-mini", "https://api.example.test/v1", transport=t)
    assert chat.complete("sys", "user") == "{}"
    body = json.loads(seen[0].content)
    assert seen[0].url.path == "/v1/chat/completions" and seen[0].headers["authorization"] == "Bearer sk-test"
    assert body["temperature"] == 0 and body["response_format"] == {"type": "json_object"}
    assert body["messages"][0] == {"role": "system", "content": "sys"}


def test_anthropic_chat_request_and_reply():
    reply = {"content": [{"type": "text", "text": "{\"refused\": true"}, {"type": "text", "text": "}"}]}
    t, seen = _transport(lambda r: httpx.Response(200, json=reply))
    chat = AnthropicChat("key", "claude-sonnet-5-5", "https://anthropic.example.test", transport=t)
    assert chat.complete("sys", "user") == '{"refused": true}'
    body = json.loads(seen[0].content)
    assert seen[0].url.path == "/v1/messages" and seen[0].headers["x-api-key"] == "key"
    assert seen[0].headers["anthropic-version"] == "2023-06-01"
    assert body["system"] == "sys" and body["model"] == "claude-sonnet-5-5"
    # current models refuse sampling parameters with 400, and thinking counts toward max_tokens
    assert "temperature" not in body and body["max_tokens"] >= 8000


def test_anthropic_reads_text_blocks_and_refuses_unusable_replies():
    def ask(reply):
        t, _ = _transport(lambda r: httpx.Response(200, json=reply))
        return AnthropicChat("key", transport=t).complete("s", "u")

    text = {"type": "text", "text": "{}"}
    assert ask({"content": [{"type": "thinking", "thinking": "hm"}, text], "stop_reason": "end_turn"}) == "{}"
    for reply in ({"content": [text], "stop_reason": "max_tokens"}, {"content": [text], "stop_reason": "refusal"},
                  {"content": [{"type": "thinking", "thinking": "hm"}], "stop_reason": "something_new"},
                  {"content": [], "stop_reason": "end_turn"}):
        with pytest.raises(LLMError, match="no usable text"):
            ask(reply)


@pytest.mark.parametrize("cls", [OpenAIChat, AnthropicChat])
def test_chat_errors_become_llm_errors(cls):
    for handler in (lambda r: httpx.Response(500, json={}), lambda r: httpx.Response(200, json={"nope": 1}),
                    lambda r: (_ for _ in ()).throw(httpx.ConnectError("down"))):
        t, _ = _transport(handler)
        with pytest.raises(LLMError):
            cls("k", transport=t).complete("s", "u")


def test_openai_embedder_orders_and_normalises():
    def handler(r):
        body = json.loads(r.content)
        assert body["dimensions"] == 4
        return httpx.Response(200, json={"data": [{"index": 1, "embedding": [0, 3, 0, 4]},
                                                  {"index": 0, "embedding": [2, 0, 0, 0]}]})

    t, _ = _transport(handler)
    m = OpenAIEmbedder("k", "text-embedding-3-small", "https://e.test/v1", dim=4, transport=t).embed(["a", "b"])
    assert np.allclose(m, [[1, 0, 0, 0], [0, 0.6, 0, 0.8]])


def test_voyage_embedder_and_shape_check():
    t, seen = _transport(lambda r: httpx.Response(200, json={"data": [{"index": 0, "embedding": [1, 0]}]}))
    with pytest.raises(EmbeddingError):
        VoyageEmbedder("k", "voyage-3.5-lite", "https://v.test/v1", dim=4, transport=t).embed(["a"])
    assert json.loads(seen[0].content)["output_dimension"] == 4


def test_voyage_questions_are_sent_as_queries():
    t, seen = _transport(lambda r: httpx.Response(200, json={"data": [
        {"index": i, "embedding": [1, 0]} for i in range(len(json.loads(r.content)["input"]))]}))
    v = VoyageEmbedder("k", "voyage-3.5-lite", "https://v.test/v1", dim=2, transport=t)
    v.embed(["policy text"])
    assert embed_query(v, "a question").shape == (2,)
    assert [json.loads(r.content)["input_type"] for r in seen] == ["document", "query"]
    # a provider without a query form embeds the question like any text
    assert np.array_equal(embed_query(HashingEmbedder(16), "a b"), HashingEmbedder(16).embed(["a b"])[0])


def test_builders_pick_the_configured_provider():
    s = offline_settings()
    assert isinstance(build_generator(s), ExtractiveGenerator)
    assert build_embedder(s).name == "hashing-stand-in-384"
    llm = build_generator(s.with_(generator="anthropic", anthropic_api_key="k"))
    assert isinstance(llm, LLMGenerator) and llm.name == "anthropic:claude-sonnet-5-5"
    with pytest.raises(EmbeddingError):
        build_embedder(s.with_(embedder="openai"))
