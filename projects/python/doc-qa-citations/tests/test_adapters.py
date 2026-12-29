# Author: Animesh Kumar Dubey

"""OpenAI and Anthropic adapters over a mocked HTTP transport, and provider selection."""

import json

import httpx
import numpy as np
import pytest

from docqa.config import Settings
from docqa.embeddings import EmbeddingError, HashingEmbedder, OpenAIEmbedder, build_embedder
from docqa.llm import AnthropicChat, LLMError, OpenAIChat, build_chat_client


def mock_client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_openai_chat_request_shape_and_parsing():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["auth"] = request.headers["authorization"]
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"choices": [{"message": {"content": "Answer [1]."}}]})

    chat = OpenAIChat("sk-test", base_url="http://llm.local/v1", client=mock_client(handler))
    assert chat.complete("system text", "user text") == "Answer [1]."
    assert seen["url"] == "http://llm.local/v1/chat/completions"
    assert seen["auth"] == "Bearer sk-test"
    assert seen["body"]["model"] == "gpt-4o-mini"
    assert seen["body"]["temperature"] == 0
    assert seen["body"]["messages"] == [
        {"role": "system", "content": "system text"},
        {"role": "user", "content": "user text"},
    ]


def test_anthropic_chat_request_shape_and_parsing():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = str(request.url)
        seen["headers"] = request.headers
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"content": [
            {"type": "text", "text": "Leave is 27 days [1]."},
            {"type": "text", "text": " More [2]."},
        ]})

    chat = AnthropicChat("ak-test", client=mock_client(handler))
    assert chat.complete("system text", "user text") == "Leave is 27 days [1]. More [2]."
    assert seen["url"] == "https://api.anthropic.com/v1/messages"
    assert seen["headers"]["x-api-key"] == "ak-test"
    assert seen["headers"]["anthropic-version"] == "2023-06-01"
    assert seen["body"]["model"] == "claude-sonnet-5-5"
    assert seen["body"]["system"] == "system text"
    assert seen["body"]["messages"] == [{"role": "user", "content": "user text"}]
    # refused by the current models; and their thinking counts towards max_tokens
    assert not {"temperature", "top_p", "top_k"} & seen["body"].keys()
    assert seen["body"]["max_tokens"] >= 4096


@pytest.mark.parametrize("chat_cls", [OpenAIChat, AnthropicChat])
def test_http_errors_raise_llm_error(chat_cls):
    client = mock_client(lambda request: httpx.Response(429, text="rate limited"))
    with pytest.raises(LLMError, match="429"):
        chat_cls("key", client=client).complete("s", "u")


def test_openai_embedder_batches_and_normalises():
    batches = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        batches.append(body)
        data = [{"index": i, "embedding": [float(len(t)), 0.0, 1.0]}
                for i, t in enumerate(body["input"])]
        return httpx.Response(200, json={"data": list(reversed(data))})

    embedder = OpenAIEmbedder("sk-test", base_url="http://emb.local/v1",
                              client=mock_client(handler), batch_size=2)
    matrix = embedder.embed(["a", "bbb", "cc"])
    assert [b["input"] for b in batches] == [["a", "bbb"], ["cc"]]
    assert batches[0]["model"] == "text-embedding-3-small"
    assert matrix.shape == (3, 3) and embedder.dim == 3
    assert np.allclose(np.linalg.norm(matrix, axis=1), 1.0)
    assert matrix[1, 0] > matrix[0, 0]  # order restored from "index"


def test_provider_selection():
    assert build_chat_client(Settings()) is None
    assert isinstance(build_chat_client(Settings(openai_api_key="k")), OpenAIChat)
    both = Settings(openai_api_key="k", anthropic_api_key="a")
    assert isinstance(build_chat_client(both), AnthropicChat)
    assert build_chat_client(Settings(anthropic_api_key="a", llm_provider="stub")) is None
    with pytest.raises(ValueError):
        build_chat_client(Settings(llm_provider="openai"))
    with pytest.raises(ValueError):
        Settings(llm_provider="other").resolved_llm_provider()
    assert isinstance(build_embedder(Settings()), HashingEmbedder)
    assert isinstance(build_embedder(Settings(openai_api_key="k")), OpenAIEmbedder)
    assert isinstance(build_embedder(Settings(openai_api_key="k", embeddings_provider="hashing")),
                      HashingEmbedder)


def test_settings_from_env(monkeypatch):
    monkeypatch.setenv("DOCQA_DB", "/tmp/x.db")
    monkeypatch.setenv("RRF_K", "10")
    monkeypatch.setenv("MIN_SUPPORT", "0.3")
    monkeypatch.setenv("OPENAI_BASE_URL", "http://proxy.local/v1/")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    s = Settings.from_env()
    assert (str(s.db_path), s.rrf_k, s.min_support) == ("/tmp/x.db", 10, 0.3)
    assert s.openai_base_url == "http://proxy.local/v1"


@pytest.mark.parametrize("stop_reason, content", [
    ("max_tokens", [{"type": "text", "text": "Leave is 27"}]),
    ("model_context_window_exceeded", []),
    ("refusal", []),
])
def test_a_cut_off_or_declined_anthropic_reply_is_an_error(stop_reason, content):
    client = mock_client(lambda request: httpx.Response(
        200, json={"content": content, "stop_reason": stop_reason}))
    with pytest.raises(LLMError, match="cut off|declined"):
        AnthropicChat("key", client=client).complete("s", "u")


@pytest.mark.parametrize("finish_reason", ["length", "content_filter"])
def test_a_cut_off_openai_reply_is_an_error(finish_reason):
    client = mock_client(lambda request: httpx.Response(200, json={"choices": [
        {"message": {"content": "Leave is"}, "finish_reason": finish_reason}]}))
    with pytest.raises(LLMError, match=finish_reason):
        OpenAIChat("key", client=client).complete("s", "u")


def _timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("timed out", request=request)


BROKEN = [_timeout, lambda request: httpx.Response(200, text="<html>gateway</html>"),
          lambda request: httpx.Response(200, json={"unexpected": True})]


@pytest.mark.parametrize("handler", BROKEN, ids=["timeout", "html", "shape"])
@pytest.mark.parametrize("chat_cls", [OpenAIChat, AnthropicChat])
def test_network_faults_and_odd_bodies_raise_llm_error(chat_cls, handler):
    with pytest.raises(LLMError):
        chat_cls("key", client=mock_client(handler)).complete("s", "u")


@pytest.mark.parametrize("handler", [
    *BROKEN, lambda request: httpx.Response(500, text="oops"),
    lambda request: httpx.Response(200, json={"data": []}),
], ids=["timeout", "html", "shape", "status", "count"])
def test_embedding_faults_raise_embedding_error(handler):
    with pytest.raises(EmbeddingError):
        OpenAIEmbedder("key", client=mock_client(handler)).embed(["text"])
