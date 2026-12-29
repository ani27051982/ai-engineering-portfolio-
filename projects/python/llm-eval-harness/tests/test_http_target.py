# Author: Animesh Kumar Dubey

"""HTTP target over a mocked transport."""

import json

import httpx
import pytest

from evalh.suite import CaseInput
from evalh.targets import HttpTarget


def test_posts_case_and_parses_trace():
    seen = {}

    def handler(request):
        seen["url"] = str(request.url)
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"output": "Order shipped.",
                                         "tool_calls": [{"name": "lookup_order", "args": {"order_id": "QM-1001"}}],
                                         "usage": {"input_tokens": 90, "output_tokens": 12}})

    target = HttpTarget("http://agent.local/chat", transport=httpx.MockTransport(handler))
    trace = target.run(CaseInput(message="Where is QM-1001?", context={"tier": "gold"}), 42, case_id="c1")
    assert seen["body"] == {"case_id": "c1", "message": "Where is QM-1001?", "context": {"tier": "gold"}, "seed": 42}
    assert trace.output == "Order shipped." and trace.tool_calls[0].args == {"order_id": "QM-1001"}
    assert (trace.input_tokens, trace.output_tokens, trace.tokens_estimated) == (90, 12, False)
    assert trace.error is None and trace.latency_ms >= 0


def test_errors_and_missing_usage():
    bad = HttpTarget("http://a/chat", transport=httpx.MockTransport(lambda r: httpx.Response(502, text="x")))
    assert bad.run(CaseInput(message="hi"), 1).error == "HTTP 502 from http://a/chat"
    shape = HttpTarget("http://a/chat", transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"x": 1})))
    assert "no string field 'output'" in shape.run(CaseInput(message="hi"), 1).error
    plain = HttpTarget("http://a/chat", transport=httpx.MockTransport(
        lambda r: httpx.Response(200, json={"output": "hello there"})))
    trace = plain.run(CaseInput(message="hi"), 1)
    assert trace.tokens_estimated and trace.output_tokens == 3 and trace.tool_calls == []


@pytest.mark.parametrize(("extra", "reason"), [
    ({"tool_calls": [{"name": "t", "args": "order_id=1"}]}, "tool_calls[0].args is not an object"),
    ({"tool_calls": ["t"]}, "tool_calls[0] is not an object with a string 'name'"),
    ({"tool_calls": {"name": "t"}}, "'tool_calls' is not a list"),
    ({"usage": {"input_tokens": "many", "output_tokens": 1}}, "usage.input_tokens is not a token count"),
    ({"usage": {"input_tokens": 1, "output_tokens": 2**40}}, "usage.output_tokens is not a token count"),
])
def test_a_malformed_answer_is_an_error_of_the_trial(extra, reason):
    """Not an empty list: a tool_not_called check must not pass because the calls could not be read."""
    target = HttpTarget("http://a/chat", transport=httpx.MockTransport(
        lambda r: httpx.Response(200, json={"output": "ok", **extra})))
    assert target.run(CaseInput(message="hi"), 1).error.startswith(f"malformed response: {reason}")
