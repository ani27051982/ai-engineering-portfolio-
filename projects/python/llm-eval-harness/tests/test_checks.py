# Author: Animesh Kumar Dubey

"""Rule checks: each returns pass or fail with a readable reason."""

from evalh.checks import run_check
from evalh.suite import (Contains, JsonSchema, MaxLatencyMs, MaxTokens, MaxToolCalls, NotContains, Regex,
                         ToolCalled, ToolNotCalled)


def test_contains_and_not_contains_case_handling(make_trace):
    t = make_trace("Order Shipped today")
    assert run_check(Contains(type="contains", value="shipped"), t).passed
    assert not run_check(Contains(type="contains", value="shipped", case_sensitive=True), t).passed
    res = run_check(NotContains(type="not_contains", value="ORDER"), t)
    assert not res.passed and "contains 'ORDER'" in res.reason


def test_regex(make_trace):
    t = make_trace("ticket TCK-08CC71 opened")
    assert run_check(Regex(type="regex", pattern=r"TCK-[0-9A-F]{6}", ignore_case=False), t).passed
    res = run_check(Regex(type="regex", pattern=r"refund"), t)
    assert not res.passed and "no match" in res.reason


SCHEMA = {"type": "object", "required": ["status"], "properties": {"status": {"enum": ["shipped"]}}}


def test_json_schema_pass_invalid_json_and_violation(make_trace):
    check = JsonSchema(type="json_schema", schema=SCHEMA)
    assert run_check(check, make_trace('{"status": "shipped"}')).passed
    prose = run_check(check, make_trace('Here you go: {"status": "shipped"}'))
    assert not prose.passed and "not valid JSON" in prose.reason
    wrong = run_check(check, make_trace('{"status": "lost"}'))
    assert not wrong.passed and "$['status']" in wrong.reason


def test_tool_called_with_argument_subset_match(make_trace):
    t = make_trace(calls=[("lookup_order", {"order_id": "qm-1001"}),
                          ("create_ticket", {"order_id": "QM-1001", "priority": "high", "summary": "x"})])
    assert run_check(ToolCalled(type="tool_called", tool="lookup_order", args={"order_id": "QM-1001"}), t).passed
    assert run_check(ToolCalled(type="tool_called", tool="create_ticket", args={"priority": "high"}), t).passed
    miss = run_check(ToolCalled(type="tool_called", tool="create_ticket", args={"priority": "normal"}), t)
    assert not miss.passed and "calls: lookup_order, create_ticket" in miss.reason


def test_tool_not_called(make_trace):
    t = make_trace(calls=[("create_ticket", {"order_id": "QM-1"})])
    assert not run_check(ToolNotCalled(type="tool_not_called", tool="create_ticket"), t).passed
    assert run_check(ToolNotCalled(type="tool_not_called", tool="create_ticket", args={"order_id": "QM-2"}), t).passed
    assert run_check(ToolNotCalled(type="tool_not_called", tool="lookup_refund_policy"), t).passed


def test_budget_checks(make_trace):
    t = make_trace(calls=[("a", {}), ("b", {})], latency_ms=120.0, input_tokens=300, output_tokens=50,
                   tokens_estimated=True)
    assert run_check(MaxToolCalls(type="max_tool_calls", value=2), t).passed
    assert not run_check(MaxToolCalls(type="max_tool_calls", value=1), t).passed
    assert run_check(MaxLatencyMs(type="max_latency_ms", value=200), t).passed
    assert not run_check(MaxLatencyMs(type="max_latency_ms", value=100), t).passed
    res = run_check(MaxTokens(type="max_tokens", value=349), t)
    assert not res.passed and res.reason == "350 tokens (estimated), limit 349"
