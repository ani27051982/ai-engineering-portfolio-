# Author: Animesh Kumar Dubey

"""LLM-as-judge parsing and retry, and the deterministic stand-in judge."""

import pytest

from evalh.judge import LLMJudge, StandInJudge, parse_verdict
from evalh.llm import LLMError, LLMResponse
from evalh.suite import JudgeSpec

SPEC = JudgeSpec(rubric="Mentions the `30 days` window.", reference="Returns are accepted within 30 days of delivery.")


class ScriptedLLM:
    label = "scripted"

    def __init__(self, *replies):
        self.replies = list(replies)
        self.calls = []

    def complete(self, system, messages, tools=None, **kw):
        self.calls.append(list(messages))
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return LLMResponse(reply)


def test_parse_verdict_strict_and_fenced():
    assert parse_verdict('{"score": 4, "reason": "good"}') == (4, "good")
    assert parse_verdict('```json\n{"score": 2, "reason": "misses policy"}\n```') == (2, "misses policy")
    for bad in ('{"score": 6, "reason": "x"}', '{"score": "4", "reason": "x"}', '{"score": true, "reason": "x"}',
                '{"score": 3}', "[1, 2]"):
        with pytest.raises(ValueError):
            parse_verdict(bad)


def test_llm_judge_first_try():
    llm = ScriptedLLM('{"score": 5, "reason": "complete"}')
    result = LLMJudge(llm).grade(SPEC, "What is the policy?", "30 days.")
    assert (result.score, result.error, result.attempts) == (5, None, 1)
    prompt = llm.calls[0][0]["content"]
    assert "Rubric:" in prompt and "Reference answer:" in prompt and "Agent answer:\n30 days." in prompt


def test_llm_judge_retries_once_after_malformed_output():
    llm = ScriptedLLM("Score: 4/5, nice answer", '{"score": 4, "reason": "fine"}')
    result = LLMJudge(llm).grade(SPEC, "q", "a")
    assert (result.score, result.attempts, result.error) == (4, 2, None)
    assert llm.calls[1][-1]["content"].startswith("Your reply was not valid")


def test_llm_judge_marks_judge_error_after_two_bad_replies():
    result = LLMJudge(ScriptedLLM("nope", '{"score": 9, "reason": "x"}')).grade(SPEC, "q", "a")
    assert result.score is None and result.error.startswith("judge_error: malformed verdict twice")


def test_llm_judge_provider_failure_is_judge_error():
    result = LLMJudge(ScriptedLLM(LLMError("HTTP 500"))).grade(SPEC, "q", "a")
    assert result.score is None and "HTTP 500" in result.error


def test_stand_in_judge_scores_overlap_and_terms():
    judge = StandInJudge()
    good = judge.grade(SPEC, "q", "Returns are accepted within 30 days of delivery.")
    bad = judge.grade(SPEC, "q", "You can return anything within 90 days.")
    assert good.score == 5 and "rubric terms 1/1" in good.reason
    assert bad.score <= 2 and "missing: 30 days" in bad.reason
    assert "not a model" in judge.label
    assert judge.grade(JudgeSpec(rubric="no terms"), "q", "a").error.startswith("judge_error")
