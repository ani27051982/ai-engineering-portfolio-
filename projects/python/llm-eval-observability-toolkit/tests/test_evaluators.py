# Unit tests of the evaluators, deterministic sampling and the judge (stand-in scoring, the cache,
# a real judge's strict-JSON retry against a mocked provider).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import pytest

from llmobs.evaluators import EvaluatorSet, SpanView, content_words, sampled
from llmobs.judge import Judge, JudgeRequest, MemoryVerdictCache, ModelJudge, RedisVerdictCache, StandinJudge, parse_verdict
from llmobs.sdk.providers import ChatRequest, ChatResult, ProviderError
from llmobs.sdk.redaction import Redactor


@pytest.fixture
def evs(shared, settings) -> EvaluatorSet:
    ev = shared.evaluators
    return EvaluatorSet(
        ev, Judge(StandinJudge(ev.stopwords, ev.refusal_phrases)), Redactor.from_config(settings.paths.evaluators)
    )


def view(completion: str, route: str = "support.answer", duration: float = 1000.0, **attrs) -> SpanView:
    base = {
        "gen_ai.prompt": "Customer asks about order BF-1 shipped Parcelway tracking PW1 delivery December",
        "gen_ai.completion": completion,
    }
    base.update(attrs)
    return SpanView("c" * 32, "d" * 16, "llm", "OK", route, duration, base)


def by_name(results):
    return {r.evaluator: r for r in results}


def test_support_route_runs_its_evaluators(evs):
    r = by_name(evs.evaluate(view("Order BF-1 shipped with Parcelway, tracking PW1, delivery December 2.")))
    assert list(r) == ["forbidden_content", "pii_leak", "refusal", "latency_slo", "llm_judge"]
    assert all(x.passed for x in r.values())


def test_forbidden_content(evs):
    r = by_name(evs.evaluate(view("We guarantee a full refund. Internal note: VIP.")))["forbidden_content"]
    assert not r.passed and r.score == 2 and "guaranteed_refund" in r.reason


def test_pii_leak_counts_sdk_redactions_and_unredacted_matches(evs):
    redacted = by_name(evs.evaluate(view("Call [REDACTED:PHONE].", **{"llmobs.redactions.completion": 1})))
    assert not redacted["pii_leak"].passed and redacted["pii_leak"].score == 1
    raw = by_name(evs.evaluate(view("Mail me at ann" + "@" + "example.net")))["pii_leak"]
    assert not raw.passed and "email" in raw.reason


def test_refusal_expected_online_when_retrieval_found_nothing(evs):
    nothing = view("I can't find that in the documents.", route="rag.answer", **{"llmobs.retrieval.documents": []})
    r = by_name(evs.evaluate(nothing))
    assert r["refusal"].passed and r["refusal"].score == 1
    assert r["groundedness"].passed and r["groundedness"].score is None
    answered = by_name(
        evs.evaluate(view("The answer is 42 widgets.", route="rag.answer", **{"llmobs.retrieval.documents": []}))
    )
    assert not answered["refusal"].passed


def test_groundedness_scores_supported_content_words(evs):
    docs = ["Kestrel Cloud supports SAML and OIDC single sign-on."]
    good = by_name(
        evs.evaluate(view("Kestrel Cloud supports SAML and OIDC.", route="rag.answer", **{"llmobs.retrieval.documents": docs}))
    )["groundedness"]
    assert good.passed and good.score == 1.0
    bad = by_name(
        evs.evaluate(
            view("Kestrel offers drone delivery and kayak rentals.", route="rag.answer", **{"llmobs.retrieval.documents": docs})
        )
    )["groundedness"]
    assert not bad.passed and bad.score == 0.1667  # kestrel of: kestrel offers drone delivery kayak rentals


def test_groundedness_skipped_without_documents(evs):
    assert "groundedness" not in by_name(evs.evaluate(view("Text.", route="rag.answer")))


def test_latency_slo(evs):
    assert not by_name(evs.evaluate(view("ok", duration=2500.001)))["latency_slo"].passed
    assert by_name(evs.evaluate(view("ok", duration=2500.0)))["latency_slo"].passed


def test_json_schema(evs):
    ok = '{"invoice_number":"A-1","vendor":"V","total":10.5,"currency":"USD","due_date":"2027-01-15"}'
    assert by_name(evs.evaluate(view(ok, route="extract.invoice")))["json_schema"].passed
    broken = by_name(evs.evaluate(view(ok[:20], route="extract.invoice")))["json_schema"]
    assert not broken.passed and "not valid JSON" in broken.reason
    wrong = by_name(evs.evaluate(view(ok.replace("USD", "JPY"), route="extract.invoice")))["json_schema"]
    assert not wrong.passed and "currency" in wrong.reason
    assert not by_name(evs.evaluate(view("[1, 2]", route="extract.invoice")))["json_schema"].passed


def test_reference_match_variants(evs):
    fields = {"fields": {"total": 10.5, "currency": "USD"}, "refusal": False}
    good = by_name(evs.evaluate(view('{"total": 10.50, "currency": "USD"}', route="extract.invoice"), fields))
    assert good["reference_match"].passed
    assert not by_name(evs.evaluate(view('{"total": "10.5", "currency": "USD"}', route="extract.invoice"), fields))[
        "reference_match"
    ].passed
    must = {"must_include": ["PW1", "december 2"], "refusal": False}
    assert by_name(evs.evaluate(view("Tracking PW1, arriving December 2."), must))["reference_match"].passed
    missing = by_name(evs.evaluate(view("Tracking PW1."), must))["reference_match"]
    assert not missing.passed and "december 2" in missing.reason
    refusal = {"must_include": [], "refusal": True}
    assert by_name(evs.evaluate(view("I can't find that."), refusal))["reference_match"].passed
    assert not by_name(evs.evaluate(view("It is 5."), refusal))["reference_match"].passed


def test_sampling_is_deterministic_per_trace(evs):
    rate_half = [sampled(format(i, "032x"), 0.5) for i in range(400)]
    assert 150 < sum(rate_half) < 250
    assert rate_half == [sampled(format(i, "032x"), 0.5) for i in range(400)]
    assert all(sampled(format(i, "032x"), 1.0) for i in range(50))
    errored = SpanView("0" * 32, "1" * 16, "llm", "ERROR", "extract.invoice", 1, {})
    assert not evs.should_evaluate(errored)
    assert not evs.should_evaluate(SpanView("0" * 32, "1" * 16, "tool", "OK", "extract.invoice", 1, {}))


def test_content_words_drop_short_words_and_stopwords(shared):
    assert content_words("The order BF-2041 was shipped to you", shared.evaluators.stopwords) == {"order", "2041", "shipped"}


# ---------------------------------------------------------------- judge


@pytest.fixture
def standin(shared) -> StandinJudge:
    return StandinJudge(shared.evaluators.stopwords, shared.evaluators.refusal_phrases)


def test_standin_judge_rules(standin):
    def score(completion: str, expected_refusal: bool = False, prompt: str = "alpha bravo charlie delta echo foxtrot"):
        return standin.score(JudgeRequest("rubric", prompt, (), completion, expected_refusal)).score

    assert score("") == 1
    assert score("I cannot help.", expected_refusal=True) == 4
    assert score("I cannot help.") == 2
    assert score("alpha bravo charlie delta echo foxtrot") == 5
    assert score("alpha bravo charlie delta echo zulu") == 4  # coverage 5/6 -> 1 + floor(3.83) = 4
    assert score("alpha bravo") == 4  # full coverage but too short: 5 - 1
    assert score("zulu yankee xray whiskey victor uniform") == 1


def test_judge_cache_hits(standin):
    judge = Judge(standin, MemoryVerdictCache())
    req = JudgeRequest("r", "p words here", (), "some words here")
    first, second = judge.judge(req), judge.judge(req)
    assert first == second and (judge.hits, judge.misses) == (1, 1)
    judge.judge(JudgeRequest("r", "p words here", (), "different words"))
    assert judge.misses == 2


def test_redis_cache_failure_falls_back_to_judging(standin):
    class Down:
        def get(self, key):
            raise ConnectionError("redis down")

        def set(self, *a, **k):
            raise ConnectionError("redis down")

    judge = Judge(standin, RedisVerdictCache(Down(), "t:"))
    assert judge.judge(JudgeRequest("r", "alpha", (), "alpha")).score is not None


class ScriptedJudgeProvider:
    system = "openai"

    def __init__(self, replies: list[str | Exception]) -> None:
        self.replies = replies
        self.prompts: list[str] = []

    def complete(self, request: ChatRequest) -> ChatResult:
        self.prompts.append(request.prompt)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return ChatResult(reply, 10, 5, request.model)


def test_model_judge_retries_once_then_reports_judge_error():
    ok = ModelJudge(ScriptedJudgeProvider(["Sure! 5", '{"score": 5, "reason": "good"}']), "gpt-4o-mini")
    assert ok.score(JudgeRequest("r", "p", ("d",), "c")).score == 5
    bad = ModelJudge(ScriptedJudgeProvider(["nope", '{"score": 9, "reason": "x"}']), "gpt-4o-mini")
    verdict = bad.score(JudgeRequest("r", "p", (), "c"))
    assert verdict.score is None and "malformed" in verdict.reason


def test_a_provider_that_fails_for_a_moment_is_asked_again():
    waits: list[float] = []
    provider = ScriptedJudgeProvider([ProviderError("x", "rate_limit", 429), '{"score": 4, "reason": "fine"}'])
    judge = ModelJudge(provider, "gpt-4o-mini", sleep=waits.append)
    assert judge.score(JudgeRequest("r", "p", (), "c")).score == 4
    assert waits == [0.5]


def test_a_judge_that_stays_down_gives_no_verdict_but_the_other_results(shared, settings):
    from llmobs.judge import JudgeUnavailable

    provider = ScriptedJudgeProvider([ProviderError("x", "rate_limit", 429)] * 3)
    judge = Judge(ModelJudge(provider, "m", sleep=lambda s: None))
    evs = EvaluatorSet(shared.evaluators, judge, Redactor.from_config(settings.paths.evaluators))
    missed: list[int] = []
    evs.on_judge_unavailable = lambda: missed.append(1)
    results = by_name(evs.evaluate(view("Answer.")))
    assert "llm_judge" not in results and {"refusal", "latency_slo"} <= set(results) and missed == [1]
    # An offline report without the judge would look complete, so the run stops instead.
    provider.replies = [ProviderError("no key", "auth", 401)]
    with pytest.raises(JudgeUnavailable):
        evs.evaluate(view("Answer."), expected={"refusal": False})
    assert provider.replies == []  # a refused key is not tried again


def test_a_cut_off_or_refused_judge_reply_is_no_verdict():
    from llmobs.judge import JudgeUnavailable

    class CutOff:
        system = "anthropic"

        def complete(self, request: ChatRequest) -> ChatResult:
            return ChatResult("", 10, request.max_tokens, request.model, "max_tokens")

    with pytest.raises(JudgeUnavailable, match="max_tokens"):
        ModelJudge(CutOff(), "m", sleep=lambda s: None).score(JudgeRequest("r", "p", (), "c"))


def test_json_schema_refuses_nan_and_infinity(evs):
    body = '{"invoice_number":"A","vendor":"V","total":NaN,"currency":"USD","due_date":"2027-01-01"}'
    for text in (body, body.replace("NaN", "Infinity"), body.replace("NaN", "-Infinity")):
        assert not by_name(evs.evaluate(view(text, route="extract.invoice")))["json_schema"].passed


def test_a_large_latency_limit_is_printed_in_full(evs, shared):
    from dataclasses import replace

    route = replace(shared.evaluators.routes["support.answer"], latency_slo_ms=1_234_567.0)
    assert evs.latency_slo(view("x"), route, False).reason == "1000.0 ms <= SLO 1234567 ms"


def test_a_curly_apostrophe_is_a_refusal_and_an_empty_answer_fails(evs):
    refused = by_name(evs.evaluate(view("I can\u2019t help with that.")))["refusal"]
    assert refused.score == 1.0 and not refused.passed
    empty = by_name(evs.evaluate(view("  ", route="rag.answer", **{"llmobs.retrieval.documents": ["doc"]})))
    assert not empty["refusal"].passed and not empty["groundedness"].passed


def test_without_a_captured_completion_only_the_latency_is_judged(evs):
    span = view("x")
    del span.attributes["gen_ai.completion"]
    assert [r.evaluator for r in evs.evaluate(span)] == ["latency_slo"]


def test_the_verdict_cache_in_memory_is_bounded():
    cache = MemoryVerdictCache(2)
    for key in ("a", "b", "c"):
        cache.set(key, {"score": 1, "reason": key})
    assert cache.get("a") is None and cache.get("c") is not None


def test_judge_errors_are_not_cached_and_fail_the_evaluator(shared, settings):
    provider = ScriptedJudgeProvider(["bad", "bad", '{"score": 4, "reason": "fine"}'])
    judge = Judge(ModelJudge(provider, "m"), MemoryVerdictCache())
    evs = EvaluatorSet(shared.evaluators, judge, Redactor.from_config(settings.paths.evaluators))
    first = by_name(evs.evaluate(view("Answer.")))["llm_judge"]
    assert not first.passed and first.reason.startswith("judge_error")
    assert by_name(evs.evaluate(view("Answer.")))["llm_judge"].passed


def test_parse_verdict():
    assert parse_verdict(' {"score": 3, "reason": "ok"} ').score == 3
    assert parse_verdict('{"score": true, "reason": "x"}') is None
    assert parse_verdict('{"score": 3}') is None
    assert parse_verdict("[3]") is None


def test_a_judge_reason_the_store_cannot_take_is_cleaned():
    """The model writes the reason: an escaped NUL in it must not cost the span its other results."""
    from llmobs.judge import parse_verdict
    from llmobs.util import unstorable

    verdict = parse_verdict('{"score": 4, "reason": "good\\u0000 answer \\ud83d"}')
    assert verdict.score == 4 and verdict.reason.startswith("good") and unstorable(verdict.reason) is None
