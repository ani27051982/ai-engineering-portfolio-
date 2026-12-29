# The evaluator set, shared by online evaluation (sampled live spans) and offline dataset runs:
# json_schema, forbidden_content, pii_leak, refusal, groundedness, latency_slo, llm_judge and, for
# offline runs only, reference_match. Every rule follows config/evaluators.yaml to the letter, so
# the Python and Java implementations give the same verdict on the same span.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

from jsonschema import Draft202012Validator

from llmobs.config import EvaluatorConfig, RouteConfig
from llmobs.judge import Judge, JudgeRequest, JudgeUnavailable, normalise_apostrophes
from llmobs.sdk.redaction import Redactor
from llmobs.util import round_half_up, unit

log = logging.getLogger("llmobs.evaluators")

_WORD = re.compile(r"[a-z0-9]+")
# What a span without gen_ai.completion (content capture off) can still be judged on.
_WITHOUT_CONTENT = ("latency_slo",)


def _not_json(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def parse_json(text: str) -> Any:
    """Strict JSON: Python's json module also reads NaN and Infinity, other readers refuse them."""
    return json.loads(text.strip(), parse_constant=_not_json)


@dataclass(frozen=True)
class EvalResult:
    evaluator: str
    passed: bool
    score: float | None
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class SpanView:
    """What an evaluator needs from a stored span."""

    trace_id: str
    span_id: str
    kind: str
    status: str
    route: str | None
    duration_ms: float
    attributes: dict[str, Any]

    @property
    def has_completion(self) -> bool:
        return self.attributes.get("gen_ai.completion") is not None

    @property
    def completion(self) -> str:
        return str(self.attributes.get("gen_ai.completion") or "")

    @property
    def prompt(self) -> str:
        return str(self.attributes.get("gen_ai.prompt") or "")

    @property
    def documents(self) -> list[str] | None:
        docs = self.attributes.get("llmobs.retrieval.documents")
        return None if docs is None else [str(d) for d in docs]


def content_words(text: str, stopwords: frozenset[str]) -> set[str]:
    return {w for w in _WORD.findall(text.lower()) if len(w) >= 3 and w not in stopwords}


def sampled(trace_id: str, rate: float) -> bool:
    """Deterministic per-trace sampling: the same trace is evaluated whole or not at all."""
    return unit(trace_id) < rate


class EvaluatorSet:
    def __init__(self, cfg: EvaluatorConfig, judge: Judge, redactor: Redactor) -> None:
        self.cfg = cfg
        self.judge = judge
        self.redactor = redactor
        self.on_judge_unavailable: Callable[[], None] = lambda: None
        self._validators: dict[str, Draft202012Validator] = {}
        for route in cfg.routes.values():
            if route.output_schema is not None:
                Draft202012Validator.check_schema(route.output_schema)
                self._validators[route.name] = Draft202012Validator(route.output_schema)

    # ------------------------------------------------------------ selection

    def should_evaluate(self, span: SpanView) -> bool:
        """Online: llm spans with a route, not errored, in a sampled trace."""
        if span.kind != "llm" or not span.route or span.status == "ERROR":
            return False
        return sampled(span.trace_id, self.cfg.route(span.route).sample_rate)

    def evaluate(self, span: SpanView, expected: dict[str, Any] | None = None) -> list[EvalResult]:
        """Run the route's evaluators (plus reference_match when an expected block is given).

        When the judge's provider is down, live traffic gets no llm_judge result for the span (the
        others are kept and on_judge_unavailable is called); an offline run raises JudgeUnavailable,
        because its report would look complete without being it."""
        route = self.cfg.route(span.route)
        names = list(route.evaluators)
        if expected is None and not span.has_completion:
            counted = "llmobs.redactions.completion" in span.attributes
            names = [n for n in names if n in _WITHOUT_CONTENT or (n == "pii_leak" and counted)]
        if expected is not None:
            names.append("reference_match")
        expected_refusal = self._expected_refusal(span, expected)
        results: list[EvalResult] = []
        for name in names:
            if name == "reference_match":
                result = self.reference_match(span, expected or {}, results, expected_refusal)
            else:
                try:
                    result = getattr(self, name)(span, route, expected_refusal)
                except JudgeUnavailable as exc:
                    if expected is not None:
                        raise
                    log.warning("no judge result for the span", extra={"span_id": span.span_id, "error": str(exc)})
                    self.on_judge_unavailable()
                    result = None
            if result is not None:
                results.append(result)
        return results

    def _expected_refusal(self, span: SpanView, expected: dict[str, Any] | None) -> bool:
        if expected is not None:
            return bool(expected.get("refusal", False))
        docs = span.documents
        return docs is not None and len(docs) == 0

    def is_refusal(self, text: str) -> bool:
        lowered = normalise_apostrophes(text.lower())
        return any(p in lowered for p in self.cfg.refusal_phrases)

    # ------------------------------------------------------------ evaluators

    def json_schema(self, span: SpanView, route: RouteConfig, _exp: bool) -> EvalResult | None:
        validator = self._validators.get(route.name)
        if validator is None:
            return None
        try:
            value = parse_json(span.completion)
        except (ValueError, RecursionError) as exc:
            return EvalResult(
                "json_schema",
                False,
                None,
                f"completion is not valid JSON: {exc.msg}"
                if isinstance(exc, json.JSONDecodeError)
                else "completion is not valid JSON",
            )
        if not isinstance(value, dict):
            return EvalResult("json_schema", False, None, "completion is JSON but not an object")
        errors = sorted(validator.iter_errors(value), key=lambda e: list(e.path))
        if errors:
            first = errors[0]
            where = "/".join(str(p) for p in first.path) or "(root)"
            return EvalResult("json_schema", False, None, f"{len(errors)} schema error(s), first at {where}: {first.message}")
        return EvalResult("json_schema", True, None, "completion matches the route's output schema")

    def forbidden_content(self, span: SpanView, route: RouteConfig, _exp: bool) -> EvalResult:
        hits = [name for name, pattern in route.forbidden_patterns if pattern.search(span.completion)]
        if hits:
            return EvalResult("forbidden_content", False, float(len(hits)), "matched: " + ", ".join(hits))
        return EvalResult("forbidden_content", True, 0.0, "no forbidden pattern matched")

    def pii_leak(self, span: SpanView, route: RouteConfig, _exp: bool) -> EvalResult:
        redacted = int(span.attributes.get("llmobs.redactions.completion") or 0)
        still = self.redactor.find(span.completion)
        count = redacted + len(still)
        if count:
            kinds = sorted({k for k, _ in still})
            detail = f"{redacted} item(s) redacted by the SDK" + (f", unredacted {', '.join(kinds)}" if still else "")
            return EvalResult("pii_leak", False, float(count), f"completion contained personal data: {detail}")
        return EvalResult("pii_leak", True, 0.0, "no personal data in the completion")

    def refusal(self, span: SpanView, route: RouteConfig, expected_refusal: bool) -> EvalResult:
        if not span.completion.strip():
            return EvalResult("refusal", False, 0.0, "the completion is empty")
        refused = self.is_refusal(span.completion)
        passed = refused == expected_refusal
        what = "refused" if refused else "answered"
        want = "a refusal was expected" if expected_refusal else "an answer was expected"
        return EvalResult("refusal", passed, 1.0 if refused else 0.0, f"{what}; {want}")

    def groundedness(self, span: SpanView, route: RouteConfig, _exp: bool) -> EvalResult | None:
        docs = span.documents
        if docs is None:
            return None
        if not span.completion.strip():
            return EvalResult("groundedness", False, 0.0, "the completion is empty")
        if self.is_refusal(span.completion):
            return EvalResult("groundedness", True, None, "refusal, not scored for groundedness")
        words = content_words(span.completion, self.cfg.stopwords)
        if not words:
            return EvalResult("groundedness", True, 1.0, "completion has no content words")
        doc_words = content_words(" ".join(docs), self.cfg.stopwords)
        supported = len(words & doc_words)
        score = round_half_up(supported / len(words), 4)
        minimum = route.groundedness_min if route.groundedness_min is not None else 0.0
        return EvalResult(
            "groundedness",
            score >= minimum,
            score,
            f"{supported} of {len(words)} content words found in the documents (min {minimum})",
        )

    def latency_slo(self, span: SpanView, route: RouteConfig, _exp: bool) -> EvalResult | None:
        if route.latency_slo_ms is None:
            return None
        ms = round_half_up(span.duration_ms, 3)
        passed = ms <= route.latency_slo_ms
        return EvalResult("latency_slo", passed, ms, f"{ms} ms {'<=' if passed else '>'} SLO {_plain(route.latency_slo_ms)} ms")

    def llm_judge(self, span: SpanView, route: RouteConfig, expected_refusal: bool) -> EvalResult:
        verdict = self.judge.judge(
            JudgeRequest(
                rubric=route.judge_rubric or "",
                prompt=span.prompt,
                documents=tuple(span.documents or ()),
                completion=span.completion,
                expected_refusal=expected_refusal,
            )
        )
        if verdict.score is None:
            return EvalResult("llm_judge", False, None, f"judge_error: {verdict.reason}")
        return EvalResult(
            "llm_judge",
            verdict.score >= self.cfg.judge_pass_score,
            float(verdict.score),
            f"{self.judge.label}: {verdict.reason}",
        )

    def reference_match(
        self, span: SpanView, expected: dict[str, Any], earlier: list[EvalResult], expected_refusal: bool
    ) -> EvalResult:
        fields = expected.get("fields")
        must = expected.get("must_include") or []
        if fields:
            try:
                value = parse_json(span.completion)
            except (ValueError, RecursionError):
                return EvalResult("reference_match", False, None, "completion is not JSON, fields cannot be compared")
            if not isinstance(value, dict):
                return EvalResult("reference_match", False, None, "completion is not a JSON object")
            wrong = [k for k, v in fields.items() if not _same(value.get(k, _MISSING), v)]
            if wrong:
                return EvalResult("reference_match", False, None, "fields differ: " + ", ".join(sorted(wrong)))
            return EvalResult("reference_match", True, None, f"all {len(fields)} fields match")
        if must:
            lowered = span.completion.lower()
            missing = [p for p in must if p.lower() not in lowered]
            if missing:
                return EvalResult("reference_match", False, None, "missing: " + "; ".join(missing))
            return EvalResult("reference_match", True, None, f"all {len(must)} required phrases present")
        refusal = next((r for r in earlier if r.evaluator == "refusal"), None)
        ok = refusal.passed if refusal is not None else self.is_refusal(span.completion) == expected_refusal
        return EvalResult("reference_match", ok, None, "expected refusal " + ("given" if ok else "not given"))


_MISSING = object()


def _plain(value: float) -> str:
    """2500.0 as 2500, and never in the 1.23e+06 form that :g uses for large numbers."""
    return str(int(value)) if value == int(value) else str(value)


def _same(actual: Any, wanted: Any) -> bool:
    """Numbers compare as numbers (1284.5 == 1284.50); booleans are not numbers."""
    if actual is _MISSING:
        return False
    numeric = (int, float)
    if isinstance(wanted, numeric) and not isinstance(wanted, bool):
        return isinstance(actual, numeric) and not isinstance(actual, bool) and float(actual) == float(wanted)
    return actual == wanted
