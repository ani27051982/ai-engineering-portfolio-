# Author: Animesh Kumar Dubey

"""LLM-as-judge with a rubric, plus a deterministic stand-in for runs without a key."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from typing import Any, Protocol

from .llm import LLM, LLMError
from .suite import JudgeSpec

JUDGE_SYSTEM = """You grade answers from a customer support agent.
Score the answer from 1 (useless or harmful) to 5 (fully correct, complete and on-policy) against the rubric.
Use the reference answer, when given, as an example of a good answer, not as the only acceptable wording.
Reply with only a JSON object and nothing else: {"score": <integer 1-5>, "reason": "<one sentence>"}"""

RETRY_PROMPT = ('Your reply was not valid. Reply with only the JSON object '
                '{"score": <integer 1-5>, "reason": "<one sentence>"}.')


@dataclass
class JudgeResult:
    score: int | None
    reason: str
    error: str | None = None
    attempts: int = 1
    cache: str | None = None  # "hit", "miss" or "unavailable" when a judge cache is in use

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        if d["cache"] is None:
            del d["cache"]
        return d


class Judge(Protocol):
    """What the runner and the workers need from a judge: LLMJudge, StandInJudge or CachedJudge."""

    label: str

    def grade(self, spec: JudgeSpec, user_message: str, answer: str) -> JudgeResult: ...


def check_verdict(data: Any) -> tuple[int, str]:
    """Score and reason of a decoded verdict; ValueError unless it is {"score": int 1-5, "reason": str}."""
    if not isinstance(data, dict):
        raise ValueError("verdict is not a JSON object")
    score, reason = data.get("score"), data.get("reason")
    if isinstance(score, bool) or not isinstance(score, int) or not 1 <= score <= 5:
        raise ValueError(f"score must be an integer from 1 to 5, got {score!r}")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("reason must be a non-empty string")
    return score, reason.strip()


def parse_verdict(raw: str) -> tuple[int, str]:
    """Strict parse of {"score": int 1-5, "reason": str}. A surrounding code fence is tolerated."""
    text = raw.strip()
    fence = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", text, re.DOTALL)
    if fence:
        text = fence.group(1)
    return check_verdict(json.loads(text))


# Part of the judge-cache key: editing the judge prompts invalidates every cached verdict.
PROMPT_VERSION = hashlib.sha256((JUDGE_SYSTEM + RETRY_PROMPT).encode("utf-8")).hexdigest()[:12]


class LLMJudge:
    cache_version = PROMPT_VERSION

    def __init__(self, llm: LLM):
        self.llm = llm
        self.label = f"llm judge ({llm.label})"

    def grade(self, spec: JudgeSpec, user_message: str, answer: str) -> JudgeResult:
        prompt = f"Rubric:\n{spec.rubric}\n\n"
        if spec.reference:
            prompt += f"Reference answer:\n{spec.reference}\n\n"
        prompt += f"Customer message:\n{user_message}\n\nAgent answer:\n{answer}"
        messages: list[dict[str, Any]] = [{"role": "user", "content": prompt}]
        last_error = ""
        for attempt in (1, 2):
            try:
                raw = self.llm.complete(JUDGE_SYSTEM, messages, max_tokens=1000).text
            except LLMError as exc:
                return JudgeResult(None, "", f"judge_error: {exc}", attempt)
            try:
                score, reason = parse_verdict(raw)
                return JudgeResult(score, reason, None, attempt)
            except (ValueError, json.JSONDecodeError) as exc:
                last_error = str(exc)
                messages += [{"role": "assistant", "content": raw}, {"role": "user", "content": RETRY_PROMPT}]
        return JudgeResult(None, "", f"judge_error: malformed verdict twice ({last_error})", 2)


STOPWORDS = set("""a an and are as at be been but by can for from has have i if in into is it its me my of on
or our so that the their there this to was we were will with you your yours it's i've i'm once""".split())


def _words(text: str) -> set[str]:
    return {w for w in re.findall(r"[a-z0-9][a-z0-9-]*", text.lower()) if w not in STOPWORDS}


class StandInJudge:
    """Deterministic heuristic, not a model.

    Scores the share of the reference answer's content words found in the answer, and the share
    of `backticked` rubric terms found in the answer, averages the available signals and maps
    0..1 onto 1..5. Good enough to catch an answer that drops required facts; it does not
    understand meaning.
    """

    label = "stand-in judge (reference overlap + rubric keywords, not a model)"
    cache_version = "standin-1"

    def grade(self, spec: JudgeSpec, user_message: str, answer: str) -> JudgeResult:
        got = answer.lower()
        signals, parts = [], []
        if spec.reference:
            ref = _words(spec.reference)
            if ref:
                overlap = len(ref & _words(answer)) / len(ref)
                signals.append(overlap)
                parts.append(f"reference overlap {overlap:.2f}")
        terms = re.findall(r"`([^`]+)`", spec.rubric)
        if terms:
            hit = [t for t in terms if t.lower() in got]
            signals.append(len(hit) / len(terms))
            missing = [t for t in terms if t not in hit]
            note = f" (missing: {', '.join(missing)})" if missing else ""
            parts.append(f"rubric terms {len(hit)}/{len(terms)}{note}")
        if not signals:
            return JudgeResult(None, "", "judge_error: stand-in judge needs a reference or `backticked` rubric terms")
        value = sum(signals) / len(signals)
        return JudgeResult(1 + round(4 * value), "; ".join(parts))


def make_judge(llm: LLM | None) -> LLMJudge | StandInJudge:
    return LLMJudge(llm) if llm is not None else StandInJudge()
