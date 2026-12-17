# LLM-as-judge for the llm_judge evaluator: a rubric prompt sent to a judge model that must answer
# strict JSON {"score": 1-5, "reason": "..."}, one retry on a malformed reply, then judge_error.
# The offline stand-in judge (not a model) scores by content-word coverage as written in
# config/evaluators.yaml. Verdicts are cached by a SHA-256 of everything the judge saw, in Redis
# when REDIS_URL is set and in memory otherwise; a cache failure never fails an evaluation.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import hashlib
import json
import logging
import threading
from dataclasses import dataclass
from typing import Any, Protocol

from llmobs.sdk.providers import ChatRequest, LLMProvider, ProviderError

log = logging.getLogger("llmobs.judge")

JUDGE_TTL_S = 7 * 24 * 3600


@dataclass(frozen=True)
class JudgeRequest:
    rubric: str
    prompt: str
    documents: tuple[str, ...]
    completion: str
    expected_refusal: bool = False


@dataclass(frozen=True)
class Verdict:
    score: int | None  # None: judge_error
    reason: str


class VerdictCache(Protocol):
    def get(self, key: str) -> dict[str, Any] | None: ...

    def set(self, key: str, value: dict[str, Any]) -> None: ...


class MemoryVerdictCache:
    def __init__(self) -> None:
        self._data: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            return self._data.get(key)

    def set(self, key: str, value: dict[str, Any]) -> None:
        with self._lock:
            self._data[key] = value


class RedisVerdictCache:
    def __init__(self, client: Any, prefix: str) -> None:
        self.client = client
        self.prefix = prefix + "judge:"

    def get(self, key: str) -> dict[str, Any] | None:
        try:
            raw = self.client.get(self.prefix + key)
        except Exception as exc:  # Redis down: judge directly, a cache must never fail an evaluation
            log.warning("judge cache read failed, judging without cache", extra={"error": str(exc)})
            return None
        return json.loads(raw) if raw else None

    def set(self, key: str, value: dict[str, Any]) -> None:
        try:
            self.client.set(self.prefix + key, json.dumps(value), ex=JUDGE_TTL_S)
        except Exception as exc:
            log.warning("judge cache write failed", extra={"error": str(exc)})


class StandinJudge:
    """Deterministic scorer standing in for a judge model; labelled as not a model everywhere."""

    id = "standin-judge-v1"
    label = "stand-in judge (not a model)"

    def __init__(self, stopwords: frozenset[str], refusal_phrases: tuple[str, ...]) -> None:
        self.stopwords = stopwords
        self.refusal_phrases = refusal_phrases

    def score(self, req: JudgeRequest) -> Verdict:
        from llmobs.evaluators import content_words

        text = req.completion
        if not text.strip():
            return Verdict(1, "empty completion")
        if any(p in text.lower() for p in self.refusal_phrases):
            return (
                Verdict(4, "appropriate refusal")
                if req.expected_refusal
                else Verdict(2, "refused although an answer was expected")
            )
        c = content_words(text, self.stopwords)
        s = content_words(req.prompt + " " + " ".join(req.documents), self.stopwords)
        if not c:
            covered, total, score = 0, 0, 5
        else:
            covered, total = len(c & s), len(c)
            # 1 + floor(4 * coverage + 0.5) in integers, so no float rounding can differ between languages.
            score = 1 + (8 * covered + total) // (2 * total)
        short = total < 6  # the config's rule, including a completion with no content words
        if short:
            score -= 1
        score = max(1, score)
        reason = f"{covered} of {total} content words supported by the prompt and documents"
        return Verdict(score, reason + ("; too short to help" if short else ""))


JUDGE_INSTRUCTIONS = (
    "You are grading an AI assistant's answer. Apply the rubric and reply with one JSON object only, "
    'exactly {"score": <integer 1 to 5>, "reason": "<one sentence>"}, nothing else.'
)


def parse_verdict(text: str) -> Verdict | None:
    try:
        data = json.loads(text.strip())
    except (json.JSONDecodeError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    score, reason = data.get("score"), data.get("reason")
    if isinstance(score, bool) or not isinstance(score, int) or not 1 <= score <= 5 or not isinstance(reason, str):
        return None
    return Verdict(score, reason[:500])


class ModelJudge:
    """A real judge model behind the provider interface (OpenAI or Anthropic adapters)."""

    def __init__(self, provider: LLMProvider, model: str) -> None:
        self.provider = provider
        self.model = model
        self.id = f"{provider.system}:{model}:judge-v1"
        self.label = f"judge {provider.system}/{model}"

    def score(self, req: JudgeRequest) -> Verdict:
        docs = "\n".join("- " + d for d in req.documents) if req.documents else "(none)"
        prompt = (
            f"Rubric:\n{req.rubric}\n\nPrompt the assistant saw:\n{req.prompt}\n\nRetrieved documents:\n{docs}\n\n"
            f"Assistant answer:\n{req.completion}"
        )
        for attempt in (1, 2):
            try:
                result = self.provider.complete(
                    ChatRequest(prompt=prompt, model=self.model, system=JUDGE_INSTRUCTIONS, max_tokens=200)
                )
            except ProviderError as exc:
                return Verdict(None, f"judge call failed: {exc.error_type}")
            verdict = parse_verdict(result.text)
            if verdict is not None:
                return verdict
            log.warning("judge reply was not strict JSON", extra={"attempt": attempt})
            prompt += "\n\nYour previous reply was not valid. Reply with the JSON object only."
        return Verdict(None, "malformed judge reply after one retry")


class Judge:
    """Cache in front of a scorer (stand-in or model)."""

    def __init__(self, scorer: StandinJudge | ModelJudge, cache: VerdictCache | None = None) -> None:
        self.scorer = scorer
        self.cache = cache or MemoryVerdictCache()
        self.hits = 0
        self.misses = 0

    @property
    def label(self) -> str:
        return self.scorer.label

    def key(self, req: JudgeRequest) -> str:
        # Everything the verdict depends on; the expected-refusal flag is what the stand-in reads
        # in place of the rubric's "declines when ..." clause.
        parts = [
            self.scorer.id,
            req.rubric,
            req.prompt,
            json.dumps(list(req.documents)),
            req.completion,
            str(req.expected_refusal),
        ]
        return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()

    def judge(self, req: JudgeRequest) -> Verdict:
        key = self.key(req)
        cached = self.cache.get(key)
        if cached is not None:
            self.hits += 1
            return Verdict(cached["score"], cached["reason"])
        self.misses += 1
        verdict = self.scorer.score(req)
        if verdict.score is not None:  # only valid verdicts are cached, so a judge error is retried later
            self.cache.set(key, {"score": verdict.score, "reason": verdict.reason})
        return verdict
