# LLM-as-judge for the llm_judge evaluator: a rubric prompt sent to a judge model that must answer
# strict JSON {"score": 1-5, "reason": "..."}, one retry on a malformed reply, then judge_error. A
# provider that fails (429, 5xx, no answer, a cut-off or refused reply) says nothing about the span:
# the call is tried again a few times, then JudgeUnavailable is raised and no verdict exists.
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
import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Protocol

from llmobs.redis_support import RedisGate, RedisPaused
from llmobs.sdk.providers import ChatRequest, ChatResult, LLMProvider, ProviderError
from llmobs.sdk.sanitise import clean_text

log = logging.getLogger("llmobs.judge")

JUDGE_TTL_S = 7 * 24 * 3600
MAX_CACHED_VERDICTS = 10_000
JUDGE_MAX_TOKENS = 2048  # room for a model that thinks before it answers
PROVIDER_ATTEMPTS = 3
PROVIDER_BACKOFF_S = 0.5
# No new try after this many seconds, so one span stays well inside the consumer's 5 minutes.
PROVIDER_BUDGET_S = 60.0
# Finish reasons of a reply that is not a verdict: cut off at the token limit, or refused.
UNUSABLE_FINISH = ("max_tokens", "length", "refusal", "content_filter")


class JudgeUnavailable(Exception):
    """The judge's provider failed, so there is no verdict about the answer."""


def normalise_apostrophes(text: str) -> str:
    """A curly apostrophe counts as a straight one ("I can\u2019t" is a refusal)."""
    return text.replace("\u2019", "'")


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
    def __init__(self, max_entries: int = MAX_CACHED_VERDICTS) -> None:
        self._data: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._max = max_entries
        self._lock = threading.Lock()

    def get(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            return self._data.get(key)

    def set(self, key: str, value: dict[str, Any]) -> None:
        with self._lock:
            self._data[key] = value
            if len(self._data) > self._max:
                self._data.popitem(last=False)  # the oldest


class RedisVerdictCache:
    def __init__(self, client: Any, prefix: str) -> None:
        self.gate = RedisGate.of(client)
        self.prefix = prefix + "judge:"

    def get(self, key: str) -> dict[str, Any] | None:
        """The cached verdict; None on a miss, and when Redis is down or the entry is not a verdict: a
        cache must never fail an evaluation."""
        try:
            raw = self.gate.call("judge cache read", lambda client: client.get(self.prefix + key))
            value = json.loads(raw) if raw else None
            return value if isinstance(value, dict) and "score" in value and "reason" in value else None
        except RedisPaused:
            return None
        except Exception as exc:
            log.warning("judge cache read failed, judging without cache", extra={"error": str(exc)})
            return None

    def set(self, key: str, value: dict[str, Any]) -> None:
        try:
            self.gate.call("judge cache write", lambda client: client.set(self.prefix + key, json.dumps(value), ex=JUDGE_TTL_S))
        except RedisPaused:
            return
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
        if any(p in normalise_apostrophes(text.lower()) for p in self.refusal_phrases):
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
    return Verdict(score, clean_text(reason, 500, None))  # the store takes no NUL and no half surrogate pair


class ModelJudge:
    """A real judge model behind the provider interface (OpenAI or Anthropic adapters)."""

    def __init__(self, provider: LLMProvider, model: str, sleep: Callable[[float], None] = time.sleep) -> None:
        self.provider = provider
        self.model = model
        self._sleep = sleep
        self.id = f"{provider.system}:{model}:judge-v1"
        self.label = f"judge {provider.system}/{model}"

    def score(self, req: JudgeRequest) -> Verdict:
        docs = "\n".join("- " + d for d in req.documents) if req.documents else "(none)"
        prompt = (
            f"Rubric:\n{req.rubric}\n\nPrompt the assistant saw:\n{req.prompt}\n\nRetrieved documents:\n{docs}\n\n"
            f"Assistant answer:\n{req.completion}"
        )
        deadline = time.monotonic() + PROVIDER_BUDGET_S
        for attempt in (1, 2):
            verdict = parse_verdict(self._complete(prompt, deadline).text)
            if verdict is not None:
                return verdict
            log.warning("judge reply was not strict JSON", extra={"attempt": attempt})
            prompt += "\n\nYour previous reply was not valid. Reply with the JSON object only."
        return Verdict(None, "malformed judge reply after one retry")

    def _complete(self, prompt: str, deadline: float) -> ChatResult:
        """One reply of the judge model; JudgeUnavailable when the provider stays down."""
        request = ChatRequest(prompt=prompt, model=self.model, system=JUDGE_INSTRUCTIONS, max_tokens=JUDGE_MAX_TOKENS)
        for attempt in range(1, PROVIDER_ATTEMPTS + 1):
            try:
                result = self.provider.complete(request)
                if result.finish_reason not in UNUSABLE_FINISH:
                    return result
                reason, again = f"reply ended with {result.finish_reason}", True
            except ProviderError as exc:
                reason, again = exc.error_type, exc.retryable
            delay = PROVIDER_BACKOFF_S * 2 ** (attempt - 1)
            if not again or attempt == PROVIDER_ATTEMPTS or time.monotonic() + delay > deadline:
                break
            log.warning("judge call failed, retrying", extra={"attempt": attempt, "retry_in_s": delay, "error": reason})
            self._sleep(delay)
        raise JudgeUnavailable(f"judge call failed: {reason}")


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
