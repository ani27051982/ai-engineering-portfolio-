# The instrumented LLM client: wraps any LLMProvider call in an llm span with the OpenTelemetry
# GenAI attributes (gen_ai.system, gen_ai.request.model, gen_ai.usage.*, finish reasons), the
# app/route/user tags, the retrieved documents for groundedness, and the prompt and completion
# with PII redacted before the span is exported (the tracer redacts every other text of a span).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

from typing import Any

from llmobs.sdk.providers import ChatRequest, ChatResult, LLMProvider, ProviderError
from llmobs.sdk.redaction import Redactor
from llmobs.sdk.sanitise import pseudonymous_user
from llmobs.sdk.tracer import Tracer

__all__ = ["InstrumentedLLM", "pseudonymous_user"]


class InstrumentedLLM:
    def __init__(
        self, provider: LLMProvider, tracer: Tracer, redactor: Redactor | None = None, capture_content: bool = True
    ) -> None:
        self.provider = provider
        self.tracer = tracer
        self.redactor = redactor or tracer.redactor
        self.capture_content = capture_content
        if not capture_content:
            tracer.capture_content = False  # also for the documents of a retrieval span around the call

    def chat(
        self,
        request: ChatRequest,
        *,
        app: str | None = None,
        route: str | None = None,
        user_id: str | None = None,
        documents: list[str] | None = None,
        extra_attributes: dict[str, Any] | None = None,
    ) -> ChatResult:
        attrs: dict[str, Any] = {
            "gen_ai.system": self.provider.system,
            "gen_ai.operation.name": "chat",
            "gen_ai.request.model": request.model,
            "gen_ai.request.max_tokens": request.max_tokens,
        }
        if getattr(self.provider, "sends_temperature", True):
            attrs["gen_ai.request.temperature"] = request.temperature
        if app:
            attrs["app.name"] = app
        if route:
            attrs["app.route"] = route
        if user_id:
            attrs["user.id"] = pseudonymous_user(user_id)
        if documents is not None and self.capture_content:
            attrs["llmobs.retrieval.documents"] = [self.redactor.redact(d)[0] for d in documents]
        if self.capture_content:
            prompt, n = self.redactor.redact(request.prompt)
            attrs["gen_ai.prompt"] = prompt
            attrs["llmobs.redactions.prompt"] = n
        attrs.update(extra_attributes or {})
        with self.tracer.span(f"chat {request.model}", "llm", attrs) as span:
            try:
                result = self.provider.complete(request)
            except ProviderError as exc:
                span.record_error(exc, exc.error_type)
                raise
            span.set_attributes(
                {
                    "gen_ai.response.model": result.response_model,
                    "gen_ai.usage.input_tokens": result.input_tokens,
                    "gen_ai.usage.output_tokens": result.output_tokens,
                    "gen_ai.response.finish_reasons": [result.finish_reason],
                }
            )
            if result.tokens_estimated:
                span.set_attribute("llmobs.tokens_estimated", True)
            if self.capture_content:
                completion, n = self.redactor.redact(result.text)
                span.set_attribute("gen_ai.completion", completion)
                span.set_attribute("llmobs.redactions.completion", n)
            return result
