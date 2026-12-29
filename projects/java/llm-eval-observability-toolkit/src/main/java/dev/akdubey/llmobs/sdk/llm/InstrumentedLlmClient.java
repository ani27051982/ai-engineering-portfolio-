package dev.akdubey.llmobs.sdk.llm;

import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.Span;
import dev.akdubey.llmobs.sdk.Tracer;
import java.util.Map;

/**
 * Wraps an {@link LlmProvider} so every call becomes an {@code llm} span with the OpenTelemetry GenAI
 * attributes (system, operation, request and response model, token usage, finish reasons), the route tag, the
 * prompt, the completion and the retrieved context. The span is a child of whatever span is current, so a call
 * made inside an agent step lands in the agent's trace. Failures are recorded on the span and rethrown.
 *
 * @author Animesh Kumar Dubey
 */
public final class InstrumentedLlmClient {

    private final LlmProvider provider;
    private final Tracer tracer;

    public InstrumentedLlmClient(LlmProvider provider, Tracer tracer) {
        this.provider = provider;
        this.tracer = tracer;
    }

    public LlmResponse chat(String route, LlmRequest request) {
        return chat(route, request, Map.of());
    }

    public LlmResponse chat(String route, LlmRequest request, Map<String, Object> extraAttributes) {
        Span span = tracer.startSpan("chat " + request.model(), "llm");
        span.setAttribute(Attr.GEN_AI_SYSTEM, provider.system())
                .setAttribute(Attr.GEN_AI_OPERATION, "chat")
                .setAttribute(Attr.GEN_AI_REQUEST_MODEL, request.model())
                .setAttribute(Attr.GEN_AI_REQUEST_MAX_TOKENS, request.maxTokens())
                .setAttribute(Attr.GEN_AI_REQUEST_TEMPERATURE,
                        provider.sendsTemperature() ? request.temperature() : null)
                .setAttribute(Attr.ROUTE, route)
                .setPrompt(request.prompt());
        if (request.context() != null) {
            span.addRetrievedContext(request.context());
        }
        extraAttributes.forEach(span::setAttribute);
        try (Span.Scope ignored = span.makeCurrent()) {
            LlmResponse response = provider.complete(request);
            span.setAttribute(Attr.GEN_AI_RESPONSE_MODEL, response.model())
                    .setAttribute(Attr.GEN_AI_INPUT_TOKENS, response.inputTokens())
                    .setAttribute(Attr.GEN_AI_OUTPUT_TOKENS, response.outputTokens())
                    .setAttribute(Attr.GEN_AI_FINISH_REASONS, response.finishReasons())
                    .setCompletion(response.text());
            return response;
        } catch (ProviderException e) {
            span.setError(e.errorType(), e.getMessage());
            throw e;
        } catch (RuntimeException e) {
            span.recordException(e);
            throw e;
        } finally {
            span.end();
        }
    }

    public Tracer tracer() {
        return tracer;
    }

    public LlmProvider provider() {
        return provider;
    }
}
