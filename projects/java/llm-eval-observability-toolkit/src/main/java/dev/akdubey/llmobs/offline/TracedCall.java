package dev.akdubey.llmobs.offline;

import dev.akdubey.llmobs.sdk.Attr;
import dev.akdubey.llmobs.sdk.Span;
import dev.akdubey.llmobs.sdk.TimeSource;
import dev.akdubey.llmobs.sdk.Tracer;
import dev.akdubey.llmobs.sdk.UserIds;
import dev.akdubey.llmobs.sdk.llm.InstrumentedLlmClient;
import dev.akdubey.llmobs.sdk.llm.LlmRequest;
import dev.akdubey.llmobs.sdk.llm.ProviderException;
import dev.akdubey.llmobs.sdk.llm.StandInModel;
import dev.akdubey.llmobs.sdk.llm.StandInSpec;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs one dataset item through the instrumented SDK with the span shape of its app (see
 * {@code data/scenarios/demo_day.yaml}): support answers are an agent with a tool call and the model call, RAG
 * answers a chain with a retrieval step and the model call, extractions a single model call. Shared by the offline
 * runner and the demo traffic generator, so offline runs and live traffic produce the same kind of traces. Time is
 * simulated: the stand-in advances the clock by its latency instead of sleeping.
 *
 * @author Animesh Kumar Dubey
 */
public final class TracedCall {

    private final StandInSpec spec;
    private final Tracer tracer;
    private final TimeSource.Simulated clock;

    public TracedCall(StandInSpec spec, Tracer tracer, TimeSource.Simulated clock) {
        this.spec = spec;
        this.tracer = tracer;
        this.clock = clock;
    }

    /** One call's options: the nonce, the extra hints of a demo incident, the user and the extra span tags. */
    public record Options(String nonce, Map<String, String> incidentHints, String rawUser, Duration stepDuration,
                          Map<String, Object> llmAttributes) {
    }

    /** Whether the model call failed. The caller reads the spans from its exporter. */
    public record Outcome(boolean failed) {
    }

    /**
     * The offline run's shape (docs/contract.md, Clarifications): one trace per item with a single {@code llm}
     * span; {@code rag.answer} items attach their documents to it.
     */
    public Outcome runModelCallOnly(String variantName, DatasetItem item, Options o) {
        StandInModel model = new StandInModel(spec, variantName, clock::advance);
        return call(new InstrumentedLlmClient(model, tracer), item.route(), request(model, item, o), llmAttributes(o),
                null);
    }

    public Outcome run(String app, String variantName, DatasetItem item, Options o) {
        StandInModel model = new StandInModel(spec, variantName, clock::advance);
        InstrumentedLlmClient client = new InstrumentedLlmClient(model, tracer);
        String route = item.route();
        LlmRequest request = request(model, item, o);
        Map<String, Object> llmAttrs = llmAttributes(o);
        String parentKind = switch (route) {
            case "support.answer" -> "agent";
            case "rag.answer" -> "chain";
            default -> null;
        };
        if (parentKind == null) {
            return call(client, route, request, llmAttrs, null);
        }
        Span root = tracer.startSpan(("agent".equals(parentKind) ? "agent " : "rag ") + app, parentKind);
        root.setAttribute(Attr.ROUTE, route);
        if (o.rawUser() != null) {
            root.setUser(o.rawUser());
        }
        Outcome outcome;
        try (Span.Scope ignored = root.makeCurrent()) {
            Span step;
            if ("agent".equals(parentKind)) {
                step = tracer.startSpan("tool " + item.toolName(), "tool");
                step.setAttribute(Attr.TOOL_NAME, item.toolName());
                step.setCompletion(item.toolResult());
            } else {
                step = tracer.startSpan("retrieve kestrel-docs", "retrieval");
                step.addRetrievedContext(item.context());
            }
            clock.advance(o.stepDuration());
            step.end();
            outcome = call(client, route, request, llmAttrs, root);
        }
        clock.advance(Duration.ofMillis(5));
        root.end();
        return outcome;
    }

    private LlmRequest request(StandInModel model, DatasetItem item, Options o) {
        String route = item.route();
        List<String> docs = "rag.answer".equals(route) ? item.context() : null;
        String prompt = spec.prompt(route, item.input(), item.toolName(), item.toolResult(), docs);
        Map<String, String> hints = new LinkedHashMap<>();
        hints.put("item_id", item.id());
        hints.put("route", route);
        hints.put("reference", item.reference());
        hints.put("nonce", o.nonce());
        hints.putAll(o.incidentHints());
        return new LlmRequest(model.variant().model(), null, prompt, docs, 512, 0.0, hints);
    }

    private static Map<String, Object> llmAttributes(Options o) {
        Map<String, Object> llmAttrs = new LinkedHashMap<>(o.llmAttributes());
        if (o.rawUser() != null) {
            llmAttrs.put(Attr.USER, UserIds.pseudonymise(o.rawUser()));
        }
        return llmAttrs;
    }

    private Outcome call(InstrumentedLlmClient client, String route, LlmRequest request, Map<String, Object> attrs,
                         Span root) {
        try {
            client.chat(route, request, attrs);
            return new Outcome(false);
        } catch (ProviderException e) {
            if (root != null) {
                root.setError(e.errorType(), "model call failed");
            }
            return new Outcome(true);
        }
    }
}
