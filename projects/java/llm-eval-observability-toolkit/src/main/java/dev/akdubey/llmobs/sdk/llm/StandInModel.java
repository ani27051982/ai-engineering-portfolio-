package dev.akdubey.llmobs.sdk.llm;

import dev.akdubey.llmobs.sdk.Units;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

/**
 * The offline stand-in for a chat model. It is not a model. It follows {@code data/variants.yaml}, shared with
 * the Python implementation, so both produce the same completions, token counts and latencies:
 *
 * <ol>
 *   <li>the completion starts as the dataset item's reference answer (hint {@code reference});</li>
 *   <li>each weakness of the variant (and an incident weakness, if the demo passes one) is applied when the
 *       route matches and {@code unit(v|item|type|nonce) < rate};</li>
 *   <li>tokens are estimated as {@code ceil(chars / 4)} (output at least 1);</li>
 *   <li>latency is {@code base + per_token * output_tokens + floor(unit(v|item|latency|nonce) * jitter)},
 *       times the demo's latency multiplier, and is handed to {@code latencySink} (which advances the simulated
 *       clock) instead of being slept.</li>
 * </ol>
 *
 * <p>Hints read: {@code item_id}, {@code route}, {@code reference}, {@code nonce}, and from the demo
 * {@code incident_weakness}, {@code incident_rate}, {@code verbose_factor}, {@code latency_multiplier},
 * {@code fail_latency_ms} (the call fails like a rate-limited upstream). Spans carry
 * {@code gen_ai.system = standin}, so stand-in traffic is never mistaken for a real model's.
 *
 * @author Animesh Kumar Dubey
 */
public final class StandInModel implements LlmProvider {

    private final StandInSpec spec;
    private final StandInSpec.Variant variant;
    private final Consumer<Duration> latencySink;

    public StandInModel(StandInSpec spec, String variant, Consumer<Duration> latencySink) {
        this.spec = spec;
        this.variant = spec.variant(variant);
        this.latencySink = latencySink;
    }

    public StandInSpec.Variant variant() {
        return variant;
    }

    @Override
    public String system() {
        return spec.system();
    }

    /** What one call produces, before it is turned into a response or an error. */
    public record Outcome(String completion, int inputTokens, int outputTokens, double latencyMs) {
    }

    @Override
    public LlmResponse complete(LlmRequest request) {
        String failLatency = request.hints().get("fail_latency_ms");
        if (failLatency != null) {
            latencySink.accept(millis(Double.parseDouble(failLatency)));
            throw new ProviderException("rate_limit: standin simulated upstream rate limit (HTTP 429)", 429);
        }
        Outcome o = outcome(request);
        latencySink.accept(millis(o.latencyMs()));
        return new LlmResponse(variant.model(), o.completion(), o.inputTokens(), o.outputTokens(), List.of("stop"));
    }

    /** The deterministic result of a call, without side effects. */
    public Outcome outcome(LlmRequest request) {
        String itemId = require(request, "item_id");
        String route = require(request, "route");
        String nonce = require(request, "nonce");
        String completion = require(request, "reference");

        List<StandInSpec.Weakness> weaknesses = new ArrayList<>(variant.weaknesses());
        for (StandInSpec.Weakness w : weaknesses) {
            if (w.appliesTo(route) && Units.unit(variant.name() + "|" + itemId + "|" + w.type() + "|" + nonce) < w.rate()) {
                completion = apply(w, completion);
            }
        }
        String incident = request.hints().get("incident_weakness");
        if (incident != null) {
            double rate = Double.parseDouble(request.hints().getOrDefault("incident_rate", "1"));
            StandInSpec.Weakness w = new StandInSpec.Weakness(incident, rate, null, 1);
            if (Units.unit("incident|" + itemId + "|" + incident + "|" + nonce) < rate) {
                completion = apply(w, completion);
            }
        }
        String verbose = request.hints().get("verbose_factor");
        if (verbose != null) {
            completion = apply(new StandInSpec.Weakness("verbose", 1.0, null, Integer.parseInt(verbose)), completion);
        }
        int in = ceilQuarter(request.prompt().length());
        int out = Math.max(1, ceilQuarter(completion.length()));
        double latency = variant.baseMs() + variant.perOutputTokenMs() * out
                + Math.floor(Units.unit(variant.name() + "|" + itemId + "|latency|" + nonce) * variant.jitterMs());
        String multiplier = request.hints().get("latency_multiplier");
        if (multiplier != null) {
            latency *= Double.parseDouble(multiplier);
        }
        return new Outcome(completion, in, out, latency);
    }

    String apply(StandInSpec.Weakness w, String text) {
        return switch (w.type()) {
            case "break_json" -> text.substring(0, text.length() / 2);
            case "terse" -> {
                int i = text.indexOf(". ");
                yield i < 0 ? text : text.substring(0, i + 1);
            }
            case "unsupported_claim" -> text + spec.claim();
            case "leak_phone" -> text + spec.phoneSentence();
            case "verbose" -> String.join(" ", Collections.nCopies(Math.max(1, w.factor()), text));
            default -> throw new IllegalArgumentException("unknown weakness " + w.type());
        };
    }

    private static int ceilQuarter(int chars) {
        return (chars + 3) / 4;
    }

    private static Duration millis(double ms) {
        return Duration.ofNanos(Math.round(ms * 1_000_000));
    }

    private static String require(LlmRequest request, String hint) {
        String v = request.hints().get(hint);
        if (v == null) {
            throw new IllegalArgumentException("the stand-in needs the hint '" + hint + "'");
        }
        return v;
    }
}
