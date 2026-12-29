package dev.akdubey.llmobs.evals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.sdk.llm.LlmProvider;
import dev.akdubey.llmobs.sdk.llm.LlmRequest;
import dev.akdubey.llmobs.sdk.llm.LlmResponse;
import dev.akdubey.llmobs.sdk.llm.ProviderException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * LLM-as-judge with a real provider: sends the rubric, the prompt, the documents and the completion, and expects
 * strict JSON {@code {"score": 1-5, "reason": "..."}}. A malformed reply is retried once; a second one is an error
 * verdict ({@code judge_error}), never a guessed score. A provider failure (connection, timeout, 429, 5xx, a cut-off
 * or refused reply) is no statement about the completion: it is tried {@value #CALLS} times with a short back-off
 * and then reported as {@link JudgeUnavailableException}. Only used when configured; tests use a mocked transport.
 *
 * @author Animesh Kumar Dubey
 */
public final class ModelJudge implements Judge {

    private static final Logger log = LoggerFactory.getLogger(ModelJudge.class);
    private static final String SYSTEM = "You are a strict evaluator of AI assistant answers. "
            + "Reply with one JSON object only: {\"score\": <integer 1-5>, \"reason\": \"<one sentence>\"}.";

    /** Calls for one reply while the provider fails. */
    static final int CALLS = 3;
    /** Room for a thinking model to think and still answer. */
    private static final int MAX_TOKENS = 2048;
    private static final Set<String> INCOMPLETE = Set.of("max_tokens", "length", "refusal", "content_filter");

    private final LlmProvider provider;
    private final String model;
    private final Duration firstBackoff;
    private final Duration budget;
    private final ObjectMapper json = new ObjectMapper();

    /** Waits 0.5 and 1 s between calls, and starts no new call for a span after 30 s. */
    public ModelJudge(LlmProvider provider, String model) {
        this(provider, model, Duration.ofMillis(500), Duration.ofSeconds(30));
    }

    /** @param budget no further call starts after this time, so a hanging provider cannot hold a consumer for long */
    ModelJudge(LlmProvider provider, String model, Duration firstBackoff, Duration budget) {
        this.provider = provider;
        this.model = model;
        this.firstBackoff = firstBackoff;
        this.budget = budget;
    }

    @Override
    public String id() {
        return provider.system() + ":" + model;
    }

    static String rubricPrompt(String rubric, String prompt, List<String> documents, String completion) {
        StringBuilder sb = new StringBuilder("Rubric:\n").append(rubric).append("\n\nPrompt the assistant received:\n")
                .append(prompt == null ? "" : prompt).append("\n\nRetrieved documents:\n");
        if (documents == null || documents.isEmpty()) {
            sb.append("(none)\n");
        } else {
            documents.forEach(d -> sb.append("- ").append(d).append('\n'));
        }
        return sb.append("\nAssistant answer:\n").append(completion == null ? "" : completion)
                .append("\n\nScore the answer with the rubric.").toString();
    }

    @Override
    public JudgeVerdict judge(String rubric, String prompt, List<String> documents, String completion,
                              boolean expectRefusal) {
        LlmRequest request = new LlmRequest(model, SYSTEM, rubricPrompt(rubric, prompt, documents, completion), null,
                MAX_TOKENS, 0.0, Map.of());
        long deadline = System.nanoTime() + budget.toNanos();
        for (int attempt = 1; attempt <= 2; attempt++) {
            JudgeVerdict v = parse(call(request, deadline));
            if (v != null) {
                return v;
            }
            log.warn("judge reply is not valid JSON attempt={} judge={}", attempt, id());
        }
        return new JudgeVerdict(null, "judge_error", true);
    }

    /** The text of a complete reply. */
    private String call(LlmRequest request, long deadline) {
        Duration backoff = firstBackoff;
        for (int n = 1; ; n++) {
            String failure;
            RuntimeException cause = null;
            boolean retry = true;
            try {
                LlmResponse r = provider.complete(request);
                if (r.finishReasons().stream().noneMatch(INCOMPLETE::contains)) {
                    return r.text();
                }
                failure = "incomplete reply " + r.finishReasons();
            } catch (ProviderException e) {
                failure = e.getMessage();
                cause = e;
                // Another 4xx (wrong key, unknown model) will not get better by asking again.
                retry = e.status() == 0 || e.status() == 408 || e.status() == 429 || e.status() >= 500;
            }
            log.warn("judge call failed call={} judge={} error={}", n, id(), failure);
            if (!retry || n >= CALLS || System.nanoTime() + backoff.toNanos() >= deadline) {
                throw new JudgeUnavailableException("judge " + id() + ": " + failure, cause);
            }
            try {
                Thread.sleep(backoff);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new JudgeUnavailableException("judge " + id() + ": interrupted", e);
            }
            backoff = backoff.multipliedBy(2);
        }
    }

    JudgeVerdict parse(String text) {
        try {
            JsonNode n = json.readTree(text.strip());
            if (!n.isObject() || !n.path("score").isIntegralNumber() || !n.path("reason").isTextual()) {
                return null;
            }
            int score = n.path("score").asInt();
            if (score < 1 || score > 5) {
                return null;
            }
            return new JudgeVerdict(score, n.path("reason").asText(), false);
        } catch (Exception e) {
            return null;
        }
    }
}
