package dev.akdubey.llmobs.evals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.sdk.llm.LlmProvider;
import dev.akdubey.llmobs.sdk.llm.LlmRequest;
import dev.akdubey.llmobs.sdk.llm.LlmResponse;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * LLM-as-judge with a real provider: sends the rubric, the prompt, the documents and the completion, and expects
 * strict JSON {@code {"score": 1-5, "reason": "..."}}. A malformed reply is retried once; a second failure is an
 * error verdict ({@code judge_error}), never a guessed score. Only used when configured; tests use a mocked
 * transport.
 *
 * @author Animesh Kumar Dubey
 */
public final class ModelJudge implements Judge {

    private static final Logger log = LoggerFactory.getLogger(ModelJudge.class);
    private static final String SYSTEM = "You are a strict evaluator of AI assistant answers. "
            + "Reply with one JSON object only: {\"score\": <integer 1-5>, \"reason\": \"<one sentence>\"}.";

    private final LlmProvider provider;
    private final String model;
    private final ObjectMapper json = new ObjectMapper();

    public ModelJudge(LlmProvider provider, String model) {
        this.provider = provider;
        this.model = model;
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
                200, 0.0, Map.of());
        for (int attempt = 1; attempt <= 2; attempt++) {
            try {
                LlmResponse r = provider.complete(request);
                JudgeVerdict v = parse(r.text());
                if (v != null) {
                    return v;
                }
                log.warn("judge reply is not valid JSON attempt={} judge={}", attempt, id());
            } catch (RuntimeException e) {
                log.warn("judge call failed attempt={} judge={} error={}", attempt, id(), e.toString());
            }
        }
        return new JudgeVerdict(null, "judge_error", true);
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
