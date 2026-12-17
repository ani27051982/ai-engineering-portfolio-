package dev.akdubey.llmobs.evals;

import dev.akdubey.llmobs.config.EvaluatorSettings;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * The offline stand-in judge of {@code config/evaluators.yaml}. It is not a model: it scores by how many content
 * words of the completion are supported by the prompt and the documents, so answers that add facts score lower.
 * Deterministic and identical to the Python implementation's stand-in.
 *
 * @author Animesh Kumar Dubey
 */
public final class StandInJudge implements Judge {

    private final EvaluatorSettings settings;

    public StandInJudge(EvaluatorSettings settings) {
        this.settings = settings;
    }

    @Override
    public String id() {
        return "standin-judge-v1";
    }

    @Override
    public JudgeVerdict judge(String rubric, String prompt, List<String> documents, String completion,
                              boolean expectRefusal) {
        if (completion == null || completion.isEmpty()) {
            return new JudgeVerdict(1, "stand-in judge: empty completion", false);
        }
        if (TextWords.isRefusal(completion, settings.refusalPhrases())) {
            return expectRefusal ? new JudgeVerdict(4, "stand-in judge: refusal where a refusal is expected", false)
                    : new JudgeVerdict(2, "stand-in judge: refusal where an answer is expected", false);
        }
        Set<String> c = TextWords.contentWords(completion, settings.stopwords());
        Set<String> s = new HashSet<>(TextWords.contentWords(prompt, settings.stopwords()));
        if (documents != null) {
            documents.forEach(d -> s.addAll(TextWords.contentWords(d, settings.stopwords())));
        }
        long supported = c.stream().filter(s::contains).count();
        // 1 + floor(4 * coverage + 0.5) in integers, so no floating point rounding can differ between builds.
        int score = c.isEmpty() ? 5 : (int) (1 + (8 * supported + c.size()) / (2L * c.size()));
        if (c.size() < 6) {
            score -= 1;
        }
        score = Math.max(1, score);
        return new JudgeVerdict(score, String.format(java.util.Locale.ROOT,
                "stand-in judge: %d of %d content words supported by the prompt and documents%s", supported, c.size(),
                c.size() < 6 ? ", too short to help" : ""), false);
    }
}
