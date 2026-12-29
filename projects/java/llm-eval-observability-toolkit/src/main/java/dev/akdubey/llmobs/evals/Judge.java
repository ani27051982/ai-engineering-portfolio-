package dev.akdubey.llmobs.evals;

import java.util.List;

/**
 * Scores a completion 1 to 5 against a rubric. Implementations: {@link StandInJudge} (offline, deterministic, not a
 * model), {@link ModelJudge} (a real provider, switched on by configuration) and {@link CachedJudge} around either.
 *
 * @author Animesh Kumar Dubey
 */
public interface Judge {

    /** Identifies the judge in cache keys, so a different judge never reuses another's verdicts. */
    String id();

    /**
     * A score of 1 to 5 with a reason, or an error verdict (score null) when the judge's reply was malformed twice.
     *
     * @throws JudgeUnavailableException when the provider stayed down
     */
    JudgeVerdict judge(String rubric, String prompt, List<String> documents, String completion, boolean expectRefusal);

    /** A judge answer. {@code error} is true when the judge did not produce a valid score. */
    record JudgeVerdict(Integer score, String reason, boolean error) {
    }
}
