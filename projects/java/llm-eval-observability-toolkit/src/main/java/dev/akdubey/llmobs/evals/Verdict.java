package dev.akdubey.llmobs.evals;

import dev.akdubey.llmobs.sdk.Text;

/**
 * What one evaluator decided about one completion: pass or fail, an optional score and a short reason.
 *
 * @author Animesh Kumar Dubey
 */
public record Verdict(boolean passed, Double score, String reason) {

    private static final int MAX_REASON = 2000;

    public Verdict {
        // A reason can quote the completion or the judge's reply, so it may hold text the store refuses.
        reason = Text.cut(Text.storable(reason), MAX_REASON);
    }
}
