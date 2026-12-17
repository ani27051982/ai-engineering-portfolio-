package dev.akdubey.llmgateway.provider;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import java.util.List;

/**
 * Rough token estimate (about four characters per token). Used for budget
 * pre-checks and by providers that do not report usage.
 *
 * @author Animesh Kumar Dubey
 */
public final class TokenEstimator {

    private TokenEstimator() {
    }

    public static long estimate(String text) {
        if (text == null || text.isEmpty()) {
            return 0;
        }
        return (text.length() + 3) / 4;
    }

    public static long estimate(List<ChatMessage> messages) {
        return messages.stream().mapToLong(m -> estimate(m.content()) + 4).sum();
    }
}
