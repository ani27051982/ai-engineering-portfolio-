package dev.frauddecisioning.decision;

/**
 * @param idempotentReplay true when the response was served from the idempotency store without rescoring
 *
 * @author Animesh Kumar Dubey
 */
public record ScoreOutcome(ScoreResponse response, boolean idempotentReplay) {
}
