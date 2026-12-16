package dev.frauddecisioning.decision;

/**
 * @param idempotentReplay true when the response was served from the idempotency store without rescoring
 */
public record ScoreOutcome(ScoreResponse response, boolean idempotentReplay) {
}
