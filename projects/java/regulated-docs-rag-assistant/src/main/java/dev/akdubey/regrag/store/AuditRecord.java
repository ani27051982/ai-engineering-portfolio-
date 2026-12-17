package dev.akdubey.regrag.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.LocalDate;

/**
 * One audited question: what was asked (redacted when it held personal data), what was retrieved, what was
 * answered and cited, or why it was refused.
 *
 * @param retrieved JSON array of {chunk_id, doc_id, version, section, rank, score}
 * @param citations JSON array of the answer's citations
 * @author Animesh Kumar Dubey
 */
public record AuditRecord(
        String requestId,
        Instant createdAt,
        String question,
        boolean questionRedacted,
        LocalDate asOf,
        String mode,
        JsonNode retrieved,
        String answer,
        JsonNode citations,
        boolean refused,
        String refusalReason,
        String detail,
        String generator,
        String corpusVersion,
        double latencyMs,
        boolean cached) {
}
