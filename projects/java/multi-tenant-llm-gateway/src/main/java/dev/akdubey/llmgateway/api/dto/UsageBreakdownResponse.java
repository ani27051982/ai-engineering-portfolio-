package dev.akdubey.llmgateway.api.dto;

import dev.akdubey.llmgateway.usage.UsageBreakdownRow;
import java.util.List;

/** Month-to-date usage of the calling tenant grouped by model and provider ({@code GET /v1/usage/breakdown}).
 *
 * @author Animesh Kumar Dubey
 */
public record UsageBreakdownResponse(String tenantId, String period, List<UsageBreakdownRow> rows) {
}
