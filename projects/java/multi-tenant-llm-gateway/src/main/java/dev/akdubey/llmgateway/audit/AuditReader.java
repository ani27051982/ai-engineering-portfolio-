package dev.akdubey.llmgateway.audit;

import java.util.List;

/** Read side of the audit trail for {@code GET /v1/admin/audit}.
 *
 * @author Animesh Kumar Dubey
 */
public interface AuditReader {

    /** Most recent first, optionally filtered by tenant. */
    List<AuditEntry> recent(String tenantId, int limit);
}
