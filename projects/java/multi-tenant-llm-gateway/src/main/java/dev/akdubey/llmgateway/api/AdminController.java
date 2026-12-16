package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.audit.AuditEntry;
import dev.akdubey.llmgateway.audit.AuditLog;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class AdminController {

    private final AuditLog auditLog;

    public AdminController(AuditLog auditLog) {
        this.auditLog = auditLog;
    }

    @GetMapping("/v1/admin/audit")
    public List<AuditEntry> audit(@RequestParam(required = false) String tenantId,
                                  @RequestParam(defaultValue = "50") int limit) {
        return auditLog.recent(tenantId, Math.clamp(limit, 1, 1000));
    }
}
