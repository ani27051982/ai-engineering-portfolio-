package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.api.error.BadRequestException;
import dev.akdubey.llmgateway.api.error.GatewayException;
import dev.akdubey.llmgateway.audit.AuditEntry;
import dev.akdubey.llmgateway.audit.AuditReader;
import dev.akdubey.llmgateway.tenant.IssuedKey;
import dev.akdubey.llmgateway.tenant.TenantRegistry;
import dev.akdubey.llmgateway.tenant.TenantSeeder;
import dev.akdubey.llmgateway.usage.PipelineStatus;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * Admin endpoints for the audit log, issuing tenant API keys and usage pipeline
 * status.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class AdminController {

    private final AuditReader auditReader;
    private final TenantRegistry tenantRegistry;
    private final PipelineStatus pipelineStatus;

    public AdminController(AuditReader auditReader, TenantRegistry tenantRegistry, PipelineStatus pipelineStatus) {
        this.auditReader = auditReader;
        this.tenantRegistry = tenantRegistry;
        this.pipelineStatus = pipelineStatus;
    }

    @GetMapping("/v1/admin/audit")
    public List<AuditEntry> audit(@RequestParam(required = false) String tenantId,
                                  @RequestParam(defaultValue = "50") int limit) {
        refuseNul("tenantId", tenantId);
        return auditReader.recent(tenantId, Math.clamp(limit, 1, 1000));
    }

    /** Issues a new API key. The plaintext is in this response only; the gateway keeps its hash. */
    @PostMapping("/v1/admin/tenants/{tenantId}/api-keys")
    @ResponseStatus(HttpStatus.CREATED)
    public IssuedKey issueKey(@PathVariable String tenantId, @RequestBody(required = false) Map<String, String> body) {
        String label = body != null && body.get("label") != null ? body.get("label") : "admin-api";
        if (TenantSeeder.CONFIG_LABEL.equals(label)) {
            throw new BadRequestException("reserved_label",
                    "Label 'config' marks the keys from the gateway configuration; choose another");
        }
        refuseNul("label", label);
        try {
            return tenantRegistry.issueKey(tenantId, label);
        } catch (NoSuchElementException e) {
            throw new GatewayException(HttpStatus.NOT_FOUND, "unknown_tenant", "No tenant '" + tenantId + "'");
        }
    }

    /** Postgres cannot store or compare it, so it would end as a 500. */
    private static void refuseNul(String name, String value) {
        if (value != null && value.indexOf('\0') >= 0) {
            throw new BadRequestException("validation_failed", name + " must not contain the NUL character");
        }
    }

    /** Usage pipeline counters and, with Kafka, the billing consumer group's lag. */
    @GetMapping("/v1/admin/pipeline")
    public Map<String, Object> pipeline() {
        return pipelineStatus.snapshot();
    }
}
