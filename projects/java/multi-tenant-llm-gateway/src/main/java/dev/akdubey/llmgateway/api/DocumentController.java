package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.api.dto.DocumentIngestRequest;
import dev.akdubey.llmgateway.api.dto.DocumentIngestResponse;
import dev.akdubey.llmgateway.api.error.ForbiddenException;
import dev.akdubey.llmgateway.rag.DocumentSummary;
import dev.akdubey.llmgateway.rag.RagService;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * Endpoints to ingest and list documents in a tenant's own RAG document store.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class DocumentController {

    private final RagService ragService;

    public DocumentController(RagService ragService) {
        this.ragService = ragService;
    }

    /** A tenant may only read or write its own document store; the path id must match the API key. */
    @PostMapping("/v1/tenants/{tenantId}/documents")
    @ResponseStatus(HttpStatus.CREATED)
    public DocumentIngestResponse ingest(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
                                         @PathVariable String tenantId,
                                         @Valid @RequestBody DocumentIngestRequest request) {
        requireOwnTenant(tenant, tenantId);
        int chunks = ragService.ingest(tenant.id(), request.documentId(), request.text());
        return new DocumentIngestResponse(tenant.id(), request.documentId(), chunks);
    }

    @GetMapping("/v1/tenants/{tenantId}/documents")
    public List<DocumentSummary> list(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
                                      @PathVariable String tenantId) {
        requireOwnTenant(tenant, tenantId);
        return ragService.documents(tenant.id());
    }

    private static void requireOwnTenant(Tenant tenant, String tenantId) {
        if (!tenant.id().equals(tenantId)) {
            throw new ForbiddenException("tenant_mismatch", "API key does not belong to tenant '" + tenantId + "'");
        }
    }
}
