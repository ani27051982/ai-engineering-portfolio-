package dev.akdubey.llmgateway.audit;

import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Records one audit entry per API request, including requests rejected by
 * authentication, policy or validation. Runs before the auth interceptor.
 */
@Component
public class AuditInterceptor implements HandlerInterceptor {

    public static final String REQUEST_ID_HEADER = "X-Request-Id";

    private final AuditLog auditLog;
    private final Clock clock;

    public AuditInterceptor(AuditLog auditLog, Clock clock) {
        this.auditLog = auditLog;
        this.clock = clock;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        AuditContext ctx = new AuditContext();
        ctx.requestId = "req_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        ctx.startNanos = System.nanoTime();
        request.setAttribute(AuditContext.ATTRIBUTE, ctx);
        response.setHeader(REQUEST_ID_HEADER, ctx.requestId);
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        if (!(request.getAttribute(AuditContext.ATTRIBUTE) instanceof AuditContext ctx)) {
            return;
        }
        String tenantId = request.getAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) instanceof Tenant t
                ? t.id() : "unauthenticated";
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - ctx.startNanos);
        auditLog.record(new AuditEntry(ctx.requestId, Instant.now(clock), request.getMethod(), request.getRequestURI(),
                tenantId, ctx.model, ctx.provider, latencyMs, ctx.cacheHit, response.getStatus(), ctx.tokenEstimate));
    }
}
