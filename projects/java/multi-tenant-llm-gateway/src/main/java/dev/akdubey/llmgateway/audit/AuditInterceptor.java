package dev.akdubey.llmgateway.audit;

import dev.akdubey.llmgateway.tenant.AdminAuthInterceptor;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import dev.akdubey.llmgateway.usage.InMemoryUsageLedger;
import dev.akdubey.llmgateway.usage.UsageEvent;
import dev.akdubey.llmgateway.usage.UsageEventSink;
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
 * authentication, policy or validation, and including the admin API (tenant id {@code admin}).
 * Runs before the auth interceptors.
 * Each entry also becomes a {@link UsageEvent} handed to the usage sink
 * (Kafka or Postgres when those profiles are on; nothing by default) and to
 * this instance's in-memory usage ledger.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class AuditInterceptor implements HandlerInterceptor {

    public static final String REQUEST_ID_HEADER = "X-Request-Id";

    /** Lengths in {@code schemas/gateway.usage.v1.json}. A longer event would be refused there and lost. */
    private static final int MAX_MODEL = 100;
    private static final int MAX_PATH = 512;

    private final AuditLog auditLog;
    private final UsageEventSink usageSink;
    private final InMemoryUsageLedger localLedger;
    private final Clock clock;

    public AuditInterceptor(AuditLog auditLog, UsageEventSink usageSink, InMemoryUsageLedger localLedger,
                            Clock clock) {
        this.auditLog = auditLog;
        this.usageSink = usageSink;
        this.localLedger = localLedger;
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
        String tenantId = UsageEvent.UNAUTHENTICATED;
        if (request.getAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) instanceof Tenant t) {
            tenantId = t.id();
        } else if (request.getAttribute(AdminAuthInterceptor.ADMIN_ATTRIBUTE) != null) {
            tenantId = UsageEvent.ADMIN;
        }
        // The caller chooses both, before any check: keep them storable, so that neither lets a
        // request escape the audit. The method is not changed: the event schema refuses an unusual one (README).
        String model = storable(ctx.model, MAX_MODEL);
        String path = storable(request.getRequestURI(), MAX_PATH);
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - ctx.startNanos);
        Instant now = Instant.now(clock);
        auditLog.record(new AuditEntry(ctx.requestId, now, request.getMethod(), path,
                tenantId, model, ctx.provider, latencyMs, ctx.cacheHit, response.getStatus(), ctx.tokenEstimate));
        UsageEvent event = new UsageEvent(UsageEvent.SCHEMA_VERSION, ctx.requestId, now, tenantId,
                request.getMethod(), path, response.getStatus(), latencyMs,
                model, ctx.provider, ctx.providerModel, ctx.cacheHit, ctx.billable,
                ctx.promptTokens, ctx.completionTokens, ctx.promptTokens + ctx.completionTokens, ctx.costUsd);
        localLedger.record(event);
        usageSink.accept(event);
    }

    private static String storable(String value, int maxLength) {
        if (value == null) {
            return null;
        }
        String text = value.replace('\0', ' ');
        return text.length() <= maxLength ? text : text.substring(0, maxLength);
    }
}
