package dev.akdubey.llmgateway.audit;

import jakarta.servlet.http.HttpServletRequest;
import java.math.BigDecimal;

/**
 * Mutable per-request holder that services fill in as a request progresses.
 * Stored as a request attribute and read by {@link AuditInterceptor} at the end.
 *
 * @author Animesh Kumar Dubey
 */
public final class AuditContext {

    static final String ATTRIBUTE = "gateway.audit";

    String requestId;
    long startNanos;
    String model;
    String provider;
    String providerModel;
    boolean cacheHit;
    boolean billable;
    long tokenEstimate;
    long promptTokens;
    long completionTokens;
    BigDecimal costUsd = BigDecimal.ZERO;

    public static AuditContext of(HttpServletRequest request) {
        Object value = request.getAttribute(ATTRIBUTE);
        return value instanceof AuditContext ctx ? ctx : new AuditContext();
    }

    public String requestId() {
        return requestId;
    }

    public void model(String model) {
        this.model = model;
    }

    public void provider(String provider) {
        this.provider = provider;
    }

    public void providerModel(String providerModel) {
        this.providerModel = providerModel;
    }

    public void cacheHit(boolean cacheHit) {
        this.cacheHit = cacheHit;
    }

    public void tokenEstimate(long tokenEstimate) {
        this.tokenEstimate = tokenEstimate;
    }

    /** Marks the request as served and records what it consumed; it then counts toward billing. */
    public void usage(long promptTokens, long completionTokens, BigDecimal costUsd) {
        this.billable = true;
        this.promptTokens = promptTokens;
        this.completionTokens = completionTokens;
        this.costUsd = costUsd;
    }
}
