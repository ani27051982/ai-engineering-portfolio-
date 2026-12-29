package dev.akdubey.ledger.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Gives every request a request id (the caller's {@code X-Request-Id} if it is sane, else a new UUID), puts it in
 * the logging context as {@code request_id} and on the response, and logs one access line per API request with
 * method, path, status, duration and caller. Probe and metrics scrapes are logged at debug only.
 *
 * @author Animesh Kumar Dubey
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestIdFilter extends OncePerRequestFilter {

    public static final String HEADER = "X-Request-Id";
    /** Request attribute with the name of the caller, set once the sign-in check has passed. */
    public static final String USER = "ledger.user";
    private static final Logger log = LoggerFactory.getLogger("http.access");
    private static final Pattern SAFE = Pattern.compile("^[A-Za-z0-9._:-]{1,128}$");

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String incoming = request.getHeader(HEADER);
        String requestId = incoming != null && SAFE.matcher(incoming).matches() ? incoming : UUID.randomUUID().toString();
        MDC.put("request_id", requestId);
        response.setHeader(HEADER, requestId);
        long start = System.nanoTime();
        try {
            chain.doFilter(request, response);
        } finally {
            long ms = (System.nanoTime() - start) / 1_000_000;
            String path = request.getRequestURI();
            boolean quiet = path.equals("/healthz") || path.equals("/readyz") || path.equals("/metrics")
                    || path.startsWith("/health");
            if (quiet) {
                log.debug("{} {} -> {} in {} ms", request.getMethod(), path, response.getStatus(), ms);
            } else {
                log.info("{} {} -> {} in {} ms user={} idempotency_key={} replayed={}", request.getMethod(), path,
                        response.getStatus(), ms, request.getAttribute(USER), request.getHeader("Idempotency-Key"),
                        response.getHeader("Idempotent-Replayed") != null);
            }
            MDC.remove("request_id");
        }
    }
}
