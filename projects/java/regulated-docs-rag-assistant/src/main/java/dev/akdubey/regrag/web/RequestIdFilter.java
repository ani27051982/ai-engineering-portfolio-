package dev.akdubey.regrag.web;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Gives every request an id of its own, always a new UUID, puts it in the logging MDC so every log line of the request
 * carries it, and returns it in the {@code X-Request-Id} response header. The ask path uses it as the audit key and the
 * Kafka message key, so it must never repeat: a caller's {@code X-Request-Id} (a plain token of 8 to 64 characters) is
 * only written to the log lines as {@code correlation_id}.
 *
 * @author Animesh Kumar Dubey
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestIdFilter extends OncePerRequestFilter {

    public static final String HEADER = "X-Request-Id";
    public static final String MDC_KEY = "request_id";
    public static final String CORRELATION_MDC_KEY = "correlation_id";
    public static final String ATTRIBUTE = "regrag.requestId";
    private static final Pattern SAFE = Pattern.compile("[A-Za-z0-9._-]{8,64}");

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String id = UUID.randomUUID().toString();
        String given = request.getHeader(HEADER);
        request.setAttribute(ATTRIBUTE, id);
        response.setHeader(HEADER, id);
        MDC.put(MDC_KEY, id);
        if (given != null && SAFE.matcher(given).matches()) {
            MDC.put(CORRELATION_MDC_KEY, given);
        }
        try {
            chain.doFilter(request, response);
        } finally {
            MDC.remove(MDC_KEY);
            MDC.remove(CORRELATION_MDC_KEY);
        }
    }
}
