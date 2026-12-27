package dev.akdubey.ledger.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.Problems;
import dev.akdubey.ledger.idempotency.StoredResponse;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Bounds how much of a request body is read into memory: 10 MB for a settlement file, 1 MB for every other call.
 * A larger {@code Content-Length} is refused unread; a body without one is counted while it is read. Multipart
 * parts are read by the container and bounded by {@code spring.servlet.multipart}.
 *
 * @author Animesh Kumar Dubey
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 1) // after RequestIdFilter, so the refusal has a request id and an access line
public class BodyLimitFilter extends OncePerRequestFilter {

    static final long MAX_FILE_BYTES = 10L * 1024 * 1024;
    static final long MAX_JSON_BYTES = 1024 * 1024;

    /** Thrown while a body without a usable Content-Length is read; ApiExceptionHandler turns it into the 413. */
    static final class BodyTooLargeException extends IOException {
        BodyTooLargeException(long limit) {
            super(detail(limit));
        }
    }

    private final Problems problems;

    public BodyLimitFilter(ObjectMapper mapper) {
        this.problems = new Problems(mapper);
    }

    static String detail(long limit) {
        return "the request body is larger than " + limit + " bytes";
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        long limit = request.getRequestURI().startsWith("/v1/reconciliations") ? MAX_FILE_BYTES : MAX_JSON_BYTES;
        if (request.getContentLengthLong() > limit) {
            StoredResponse problem = problems.render(ErrorCode.PAYLOAD_TOO_LARGE, detail(limit),
                    request.getRequestURI(), Map.of());
            response.setStatus(problem.status());
            response.setContentType(Problems.MEDIA_TYPE);
            response.getOutputStream().write(problem.body().getBytes(StandardCharsets.UTF_8));
            return;
        }
        chain.doFilter(new Limited(request, limit), response);
    }

    /** The request with an input stream that stops at the limit. */
    private static final class Limited extends HttpServletRequestWrapper {
        private final long limit;
        private ServletInputStream in;

        Limited(HttpServletRequest request, long limit) {
            super(request);
            this.limit = limit;
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            if (in == null) {
                in = new CountingStream(super.getInputStream(), limit);
            }
            return in;
        }
    }

    private static final class CountingStream extends ServletInputStream {
        private final ServletInputStream in;
        private final long limit;
        private long read;

        CountingStream(ServletInputStream in, long limit) {
            this.in = in;
            this.limit = limit;
        }

        private int count(int n) throws IOException {
            read += Math.max(0, n);
            if (read > limit) {
                throw new BodyTooLargeException(limit);
            }
            return n;
        }

        @Override
        public int read() throws IOException {
            int b = in.read();
            count(b < 0 ? 0 : 1);
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            return count(in.read(b, off, len));
        }

        @Override
        public boolean isFinished() {
            return in.isFinished();
        }

        @Override
        public boolean isReady() {
            return in.isReady();
        }

        @Override
        public void setReadListener(ReadListener listener) {
            in.setReadListener(listener);
        }
    }
}
