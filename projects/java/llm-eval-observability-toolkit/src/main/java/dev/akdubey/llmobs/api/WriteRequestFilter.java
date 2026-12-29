package dev.akdubey.llmobs.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.LlmobsProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Guards the bodies of write requests before anything reads them: first the API key (401), then the size (413), from
 * {@code Content-Length} when there is one and by counting otherwise. Without it anyone could make the service read
 * and parse a body of any size.
 *
 * @author Animesh Kumar Dubey
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class WriteRequestFilter extends OncePerRequestFilter {

    /** Thrown while reading a body that turns out to be too large. */
    static final class BodyTooLargeException extends IOException {
        BodyTooLargeException(long limit) {
            super(message(limit));
        }

        static String message(long limit) {
            return "a body holds at most " + limit + " bytes";
        }
    }

    private final ApiKeyGuard apiKeys;
    private final long maxBytes;
    private final ObjectMapper json;

    public WriteRequestFilter(ApiKeyGuard apiKeys, LlmobsProperties props, ObjectMapper json) {
        this.apiKeys = apiKeys;
        this.maxBytes = props.maxBodyBytes();
        this.json = json;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !"POST".equals(request.getMethod());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        try {
            apiKeys.authenticate(request.getHeader("X-API-Key"));
        } catch (ApiException e) {
            answer(response, e.status(), e.getMessage());
            return;
        }
        if (request.getContentLengthLong() > maxBytes) {
            answer(response, HttpStatus.PAYLOAD_TOO_LARGE.value(), BodyTooLargeException.message(maxBytes));
            return;
        }
        chain.doFilter(new CountedRequest(request, maxBytes), response);
    }

    private void answer(HttpServletResponse response, int status, String message) throws IOException {
        response.setStatus(status);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getOutputStream().write(json.writeValueAsBytes(ApiExceptionHandler.body(status, message)));
    }

    private static final class CountedRequest extends HttpServletRequestWrapper {
        private final long limit;
        private ServletInputStream stream;

        CountedRequest(HttpServletRequest request, long limit) {
            super(request);
            this.limit = limit;
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            if (stream == null) {
                stream = new CountedStream(super.getInputStream(), limit);
            }
            return stream;
        }
    }

    private static final class CountedStream extends ServletInputStream {
        private final ServletInputStream in;
        private final long limit;
        private long read;

        CountedStream(ServletInputStream in, long limit) {
            this.in = in;
            this.limit = limit;
        }

        private void count(long n) throws IOException {
            read += Math.max(0, n);
            if (read > limit) {
                throw new BodyTooLargeException(limit);
            }
        }

        @Override
        public int read() throws IOException {
            int b = in.read();
            count(b < 0 ? 0 : 1);
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = in.read(b, off, len);
            count(n);
            return n;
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
