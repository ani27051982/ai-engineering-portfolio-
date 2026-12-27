package dev.akdubey.llmgateway.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.util.unit.DataSize;

/** The body limit, with and without a Content-Length.
 *
 * @author Animesh Kumar Dubey
 */
class RequestSizeFilterTest {

    /** The request as a controller sees it; {@code chunked} hides the length, as Transfer-Encoding: chunked does. */
    private static HttpServletRequest filtered(int bodyBytes, boolean chunked) throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/v1/chat") {
            @Override
            public long getContentLengthLong() {
                return chunked ? -1 : super.getContentLengthLong();
            }
        };
        request.setContent("x".repeat(bodyBytes).getBytes(StandardCharsets.UTF_8));
        MockFilterChain chain = new MockFilterChain();
        new RequestSizeFilter(DataSize.ofBytes(10)).doFilter(request, new MockHttpServletResponse(), chain);
        return (HttpServletRequest) chain.getRequest();
    }

    @Test
    void bodyUpToTheLimitIsReadUnchanged() throws Exception {
        var in = filtered(10, true).getInputStream();
        assertThat(in.isReady()).isTrue();
        assertThat(in.read()).isEqualTo('x');
        assertThat(in.readAllBytes()).hasSize(9);
        assertThat(in.isFinished()).isTrue();
        assertThat(in.read()).isEqualTo(-1);
    }

    @Test
    void longerBodyStopsAtTheLimit() throws Exception {
        assertThatThrownBy(() -> filtered(11, false).getInputStream())
                .isInstanceOf(RequestSizeFilter.RequestTooLargeException.class);
        HttpServletRequest chunked = filtered(11, true);
        assertThatThrownBy(() -> chunked.getInputStream().readAllBytes())
                .isInstanceOf(RequestSizeFilter.RequestTooLargeException.class)
                .hasMessage("request body is larger than 10 bytes");
    }
}
