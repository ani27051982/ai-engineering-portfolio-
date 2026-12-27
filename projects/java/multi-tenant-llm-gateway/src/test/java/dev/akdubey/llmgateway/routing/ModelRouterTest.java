package dev.akdubey.llmgateway.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.config.GatewayProperties;
import dev.akdubey.llmgateway.config.GatewayProperties.RouteTarget;
import dev.akdubey.llmgateway.provider.EchoProvider;
import dev.akdubey.llmgateway.provider.FailingProvider;
import dev.akdubey.llmgateway.provider.LlmProvider;
import dev.akdubey.llmgateway.provider.ProviderRequest;
import dev.akdubey.llmgateway.provider.ProviderResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for the model router trying targets in order and failing with all
 * attempts.
 *
 * @author Animesh Kumar Dubey
 */
class ModelRouterTest {

    private ModelRouter router;

    private ModelRouter router(Map<String, List<RouteTarget>> routes) {
        var properties = new GatewayProperties("admin", null,
                new GatewayProperties.RoutingProperties(Duration.ofMillis(200), 3, routes), null, null, List.of());
        router = new ModelRouter(properties, List.of(
                new EchoProvider(),
                new FailingProvider("failing", FailingProvider.Mode.ERROR, Duration.ZERO),
                new FailingProvider("slow", FailingProvider.Mode.SLOW, Duration.ofSeconds(2))));
        return router;
    }

    @AfterEach
    void shutdown() {
        router.destroy();
    }

    private static ProviderRequest request() {
        return new ProviderRequest("m", List.of(ChatMessage.user("hi")), List.of());
    }

    @Test
    void triesTargetsInOrderUntilOneSucceeds() {
        var result = router(Map.of("m", List.of(
                new RouteTarget("missing", "x"),
                new RouteTarget("failing", "x"),
                new RouteTarget("slow", "x"),
                new RouteTarget("echo", "echo-1")))).route("m", request());

        assertThat(result.provider()).isEqualTo("echo");
        assertThat(result.providerModel()).isEqualTo("echo-1");
        assertThat(result.attempts()).extracting(a -> a.outcome())
                .containsExactly("SKIPPED", "FAILED", "TIMEOUT", "OK");
        assertThat(result.response().content()).isEqualTo("[echo:echo-1] hi");
    }

    @Test
    void unexpectedErrorIsNamedWithoutItsText() {
        var properties = new GatewayProperties("admin", null, new GatewayProperties.RoutingProperties(
                Duration.ofMillis(500), 3, Map.of("m", List.of(new RouteTarget("broken", "x")))), null, null, List.of());
        router = new ModelRouter(properties, List.of(new LlmProvider() {
            @Override
            public String name() {
                return "broken";
            }

            @Override
            public ProviderResponse complete(ProviderRequest request) {
                throw new IllegalStateException("secret detail");
            }
        }));
        assertThatThrownBy(() -> router.route("m", request()))
                .isInstanceOfSatisfying(AllProvidersFailedException.class, e -> assertThat(e.attempts().get(0).error())
                        .isEqualTo("unexpected IllegalStateException"));
    }

    @Test
    void throwsWithAllAttemptsWhenNothingSucceeds() {
        var r = router(Map.of("m", List.of(new RouteTarget("failing", "x"))));
        assertThatThrownBy(() -> r.route("m", request()))
                .isInstanceOf(AllProvidersFailedException.class)
                .satisfies(e -> assertThat(((AllProvidersFailedException) e).attempts()).hasSize(1));
    }
}
