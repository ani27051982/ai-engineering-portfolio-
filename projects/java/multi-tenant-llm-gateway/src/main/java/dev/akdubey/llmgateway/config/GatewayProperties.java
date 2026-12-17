package dev.akdubey.llmgateway.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Positive;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * All gateway configuration, bound from the {@code gateway.*} namespace.
 *
 * @author Animesh Kumar Dubey
 */
@Validated
@ConfigurationProperties(prefix = "gateway")
public record GatewayProperties(
        @NotBlank String adminApiKey,
        @Valid CacheProperties cache,
        @Valid RoutingProperties routing,
        @Valid RagProperties rag,
        @Valid ProviderProperties providers,
        @NotEmpty @Valid List<TenantProperties> tenants) {

    public GatewayProperties {
        cache = cache != null ? cache : new CacheProperties(null, null);
        routing = routing != null ? routing : new RoutingProperties(null, null, null);
        rag = rag != null ? rag : new RagProperties(null, null, null, null);
        providers = providers != null ? providers : new ProviderProperties(null, null, null);
        tenants = tenants != null ? List.copyOf(tenants) : List.of();
    }

    public record CacheProperties(Duration ttl, Long maxSize) {
        public CacheProperties {
            ttl = ttl != null ? ttl : Duration.ofMinutes(5);
            maxSize = maxSize != null ? maxSize : 10_000L;
        }
    }

    /**
     * @param providerTimeout per-attempt timeout before the router moves to the next target
     * @param maxToolRounds   how many tool call round trips one chat request may make
     * @param models          logical model name to ordered list of provider targets
     */
    public record RoutingProperties(
            Duration providerTimeout, Integer maxToolRounds, Map<String, List<RouteTarget>> models) {
        public RoutingProperties {
            providerTimeout = providerTimeout != null ? providerTimeout : Duration.ofSeconds(20);
            maxToolRounds = maxToolRounds != null ? maxToolRounds : 3;
            models = models != null ? Map.copyOf(models) : Map.of();
        }
    }

    public record RouteTarget(@NotBlank String provider, @NotBlank String model) {
    }

    public record RagProperties(Integer topK, Double minScore, Integer chunkSize, Integer embeddingDimensions) {
        public RagProperties {
            topK = topK != null ? topK : 3;
            minScore = minScore != null ? minScore : 0.10;
            chunkSize = chunkSize != null ? chunkSize : 500;
            embeddingDimensions = embeddingDimensions != null ? embeddingDimensions : 512;
        }
    }

    public record ProviderProperties(RemoteProvider openai, RemoteProvider anthropic, FailingProvider failing) {
        public ProviderProperties {
            openai = openai != null ? openai : new RemoteProvider("https://api.openai.com", null, null);
            anthropic = anthropic != null ? anthropic : new RemoteProvider("https://api.anthropic.com", null, null);
            failing = failing != null ? failing : new FailingProvider(false, null);
        }
    }

    public record RemoteProvider(String baseUrl, String apiKey, Integer maxTokens) {
        public RemoteProvider {
            maxTokens = maxTokens != null ? maxTokens : 1024;
        }

        public boolean hasApiKey() {
            return apiKey != null && !apiKey.isBlank();
        }
    }

    /**
     * A deliberately broken provider used to demonstrate and test fallback.
     *
     * @param enabled register the "failing" provider bean
     * @param slowEnabled also register a "slow" provider that sleeps past the timeout
     */
    public record FailingProvider(boolean enabled, Boolean slowEnabled) {
        public FailingProvider {
            slowEnabled = slowEnabled != null ? slowEnabled : false;
        }
    }

    public record TenantProperties(
            @NotBlank String id,
            @NotBlank String apiKey,
            @NotEmpty Set<String> allowedModels,
            @Positive int requestsPerMinute,
            @Positive long monthlyTokenBudget,
            Set<String> allowedTools) {
        public TenantProperties {
            allowedTools = allowedTools != null ? Set.copyOf(allowedTools) : Set.of();
            allowedModels = Set.copyOf(allowedModels == null ? Set.of() : allowedModels);
        }
    }
}
