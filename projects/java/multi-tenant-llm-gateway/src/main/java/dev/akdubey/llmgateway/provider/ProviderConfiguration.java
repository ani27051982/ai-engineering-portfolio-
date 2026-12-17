package dev.akdubey.llmgateway.provider;

import dev.akdubey.llmgateway.config.GatewayProperties;
import java.net.http.HttpClient;
import java.time.Duration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

/**
 * Spring config for the echo, OpenAI, Anthropic and test failing providers,
 * with HTTP timeouts.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
public class ProviderConfiguration {

    @Bean
    EchoProvider echoProvider() {
        return new EchoProvider();
    }

    @Bean
    OpenAiProvider openAiProvider(GatewayProperties properties, RestClient.Builder builder) {
        return new OpenAiProvider(properties.providers().openai(), withTimeouts(builder, properties));
    }

    @Bean
    AnthropicProvider anthropicProvider(GatewayProperties properties, RestClient.Builder builder) {
        return new AnthropicProvider(properties.providers().anthropic(), withTimeouts(builder, properties));
    }

    @Bean
    @ConditionalOnProperty(prefix = "gateway.providers.failing", name = "enabled", havingValue = "true")
    FailingProvider failingProvider() {
        return new FailingProvider("failing", FailingProvider.Mode.ERROR, Duration.ZERO);
    }

    @Bean
    @ConditionalOnExpression("${gateway.providers.failing.enabled:false} and ${gateway.providers.failing.slow-enabled:false}")
    FailingProvider slowProvider(GatewayProperties properties) {
        return new FailingProvider("slow", FailingProvider.Mode.SLOW,
                properties.routing().providerTimeout().multipliedBy(5));
    }

    private static RestClient.Builder withTimeouts(RestClient.Builder builder, GatewayProperties properties) {
        Duration timeout = properties.routing().providerTimeout();
        HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(httpClient);
        factory.setReadTimeout(timeout);
        return builder.clone().requestFactory(factory);
    }
}
