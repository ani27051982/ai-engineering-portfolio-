package dev.akdubey.llmgateway.rag;

import dev.akdubey.llmgateway.config.GatewayProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RagConfiguration {

    @Bean
    @ConditionalOnMissingBean
    Embedder embedder(GatewayProperties properties) {
        return new HashingEmbedder(properties.rag().embeddingDimensions());
    }

    @Bean
    @ConditionalOnMissingBean
    VectorStore vectorStore() {
        return new InMemoryVectorStore();
    }
}
