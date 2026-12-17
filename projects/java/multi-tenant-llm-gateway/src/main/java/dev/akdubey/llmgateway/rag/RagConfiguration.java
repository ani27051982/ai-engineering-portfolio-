package dev.akdubey.llmgateway.rag;

import dev.akdubey.llmgateway.config.GatewayProperties;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * Spring config for the hashing embedder and the in-memory vector store outside
 * the postgres profile.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
public class RagConfiguration {

    @Bean
    @ConditionalOnMissingBean
    Embedder embedder(GatewayProperties properties) {
        return new HashingEmbedder(properties.rag().embeddingDimensions());
    }

    /** Without the postgres profile; with it, {@link PgVectorStore} is used. */
    @Bean
    @Profile("!postgres")
    VectorStore vectorStore() {
        return new InMemoryVectorStore();
    }
}
