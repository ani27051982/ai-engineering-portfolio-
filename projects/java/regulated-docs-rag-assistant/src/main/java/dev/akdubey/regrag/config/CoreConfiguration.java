package dev.akdubey.regrag.config;

import dev.akdubey.regrag.answer.AnswerGenerator;
import dev.akdubey.regrag.http.HttpTransport;
import dev.akdubey.regrag.http.JdkHttpTransport;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.pipeline.Generators;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.ChunkIndex;
import dev.akdubey.regrag.retrieval.Embedder;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import dev.akdubey.regrag.retrieval.HttpEmbedder;
import dev.akdubey.regrag.retrieval.InMemoryChunkIndex;
import java.time.Clock;
import java.time.Duration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;

/**
 * Beans every deployment has: clock, HTTP transport for model and embedding adapters, embedder, generator, the
 * in-memory index unless Postgres supplies one, and the engine.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration(proxyBeanMethods = false)
public class CoreConfiguration {

    @Bean
    @ConditionalOnMissingBean
    Clock clock() {
        return Clock.systemDefaultZone();
    }

    @Bean
    @ConditionalOnMissingBean
    HttpTransport httpTransport() {
        return new JdkHttpTransport();
    }

    @Bean
    @ConditionalOnMissingBean
    Embedder embedder(RegragProperties props, Environment env, HttpTransport transport) {
        RegragProperties.Embedding e = props.embedding();
        return switch (e.provider()) {
            case "hashing" -> new HashingEmbedder(e.dimensions());
            case "openai" -> new HttpEmbedder(transport, HttpEmbedder.Flavour.OPENAI, e.openaiBaseUrl(),
                    required(env, "OPENAI_API_KEY"), e.openaiModel(), e.dimensions(), Duration.ofSeconds(60));
            case "voyage" -> new HttpEmbedder(transport, HttpEmbedder.Flavour.VOYAGE, e.voyageBaseUrl(),
                    required(env, "VOYAGE_API_KEY"), e.voyageModel(), e.dimensions(), Duration.ofSeconds(60));
            default -> throw new IllegalArgumentException("regrag.embedding.provider must be hashing, openai or "
                    + "voyage, got '" + e.provider() + "'");
        };
    }

    @Bean
    @ConditionalOnMissingBean
    AnswerGenerator answerGenerator(RegragProperties props, Environment env, HttpTransport transport) {
        return Generators.create(props.pipeline().generator(), env::getProperty, transport);
    }

    /** With Postgres, {@code PgChunkIndex} ranks instead (StoreConfiguration). */
    @Bean
    @Profile("!postgres")
    InMemoryChunkIndex inMemoryChunkIndex() {
        return new InMemoryChunkIndex();
    }

    @Bean
    RagEngine ragEngine(RegragProperties props, Embedder embedder, ChunkIndex index, AnswerGenerator generator,
            ObjectProvider<EmbeddingCache> embeddingCache, Clock clock) {
        return new RagEngine(props.pipeline().toSettings(), embedder, index, generator,
                embeddingCache.getIfAvailable(() -> EmbeddingCache.NONE), clock);
    }

    private static String required(Environment env, String name) {
        String v = env.getProperty(name);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException(name + " is required for this embedding provider");
        }
        return v;
    }
}
