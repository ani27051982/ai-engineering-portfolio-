package dev.akdubey.regrag.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.answer.ExtractiveGenerator;
import dev.akdubey.regrag.config.RegragProperties;
import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.corpus.CorpusDocument;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.pipeline.EngineSettings;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.Embedder;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import dev.akdubey.regrag.retrieval.HttpEmbedder;
import dev.akdubey.regrag.retrieval.InMemoryChunkIndex;
import dev.akdubey.regrag.store.DocumentStore;
import dev.akdubey.regrag.store.InMemoryDocumentStore;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

/**
 * The corpus service before its first ingest, and when search rows are missing while the embedding service is down.
 *
 * @author Animesh Kumar Dubey
 */
class CorpusServiceTest {

    /** The hashing embedder behind a service that can be down. */
    private static final class Fallible implements Embedder {
        private final Embedder hashing = new HashingEmbedder(384);
        private final AtomicBoolean down = new AtomicBoolean();
        private final AtomicInteger calls = new AtomicInteger();

        @Override
        public String name() {
            return "fallible";
        }

        @Override
        public int dimensions() {
            return 384;
        }

        @Override
        public boolean standIn() {
            return true;
        }

        @Override
        public float[] embed(String text) {
            return embedAll(List.of(text)).getFirst();
        }

        @Override
        public List<float[]> embedAll(List<String> texts) {
            calls.incrementAndGet();
            if (down.get()) {
                throw new HttpEmbedder.EmbeddingException("down");
            }
            return hashing.embedAll(texts);
        }
    }

    /** As Postgres after an older release dropped search rows: complete again once they were all written. */
    private static final class LosesRows implements DocumentStore {
        private final InMemoryDocumentStore store = new InMemoryDocumentStore();
        private volatile boolean complete = true;

        @Override
        public Stored load() {
            Stored s = store.load();
            return new Stored(s.documents(), s.vectors(), revision());
        }

        @Override
        public Revision revision() {
            return new Revision(store.revision().content(), complete);
        }

        @Override
        public void upsert(List<CorpusDocument> documents, List<Chunk> chunks, Map<String, float[]> vectors) {
            store.upsert(documents, chunks, vectors);
        }

        @Override
        public boolean replaceSearchRows(Revision expected, List<Chunk> chunks, Map<String, float[]> vectors) {
            complete = true;
            return true;
        }

        @Override
        public String name() {
            return "loses rows";
        }
    }

    private final Fallible embedder = new Fallible();
    private final LosesRows store = new LosesRows();
    private final AtomicLong nanos = new AtomicLong();
    private final RagEngine engine = new RagEngine(EngineSettings.defaults(), embedder, new InMemoryChunkIndex(),
            new ExtractiveGenerator(), EmbeddingCache.NONE, TestEngines.CLOCK);
    private final CorpusService corpus = new CorpusService(engine, store,
            new Binder(new MapConfigurationPropertySource(Map.of())).bindOrCreate("regrag", RegragProperties.class),
            nanos::get);

    @Test
    void beforeTheFirstIngestTheServiceIsNotReadyRatherThanEmpty() {
        corpus.sync();
        assertThatThrownBy(engine::corpus).isInstanceOf(RagEngine.NotReadyException.class);
        assertThatThrownBy(() -> corpus.upload("x", "x.md")).isInstanceOf(RagEngine.NotReadyException.class);
        corpus.run(null);
        assertThat(engine.corpus().documents()).hasSize(9);
    }

    @Test
    void searchRowsThatCouldNotBeWrittenAreTriedAgainAfterAWhile() {
        corpus.run(null);
        store.complete = false;
        embedder.down.set(true);
        corpus.sync();
        int calls = embedder.calls.get();
        corpus.sync();
        assertThat(embedder.calls.get()).as("not before every question").isEqualTo(calls);
        embedder.down.set(false);
        nanos.addAndGet(CorpusService.REPAIR_INTERVAL.toNanos());
        corpus.sync();
        assertThat(store.complete).isTrue();
    }
}
