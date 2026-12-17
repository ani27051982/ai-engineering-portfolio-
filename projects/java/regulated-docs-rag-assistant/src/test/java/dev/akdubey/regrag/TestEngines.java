package dev.akdubey.regrag;

import dev.akdubey.regrag.answer.AnswerGenerator;
import dev.akdubey.regrag.answer.ExtractiveGenerator;
import dev.akdubey.regrag.corpus.CorpusDocument;
import dev.akdubey.regrag.corpus.CorpusLoader;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.pipeline.EngineSettings;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import dev.akdubey.regrag.retrieval.InMemoryChunkIndex;
import java.nio.file.Path;
import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

/**
 * Shared test fixtures: the committed corpus, a fixed clock (2026-12-17) and offline engines.
 *
 * @author Animesh Kumar Dubey
 */
public final class TestEngines {

    public static final LocalDate TODAY = LocalDate.of(2026, 12, 17);
    public static final Clock CLOCK = Clock.fixed(TODAY.atStartOfDay().toInstant(ZoneOffset.UTC), ZoneOffset.UTC);
    public static final Path CORPUS = Path.of("data/corpus");
    public static final Path GOLDEN = Path.of("data/eval/golden.jsonl");

    private static List<CorpusDocument> documents;

    private TestEngines() {
    }

    public static synchronized List<CorpusDocument> documents() {
        if (documents == null) {
            documents = CorpusLoader.loadFolder(CORPUS);
        }
        return documents;
    }

    public static RagEngine offline() {
        return offline(EngineSettings.defaults(), new ExtractiveGenerator());
    }

    public static RagEngine offline(EngineSettings settings, AnswerGenerator generator) {
        RagEngine engine = new RagEngine(settings, new HashingEmbedder(384), new InMemoryChunkIndex(), generator,
                EmbeddingCache.NONE, CLOCK);
        engine.load(documents());
        return engine;
    }
}
