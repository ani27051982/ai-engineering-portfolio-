package dev.akdubey.regrag.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import com.zaxxer.hikari.HikariDataSource;
import dev.akdubey.regrag.TestEngines;
import dev.akdubey.regrag.answer.ExtractiveGenerator;
import dev.akdubey.regrag.config.RegragProperties;
import dev.akdubey.regrag.config.StoreProfiles;
import dev.akdubey.regrag.eval.EvalCli;
import dev.akdubey.regrag.eval.EvalRunner;
import dev.akdubey.regrag.eval.GoldenItem;
import dev.akdubey.regrag.pipeline.AskOutcome;
import dev.akdubey.regrag.pipeline.EmbeddingCache;
import dev.akdubey.regrag.pipeline.EngineSettings;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.HashingEmbedder;
import dev.akdubey.regrag.service.CorpusService;
import dev.akdubey.regrag.store.JdbcDocumentStore;
import dev.akdubey.regrag.store.PgChunkIndex;
import dev.akdubey.regrag.store.StoreOutage;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Two replicas of the service (each with its own index in memory) on one real Postgres: neither loses what was
 * uploaded through the other, both answer from the same versions, and an ingest that fails half way leaves nothing.
 * Every test has a database of its own, which is dropped afterwards.
 *
 * @author Animesh Kumar Dubey
 */
@Tag("integration")
@EnabledIfEnvironmentVariable(named = "DATABASE_URL", matches = "postgresql://.+")
class ReplicasIntegrationTest {

    private static final String QUESTION = "How long are customer records kept after the relationship ends?";
    private static final String POLICY = """
            ---
            doc_id: %s
            title: %s
            version: %s
            effective_date: 2026-01-01
            owner: Fictional Test Office
            supersedes:
            ---

            ## 2 Retention

            ### 2.1 Customer records

            %s
            """;
    private static final String RETENTION_3 = POLICY.formatted("data-retention-policy", "Data Retention Policy", "3.0",
            "Customer records are kept for nine years after the end of the customer relationship.");
    private static final String TRAVEL = POLICY.formatted("travel-policy", "Travel Policy", "1.0",
            "Travel receipts are handed in within 14 days.");

    private final String name = "regrag_java_it_" + UUID.randomUUID().toString().substring(0, 8);
    private HikariDataSource admin;
    private HikariDataSource dataSource;
    private JdbcTemplate jdbc;

    /** One replica: its own engine and corpus service on the shared database. */
    private final class Replica {
        private final RagEngine engine;
        private final CorpusService corpus;

        Replica() {
            TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
            engine = new RagEngine(EngineSettings.defaults(), new HashingEmbedder(384), new PgChunkIndex(jdbc, tx, 100),
                    new ExtractiveGenerator(), EmbeddingCache.NONE, TestEngines.CLOCK);
            corpus = new CorpusService(engine, new JdbcDocumentStore(jdbc, tx),
                    new Binder(new MapConfigurationPropertySource(Map.of()))
                            .bindOrCreate("regrag", RegragProperties.class));
        }

        Replica start() {
            corpus.run(null);
            return this;
        }

        AskOutcome ask(String question) {
            corpus.sync(); // as AskService does before every question
            return engine.ask(question, null);
        }
    }

    private static HikariDataSource connect(String database) {
        Map<String, Object> db = StoreProfiles.databaseProperties(System.getenv("DATABASE_URL"));
        HikariDataSource ds = new HikariDataSource();
        String url = db.get("regrag.derived.datasource.url").toString();
        ds.setJdbcUrl(database == null ? url : url.replaceFirst("/[^/?]+(\\?|$)", "/" + database + "$1"));
        ds.setUsername(db.get("regrag.derived.datasource.username").toString());
        ds.setPassword(db.get("regrag.derived.datasource.password").toString());
        ds.setMaximumPoolSize(database == null ? 1 : 6);
        return ds;
    }

    @BeforeEach
    void createDatabase() {
        admin = connect(null);
        new JdbcTemplate(admin).execute("CREATE DATABASE " + name);
        dataSource = connect(name);
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();
        jdbc = new JdbcTemplate(dataSource);
    }

    @AfterEach
    void dropDatabase() {
        dataSource.close();
        new JdbcTemplate(admin).execute("DROP DATABASE " + name + " WITH (FORCE)");
        admin.close();
    }

    private long count(String table, String docId, String version) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table + " WHERE doc_id = ? AND version = ?", Long.class,
                docId, version);
    }

    @Test
    void uploadsThroughEitherReplicaAreKeptAndBothAnswerFromThem() {
        Replica a = new Replica().start();
        Replica b = new Replica().start();
        assertThat(b.ask(QUESTION).answer()).contains("seven years");
        a.corpus.upload(RETENTION_3, "retention.md");
        assertThat(b.ask(QUESTION).answer()).contains("nine years");
        b.corpus.upload(TRAVEL, "travel.md");
        assertThat(count("chunks", "data-retention-policy", "3.0")).isEqualTo(1);
        assertThat(count("chunks", "travel-policy", "1.0")).isEqualTo(1);
        b.corpus.reindexFolder(); // POST /v1/ingest without a document
        assertThat(count("documents", "data-retention-policy", "3.0")).isEqualTo(1);
        assertThat(count("documents", "travel-policy", "1.0")).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM chunks", Long.class)).isEqualTo(73);
        assertThat(a.ask(QUESTION).citations().getFirst().version()).isEqualTo("3.0");
        assertThat(a.engine.corpus().version()).isEqualTo(b.engine.corpus().version());
        assertThat(new Replica().start().ask(QUESTION).answer()).contains("nine years");
    }

    @Test
    void replicasThatIngestAtTheSameTimeDoNotDisturbEachOther() {
        CompletableFuture<Replica> first = CompletableFuture.supplyAsync(() -> new Replica().start());
        CompletableFuture<Replica> second = CompletableFuture.supplyAsync(() -> new Replica().start());
        Replica a = first.join();
        Replica b = second.join();
        CompletableFuture<?>[] uploads = new CompletableFuture<?>[10];
        for (int i = 0; i < uploads.length; i++) {
            Replica through = i % 2 == 0 ? a : b;
            String markdown = POLICY.formatted("extra-" + i + "-policy", "Extra Policy", "1.0", "Extra records " + i + ".");
            uploads[i] = CompletableFuture.runAsync(() -> through.corpus.upload(markdown, "extra.md"));
        }
        CompletableFuture.allOf(uploads).join();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM documents", Long.class)).isEqualTo(19);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM chunks", Long.class)).isEqualTo(81);
        a.corpus.sync();
        b.corpus.sync();
        assertThat(a.engine.corpus().documents()).hasSize(19);
        assertThat(b.engine.corpus().version()).isEqualTo(a.engine.corpus().version());
    }

    @Test
    void anIngestThatFailsHalfWayLeavesNothingBehind() {
        jdbc.execute("""
                CREATE FUNCTION refuse() RETURNS trigger AS 'BEGIN RAISE EXCEPTION ''disk full''; END' LANGUAGE plpgsql""");
        jdbc.execute("CREATE TRIGGER refuse BEFORE INSERT ON documents FOR EACH ROW "
                + "WHEN (NEW.doc_id = 'data-retention-policy' AND NEW.version = '2.0') EXECUTE FUNCTION refuse()");
        assertThatThrownBy(() -> new Replica().start()).isInstanceOf(DataAccessException.class);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM documents", Long.class)).isZero();
        jdbc.execute("DROP TRIGGER refuse ON documents");
        assertThat(new Replica().start().engine.corpus().documents()).hasSize(9);
    }

    @Test
    void searchRowsThatAnOlderReleaseDroppedAreWrittenAgain() {
        Replica a = new Replica().start();
        a.corpus.upload(RETENTION_3, "retention.md");
        // What the previous release does during a rolling update when a document is uploaded through it.
        jdbc.update("DELETE FROM chunks WHERE version = '3.0'");
        assertThat(a.ask(QUESTION).answer()).contains("nine years");
        assertThat(count("chunks", "data-retention-policy", "3.0")).isEqualTo(1);
    }

    @Test
    void aLargeCorpusAndALongWaitForAnotherReplicaStayInsideTheQueryTimeLimit() throws Exception {
        Replica a = new Replica().start();
        // Slow enough that one statement for all of them would need more than 3 seconds.
        jdbc.execute("CREATE FUNCTION slow() RETURNS trigger AS 'BEGIN PERFORM pg_sleep(0.008); RETURN NEW; END' "
                + "LANGUAGE plpgsql");
        jdbc.execute("CREATE TRIGGER slow BEFORE INSERT ON chunks FOR EACH ROW EXECUTE FUNCTION slow()");
        jdbc.setQueryTimeout(2);
        StringBuilder sections = new StringBuilder(TRAVEL);
        for (int i = 3; i < 403; i++) {
            sections.append("\n## ").append(i).append(" Rule\n\nReceipt number ").append(i).append(" is kept.\n");
        }
        a.corpus.upload(sections.toString(), "travel.md");
        assertThat(count("chunks", "travel-policy", "1.0")).isEqualTo(401);
        long lock = 0x7265677261674aL; // the number JdbcDocumentStore uses
        try (Connection other = dataSource.getConnection(); Statement s = other.createStatement()) {
            s.execute("SELECT pg_advisory_lock(" + lock + ")");
            CompletableFuture<?> upload = CompletableFuture.runAsync(() -> a.corpus.upload(RETENTION_3, "r.md"));
            Thread.sleep(3000);
            assertThat(upload).isNotDone();
            JdbcDocumentStore impatient = new JdbcDocumentStore(jdbc,
                    new TransactionTemplate(new DataSourceTransactionManager(dataSource)), Duration.ofMillis(100));
            assertThatThrownBy(() -> impatient.upsert(List.of(), List.of(), Map.of())).satisfies(e ->
                    assertThat(StoreOutage.is(e)).isTrue());
            s.execute("SELECT pg_advisory_unlock(" + lock + ")");
            upload.get(30, TimeUnit.SECONDS);
        }
        assertThat(count("chunks", "data-retention-policy", "3.0")).isEqualTo(1);
    }

    @Test
    void theGoldenSetOnPostgresStaysCloseToTheInMemoryNumbers() throws Exception {
        Replica a = new Replica().start();
        Map<String, Object> report = EvalRunner.run(a.engine, GoldenItem.load(TestEngines.GOLDEN,
                EvalCli.mapper()), 5, "postgres");
        // The numbers in the README. HNSW is approximate, so a question more or less is accepted.
        @SuppressWarnings("unchecked")
        Map<String, Map<String, Number>> retrieval = (Map<String, Map<String, Number>>) report.get("retrieval");
        @SuppressWarnings("unchecked")
        Map<String, Number> answer = (Map<String, Number>) report.get("answer");
        assertThat(retrieval.get("hybrid").get("recall@1").doubleValue()).isCloseTo(0.7823, within(0.02));
        assertThat(retrieval.get("hybrid").get("recall@5").doubleValue()).isCloseTo(0.9435, within(0.02));
        assertThat(answer.get("false_refusal_rate").doubleValue()).isCloseTo(0.1129, within(0.02));
        assertThat(answer.get("key_fact_recall").doubleValue()).isCloseTo(0.7385, within(0.02));
        assertThat(answer.get("refusal_recall").doubleValue()).isCloseTo(0.9412, within(0.001));
    }
}
