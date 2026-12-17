package dev.akdubey.llmgateway.rag;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests for the in-memory vector store: tenant partitions, ranking, upserts and
 * listings.
 *
 * @author Animesh Kumar Dubey
 */
class InMemoryVectorStoreTest {

    private final HashingEmbedder embedder = new HashingEmbedder(512);
    private final InMemoryVectorStore store = new InMemoryVectorStore();

    private DocumentChunk chunk(String tenant, String doc, String text) {
        return new DocumentChunk(tenant, doc, 0, text, embedder.embed(text));
    }

    @Test
    void searchNeverCrossesTenantPartitions() {
        store.upsert("a", "doc", List.of(chunk("a", "doc", "kubernetes cluster autoscaling policy")));
        store.upsert("b", "doc", List.of(chunk("b", "doc", "kubernetes cluster autoscaling policy")));

        List<ScoredChunk> hits = store.search("a", embedder.embed("kubernetes autoscaling"), 10, 0.0);

        assertThat(hits).hasSize(1);
        assertThat(hits).allSatisfy(h -> assertThat(h.chunk().tenantId()).isEqualTo("a"));
        assertThat(store.search("c", embedder.embed("kubernetes autoscaling"), 10, 0.0)).isEmpty();
    }

    @Test
    void ranksRelevantChunkFirst() {
        store.upsert("a", "d1", List.of(chunk("a", "d1", "invoice payment terms are thirty days")));
        store.upsert("a", "d2", List.of(chunk("a", "d2", "the office cafeteria serves lunch at noon")));

        List<ScoredChunk> hits = store.search("a", embedder.embed("when is lunch served"), 2, 0.0);

        assertThat(hits.get(0).chunk().documentId()).isEqualTo("d2");
    }

    @Test
    void rejectsChunksTaggedWithAnotherTenant() {
        assertThatThrownBy(() -> store.upsert("a", "doc", List.of(chunk("b", "doc", "x"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void upsertReplacesExistingDocument() {
        store.upsert("a", "doc", List.of(chunk("a", "doc", "one"), chunk("a", "doc", "two")));
        store.upsert("a", "doc", List.of(chunk("a", "doc", "three")));
        assertThat(store.count("a")).isEqualTo(1);
    }

    @Test
    void listsEachTenantsDocumentsWithChunkCounts() {
        store.upsert("a", "d1", List.of(chunk("a", "d1", "first"),
                new DocumentChunk("a", "d1", 1, "second", embedder.embed("second"))));
        store.upsert("a", "d2", List.of(chunk("a", "d2", "other")));
        store.upsert("b", "d3", List.of(chunk("b", "d3", "beta")));
        store.upsert("a", "d1", List.of(chunk("a", "d1", "replaced")));

        assertThat(store.documents("a")).extracting(DocumentSummary::documentId).containsExactlyInAnyOrder("d1", "d2");
        assertThat(store.documents("a")).filteredOn(d -> d.documentId().equals("d1")).singleElement()
                .satisfies(d -> {
                    assertThat(d.chunks()).isEqualTo(1);
                    assertThat(d.updatedAt()).isNotNull();
                });
        assertThat(store.documents("c")).isEmpty();
    }
}
