package dev.akdubey.llmgateway.rag;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory store with one partition per tenant. Isolation is structural:
 * a search only ever reads the caller's partition, and every returned chunk
 * is checked once more against the tenant id as a defence in depth.
 *
 * @author Animesh Kumar Dubey
 */
public class InMemoryVectorStore implements VectorStore {

    private final Map<String, Map<String, List<DocumentChunk>>> partitions = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Instant>> updatedAt = new ConcurrentHashMap<>();

    @Override
    public void upsert(String tenantId, String documentId, List<DocumentChunk> chunks) {
        for (DocumentChunk c : chunks) {
            if (!tenantId.equals(c.tenantId())) {
                throw new IllegalArgumentException("chunk tenant does not match partition");
            }
        }
        partitions.computeIfAbsent(tenantId, id -> new ConcurrentHashMap<>()).put(documentId, List.copyOf(chunks));
        updatedAt.computeIfAbsent(tenantId, id -> new ConcurrentHashMap<>()).put(documentId, Instant.now());
    }

    @Override
    public List<ScoredChunk> search(String tenantId, float[] query, int topK, double minScore) {
        Map<String, List<DocumentChunk>> partition = partitions.getOrDefault(tenantId, Map.of());
        return partition.values().stream()
                .flatMap(List::stream)
                .filter(c -> tenantId.equals(c.tenantId()))
                .map(c -> new ScoredChunk(c, HashingEmbedder.cosine(query, c.embedding())))
                .filter(s -> s.score() >= minScore)
                .sorted(Comparator.comparingDouble(ScoredChunk::score).reversed())
                .limit(topK)
                .toList();
    }

    @Override
    public int count(String tenantId) {
        return partitions.getOrDefault(tenantId, Map.of()).values().stream().mapToInt(List::size).sum();
    }

    @Override
    public List<DocumentSummary> documents(String tenantId) {
        Map<String, Instant> times = updatedAt.getOrDefault(tenantId, Map.of());
        return partitions.getOrDefault(tenantId, Map.of()).entrySet().stream()
                .map(e -> new DocumentSummary(e.getKey(), e.getValue().size(), times.get(e.getKey())))
                .sorted(Comparator.comparing(DocumentSummary::updatedAt, Comparator.nullsLast(Comparator.reverseOrder()))
                        .thenComparing(DocumentSummary::documentId))
                .toList();
    }
}
