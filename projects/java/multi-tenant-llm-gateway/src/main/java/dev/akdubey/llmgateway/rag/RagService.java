package dev.akdubey.llmgateway.rag;

import dev.akdubey.llmgateway.cache.ResponseCache;
import dev.akdubey.llmgateway.config.GatewayProperties;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Service;

/**
 * Service that chunks, embeds and stores tenant documents and retrieves
 * matching chunks.
 *
 * @author Animesh Kumar Dubey
 */
@Service
public class RagService {

    private final VectorStore store;
    private final Embedder embedder;
    private final GatewayProperties.RagProperties config;
    private final ResponseCache cache;

    public RagService(VectorStore store, Embedder embedder, GatewayProperties properties, ResponseCache cache) {
        this.store = store;
        this.embedder = embedder;
        this.config = properties.rag();
        this.cache = cache;
    }

    public int ingest(String tenantId, String documentId, String text) {
        List<String> pieces = TextChunker.chunk(text, config.chunkSize());
        List<DocumentChunk> chunks = new ArrayList<>(pieces.size());
        for (int i = 0; i < pieces.size(); i++) {
            chunks.add(new DocumentChunk(tenantId, documentId, i, pieces.get(i), embedder.embed(pieces.get(i))));
        }
        store.upsert(tenantId, documentId, chunks);
        // Cached answers may have been grounded in the old document set.
        cache.invalidateTenant(tenantId);
        return chunks.size();
    }

    public List<ScoredChunk> retrieve(String tenantId, String query) {
        return store.search(tenantId, embedder.embed(query), config.topK(), config.minScore());
    }

    public List<DocumentSummary> documents(String tenantId) {
        return store.documents(tenantId);
    }
}
