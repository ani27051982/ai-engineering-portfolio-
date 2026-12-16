package dev.akdubey.llmgateway.rag;

import dev.akdubey.llmgateway.config.GatewayProperties;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Service;

@Service
public class RagService {

    private final VectorStore store;
    private final Embedder embedder;
    private final GatewayProperties.RagProperties config;

    public RagService(VectorStore store, Embedder embedder, GatewayProperties properties) {
        this.store = store;
        this.embedder = embedder;
        this.config = properties.rag();
    }

    public int ingest(String tenantId, String documentId, String text) {
        List<String> pieces = TextChunker.chunk(text, config.chunkSize());
        List<DocumentChunk> chunks = new ArrayList<>(pieces.size());
        for (int i = 0; i < pieces.size(); i++) {
            chunks.add(new DocumentChunk(tenantId, documentId, i, pieces.get(i), embedder.embed(pieces.get(i))));
        }
        store.upsert(tenantId, documentId, chunks);
        return chunks.size();
    }

    public List<ScoredChunk> retrieve(String tenantId, String query) {
        return store.search(tenantId, embedder.embed(query), config.topK(), config.minScore());
    }
}
