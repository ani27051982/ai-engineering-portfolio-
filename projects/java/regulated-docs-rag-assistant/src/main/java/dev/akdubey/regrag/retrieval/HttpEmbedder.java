package dev.akdubey.regrag.retrieval;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.regrag.http.HttpTransport;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * A real embedding endpoint over plain HTTP. Two request flavours share the response shape
 * ({@code data[i].embedding}):
 *
 * <ul>
 *   <li>{@code openai}: {@code POST /v1/embeddings} with {@code dimensions} (OpenAI text-embedding-3 models
 *       shorten their output to any size, so 384 works).</li>
 *   <li>{@code voyage}: the Voyage AI endpoint that Anthropic recommends for embeddings, with
 *       {@code output_dimension} and {@code input_type} (question or document). Voyage offers 256, 512, 1024 or
 *       2048 dimensions, so with it {@code REGRAG_EMBEDDING_DIMENSIONS} must be one of those, and Postgres cannot be
 *       used: its column is {@code vector(384)}.</li>
 * </ul>
 *
 * A vector of the wrong size, a non-2xx status or a malformed body is an error: the retriever must not mix
 * vectors from different models.
 *
 * @author Animesh Kumar Dubey
 */
public final class HttpEmbedder implements Embedder {

    public enum Flavour { OPENAI, VOYAGE }

    /** The output sizes Voyage offers. */
    public static final Set<Integer> VOYAGE_DIMENSIONS = new TreeSet<>(Set.of(256, 512, 1024, 2048));

    private static final ObjectMapper JSON = new ObjectMapper();
    /** A question is one short text and someone waits for it, so it gets less time than a batch of the corpus. */
    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(10);

    private final HttpTransport transport;
    private final Flavour flavour;
    private final URI endpoint;
    private final String apiKey;
    private final String model;
    private final int dimensions;
    private final Duration timeout;

    public HttpEmbedder(HttpTransport transport, Flavour flavour, String baseUrl, String apiKey, String model,
            int dimensions, Duration timeout) {
        this.transport = transport;
        this.flavour = flavour;
        this.endpoint = URI.create(baseUrl.replaceAll("/+$", "") + "/v1/embeddings");
        this.apiKey = apiKey;
        this.model = model;
        this.dimensions = dimensions;
        this.timeout = timeout;
    }

    @Override
    public String name() {
        return flavour.name().toLowerCase() + ":" + model + "-" + dimensions;
    }

    @Override
    public int dimensions() {
        return dimensions;
    }

    @Override
    public boolean standIn() {
        return false;
    }

    @Override
    public float[] embed(String text) {
        return embedAll(List.of(text)).getFirst();
    }

    @Override
    public float[] embedQuery(String text) {
        Duration limit = timeout.compareTo(QUERY_TIMEOUT) < 0 ? timeout : QUERY_TIMEOUT;
        return batch(List.of(text), "query", limit).getFirst();
    }

    @Override
    public List<float[]> embedAll(List<String> texts) {
        List<float[]> out = new ArrayList<>(texts.size());
        // Batches of 64 keep each request well under the providers' input limits.
        for (int from = 0; from < texts.size(); from += 64) {
            out.addAll(batch(texts.subList(from, Math.min(texts.size(), from + 64)), "document", timeout));
        }
        return out;
    }

    private List<float[]> batch(List<String> texts, String inputType, Duration limit) {
        ObjectNode body = JSON.createObjectNode().put("model", model);
        texts.forEach(body.putArray("input")::add);
        body.put(flavour == Flavour.OPENAI ? "dimensions" : "output_dimension", dimensions);
        if (flavour == Flavour.VOYAGE) {
            body.put("input_type", inputType);
        }
        HttpTransport.Response response;
        try {
            response = transport.post(endpoint, Map.of("Authorization", "Bearer " + apiKey), body.toString(), limit);
        } catch (HttpTransport.TransportException e) {
            throw new EmbeddingException("embedding endpoint unreachable: " + e.getMessage());
        }
        if (!response.ok()) {
            throw new EmbeddingException("embedding endpoint returned HTTP " + response.status());
        }
        try {
            JsonNode data = JSON.readTree(response.body()).path("data");
            if (!data.isArray() || data.size() != texts.size()) {
                throw new EmbeddingException("embedding response has " + data.size() + " vectors for "
                        + texts.size() + " inputs");
            }
            float[][] vectors = new float[texts.size()][];
            for (JsonNode item : data) {
                int index = item.path("index").asInt(-1);
                JsonNode values = item.path("embedding");
                if (index < 0 || index >= texts.size() || values.size() != dimensions) {
                    throw new EmbeddingException("embedding item has index " + index + " and "
                            + values.size() + " dimensions, expected " + dimensions);
                }
                float[] v = new float[dimensions];
                for (int i = 0; i < dimensions; i++) {
                    v[i] = (float) values.get(i).asDouble();
                }
                vectors[index] = Embedder.normalise(v);
            }
            return List.of(vectors);
        } catch (EmbeddingException e) {
            throw e;
        } catch (Exception e) {
            throw new EmbeddingException("embedding response is not valid JSON");
        }
    }

    /** The embedding endpoint failed or answered something unusable. */
    public static class EmbeddingException extends RuntimeException {
        public EmbeddingException(String message) {
            super(message);
        }
    }
}
