package dev.akdubey.regrag.retrieval;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import dev.akdubey.regrag.http.HttpTransport;
import dev.akdubey.regrag.http.JdkHttpTransport;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * The HTTP embedding client: both request flavours, batching of large inputs, normalised vectors placed by
 * their index, every malformed answer rejected, and the JDK transport against a local HTTP server.
 *
 * @author Animesh Kumar Dubey
 */
class HttpEmbedderTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    /** Records each request and answers with vectors of the requested size, in reverse index order. */
    private static final class FakeEndpoint implements HttpTransport {
        final List<JsonNode> bodies = new ArrayList<>();
        final List<Map<String, String>> headers = new ArrayList<>();
        URI uri;
        int dims;
        String fixedBody;
        int status = 200;

        FakeEndpoint(int dims) {
            this.dims = dims;
        }

        @Override
        public Response post(URI uri, Map<String, String> headers, String jsonBody, Duration timeout) {
            this.uri = uri;
            this.headers.add(headers);
            try {
                JsonNode body = JSON.readTree(jsonBody);
                bodies.add(body);
                if (fixedBody != null) {
                    return new Response(status, fixedBody);
                }
                ObjectNode answer = JSON.createObjectNode();
                ArrayNode data = answer.putArray("data");
                for (int i = body.path("input").size() - 1; i >= 0; i--) {
                    ObjectNode item = data.addObject().put("index", i);
                    ArrayNode values = item.putArray("embedding");
                    for (int d = 0; d < dims; d++) {
                        values.add(d == 0 ? 3.0 : d == 1 ? 4.0 * (i + 1) : 0.0);
                    }
                }
                return new Response(status, answer.toString());
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    @Test
    void openAiFlavourSendsDimensionsAndReturnsNormalisedVectorsInInputOrder() {
        FakeEndpoint endpoint = new FakeEndpoint(4);
        HttpEmbedder embedder = new HttpEmbedder(endpoint, HttpEmbedder.Flavour.OPENAI, "https://api.example.com//",
                "sk-1", "text-embedding-3-small", 4, Duration.ofSeconds(3));

        List<float[]> vectors = embedder.embedAll(List.of("first", "second"));

        assertThat(endpoint.uri).hasToString("https://api.example.com/v1/embeddings");
        assertThat(endpoint.headers.getFirst()).containsEntry("Authorization", "Bearer sk-1");
        JsonNode body = endpoint.bodies.getFirst();
        assertThat(body.path("model").asText()).isEqualTo("text-embedding-3-small");
        assertThat(body.path("dimensions").asInt()).isEqualTo(4);
        assertThat(body.has("output_dimension")).isFalse();
        assertThat(body.path("input").toString()).isEqualTo("[\"first\",\"second\"]");
        assertThat(vectors.get(0)).containsExactly(0.6f, 0.8f, 0f, 0f);
        assertThat(Embedder.dot(vectors.get(1), vectors.get(1))).isCloseTo(1.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(embedder.name()).isEqualTo("openai:text-embedding-3-small-4");
        assertThat(embedder.dimensions()).isEqualTo(4);
        assertThat(embedder.standIn()).isFalse();
    }

    @Test
    void voyageFlavourUsesOutputDimensionAndLargeInputsGoInBatchesOf64() {
        FakeEndpoint endpoint = new FakeEndpoint(3);
        HttpEmbedder embedder = new HttpEmbedder(endpoint, HttpEmbedder.Flavour.VOYAGE, "https://voyage.test",
                "vk", "voyage-3", 3, Duration.ofSeconds(3));
        List<String> texts = IntStream.range(0, 130).mapToObj(i -> "text " + i).toList();

        List<float[]> vectors = embedder.embedAll(texts);

        assertThat(vectors).hasSize(130);
        assertThat(endpoint.bodies).extracting(b -> b.path("input").size()).containsExactly(64, 64, 2);
        assertThat(endpoint.bodies.getFirst().path("output_dimension").asInt()).isEqualTo(3);
        assertThat(endpoint.bodies.getFirst().has("dimensions")).isFalse();
        assertThat(embedder.embed("one")).hasSize(3);
        assertThat(embedder.name()).isEqualTo("voyage:voyage-3-3");
    }

    @Test
    void unusableAnswersAreErrors() {
        FakeEndpoint endpoint = new FakeEndpoint(2);
        HttpEmbedder embedder = new HttpEmbedder(endpoint, HttpEmbedder.Flavour.OPENAI, "http://e", "k", "m", 2,
                Duration.ofSeconds(1));

        endpoint.status = 429;
        assertThatThrownBy(() -> embedder.embed("x")).isInstanceOf(HttpEmbedder.EmbeddingException.class)
                .hasMessage("embedding endpoint returned HTTP 429");
        endpoint.status = 200;

        endpoint.fixedBody = "not json";
        assertThatThrownBy(() -> embedder.embed("x")).hasMessage("embedding response is not valid JSON");

        endpoint.fixedBody = "{\"data\": []}";
        assertThatThrownBy(() -> embedder.embed("x")).hasMessage("embedding response has 0 vectors for 1 inputs");

        endpoint.fixedBody = "{\"error\": \"nope\"}";
        assertThatThrownBy(() -> embedder.embed("x")).hasMessage("embedding response has 0 vectors for 1 inputs");

        endpoint.fixedBody = "{\"data\": [{\"index\": 0, \"embedding\": [1, 2, 3]}]}";
        assertThatThrownBy(() -> embedder.embed("x"))
                .hasMessage("embedding item has index 0 and 3 dimensions, expected 2");

        endpoint.fixedBody = "{\"data\": [{\"index\": 5, \"embedding\": [1, 2]}]}";
        assertThatThrownBy(() -> embedder.embed("x"))
                .hasMessage("embedding item has index 5 and 2 dimensions, expected 2");

        endpoint.fixedBody = "{\"data\": [{\"embedding\": [1, 2]}]}";
        assertThatThrownBy(() -> embedder.embed("x"))
                .hasMessage("embedding item has index -1 and 2 dimensions, expected 2");
    }

    @Test
    void normaliseLeavesTheZeroVectorAlone() {
        float[] zero = {0f, 0f};
        assertThat(Embedder.normalise(zero)).containsExactly(0f, 0f);
        assertThat(Embedder.normalise(new float[] {0f, 2f})).containsExactly(0f, 1f);
    }

    @Test
    void theDefaultEmbedAllEmbedsEachText() {
        Embedder upper = new Embedder() {
            @Override
            public String name() {
                return "len";
            }

            @Override
            public int dimensions() {
                return 1;
            }

            @Override
            public boolean standIn() {
                return true;
            }

            @Override
            public float[] embed(String text) {
                return new float[] {text.length()};
            }
        };
        assertThat(upper.embedAll(List.of("a", "abc"))).extracting(v -> v[0]).containsExactly(1f, 3f);
    }

    @Test
    void jdkTransportPostsJsonWithHeadersAndReportsStatusAndFailures() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        List<String> seen = new ArrayList<>();
        server.createContext("/v1/embeddings", exchange -> {
            seen.add(exchange.getRequestMethod() + " " + exchange.getRequestHeaders().getFirst("Content-Type") + " "
                    + exchange.getRequestHeaders().getFirst("Authorization") + " "
                    + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] answer = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(201, answer.length);
            exchange.getResponseBody().write(answer);
            exchange.close();
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            HttpTransport transport = new JdkHttpTransport();
            HttpTransport.Response response = transport.post(URI.create("http://127.0.0.1:" + port + "/v1/embeddings"),
                    Map.of("Authorization", "Bearer t"), "{\"a\":1}", Duration.ofSeconds(5));

            assertThat(response.status()).isEqualTo(201);
            assertThat(response.ok()).isTrue();
            assertThat(response.body()).isEqualTo("{\"ok\":true}");
            assertThat(seen).containsExactly("POST application/json Bearer t {\"a\":1}");
            assertThat(new HttpTransport.Response(503, "").ok()).isFalse();
            assertThat(new HttpTransport.Response(199, "").ok()).isFalse();
        } finally {
            server.stop(0);
        }
        URI closed = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1/embeddings");
        assertThatThrownBy(() -> new JdkHttpTransport().post(closed, Map.of(), "{}", Duration.ofSeconds(2)))
                .isInstanceOf(HttpTransport.TransportException.class)
                .hasMessageStartingWith("POST 127.0.0.1 failed: ");
    }
}
