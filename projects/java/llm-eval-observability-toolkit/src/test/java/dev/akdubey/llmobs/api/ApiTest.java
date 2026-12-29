package dev.akdubey.llmobs.api;

import static dev.akdubey.llmobs.support.TestSpans.T0;
import static dev.akdubey.llmobs.support.TestSpans.batch;
import static dev.akdubey.llmobs.support.TestSpans.error;
import static dev.akdubey.llmobs.support.TestSpans.llm;
import static dev.akdubey.llmobs.support.TestSpans.span;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.akdubey.llmobs.cli.LocalToolkit;
import dev.akdubey.llmobs.offline.DatasetItem;
import dev.akdubey.llmobs.store.Store;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

/**
 * The HTTP API end to end in one Spring context over the in-memory store: auth, rate limiting, ingest with
 * synchronous online evaluation, trace queries, metrics, alerts, offline runs and the ops endpoints.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {
        "llmobs.api-keys=key-main,key-rate,key-bad",
        "llmobs.ingest-rate-per-second=0.5",
        "llmobs.ingest-burst=3",
        "llmobs.alerts-enabled=false",
        "llmobs.online-evals-async=false"})
@AutoConfigureMockMvc
@AutoConfigureObservability
class ApiTest {

    private static final String A = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static final String B = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    @Autowired
    MockMvc mvc;

    @Autowired
    Store store;

    private final ObjectMapper json = new ObjectMapper();

    private ResultActions ingest(String key, ObjectNode body) throws Exception {
        var req = post("/v1/traces").contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsString(body));
        if (key != null) {
            req.header("X-API-Key", key);
        }
        return mvc.perform(req);
    }

    @Test
    void ingestQueryAndMetricsFlow() throws Exception {
        ingest("key-main", batch(
                span(A, "a000000000000001", null, "agent support-bot", "agent", 0, 2000),
                llm(A, "a000000000000002", "a000000000000001", "support.answer", "standin-pro", 100, 1800,
                        "Your order BF-1 shipped on Monday and arrives Thursday."),
                error(llm(B, "b000000000000001", null, "support.answer", "standin-lite", 5000, 300, null), "timeout"),
                llm("XYZ", "c000000000000001", null, "r", "standin-pro", 0, 1, "x")))
                .andExpect(status().isOk())
                .andExpect(header().exists("X-Request-Id"))
                .andExpect(jsonPath("$.accepted").value(3))
                .andExpect(jsonPath("$.rejected", hasSize(1)));

        mvc.perform(get("/v1/traces")).andExpect(status().isOk())
                .andExpect(jsonPath("$.traces", hasSize(2)))
                .andExpect(jsonPath("$.traces[0].trace_id").value(B));
        mvc.perform(get("/v1/traces").param("status", "ERROR")).andExpect(jsonPath("$.traces", hasSize(1)));
        mvc.perform(get("/v1/traces").param("status", "maybe")).andExpect(status().isBadRequest());
        mvc.perform(get("/v1/traces/" + A)).andExpect(status().isOk())
                .andExpect(jsonPath("$.spans", hasSize(2)))
                .andExpect(jsonPath("$.spans[1].depth").value(1))
                .andExpect(jsonPath("$.spans[1].offset_ms").value(100.0))
                .andExpect(jsonPath("$.spans[1].evals[?(@.evaluator == 'refusal')].passed").value(true));
        mvc.perform(get("/v1/traces/" + "c".repeat(32))).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404));

        mvc.perform(get("/v1/metrics/summary").param("window", "1h").param("group_by", "model")
                        .param("end", T0.plusSeconds(60).toString()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.groups[0].key").value("standin-lite"))
                .andExpect(jsonPath("$.groups[0].error_rate").value(1.0))
                .andExpect(jsonPath("$.groups[1].cost_usd").value(0.0045));
        mvc.perform(get("/v1/metrics/summary").param("window", "7d")).andExpect(status().isBadRequest());
        mvc.perform(get("/v1/metrics/summary").param("end", "yesterday")).andExpect(status().isBadRequest());

        mvc.perform(get("/metrics")).andExpect(status().isOk())
                .andExpect(content().string(containsString("llmobs_spans_ingested_total")))
                .andExpect(content().string(containsString("llmobs_eval_results_total")));
    }

    @Test
    void authAndRateLimit() throws Exception {
        ObjectNode body = batch(span("dddddddddddddddddddddddddddddddd", "d000000000000001", null, "s", "chain", 0, 1));
        ingest(null, body).andExpect(status().isUnauthorized());
        ingest("nope", body).andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.error").value("unknown API key"));
        for (int i = 0; i < 3; i++) {
            ingest("key-rate", body).andExpect(status().isOk());
        }
        ingest("key-rate", body).andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "2"));
        mvc.perform(post("/v1/traces").header("X-API-Key", "key-bad").contentType(MediaType.APPLICATION_JSON)
                .content("{not json")).andExpect(status().isBadRequest());
        mvc.perform(post("/v1/traces").header("X-API-Key", "key-bad").contentType(MediaType.APPLICATION_JSON)
                .content("{\"spans\": 3}")).andExpect(status().isBadRequest());
    }

    @Test
    void alertsEvaluateAndList() throws Exception {
        mvc.perform(post("/v1/alerts/evaluate").param("at", "2026-12-02T00:00:00Z")).andExpect(status().isUnauthorized());
        mvc.perform(post("/v1/alerts/evaluate").header("X-API-Key", "key-main").param("at", "2026-12-02T00:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.evaluated_at").value("2026-12-02T00:00:00.000Z"))
                .andExpect(jsonPath("$.transitions").isArray());
        mvc.perform(get("/v1/alerts")).andExpect(status().isOk()).andExpect(jsonPath("$.alerts").isArray());
        mvc.perform(get("/v1/alerts").param("state", "sleeping")).andExpect(status().isBadRequest());
    }

    @Test
    void offlineRunsStoreListAndCompare() throws Exception {
        LocalToolkit kit = LocalToolkit.create(Clock.systemUTC());
        List<DatasetItem> items = DatasetItem.load(DatasetItem.DEFAULT_DATASET);
        Instant at = Instant.parse("2026-12-01T00:00:00Z");
        for (String v : List.of("pro", "lite", "lite-v2")) {
            ObjectNode report = kit.offlineRunner().run(DatasetItem.DEFAULT_DATASET, items, v, at, null);
            mvc.perform(post("/v1/offline/runs").contentType(MediaType.APPLICATION_JSON)
                    .content(json.writeValueAsString(report))).andExpect(status().isUnauthorized());
            mvc.perform(post("/v1/offline/runs").header("X-API-Key", "key-main").contentType(MediaType.APPLICATION_JSON)
                    .content(json.writeValueAsString(report))).andExpect(status().isOk())
                    .andExpect(jsonPath("$.stored").value(true));
        }
        mvc.perform(get("/v1/offline/runs")).andExpect(jsonPath("$.runs", hasSize(3)));
        mvc.perform(get("/v1/offline/runs/offline-lite")).andExpect(jsonPath("$.summary.pass_rate").value(0.9375));
        mvc.perform(get("/v1/offline/runs/offline-nope")).andExpect(status().isNotFound());
        mvc.perform(get("/v1/offline/compare").param("baseline", "offline-pro").param("candidate", "offline-lite-v2"))
                .andExpect(jsonPath("$.passed").value(true));
        mvc.perform(get("/v1/offline/compare").param("baseline", "offline-pro").param("candidate", "offline-lite"))
                .andExpect(jsonPath("$.passed").value(false))
                .andExpect(jsonPath("$.failures[0]").value("pass_rate"));
        mvc.perform(get("/v1/offline/compare").param("baseline", "offline-pro")).andExpect(status().isBadRequest());
        String noTime = store.offlineRun("offline-lite").orElseThrow().toString()
                .replaceFirst("\"created_at\":\"[^\"]*\"", "\"created_at\":\"x\"");
        for (String body : List.of(noTime, "{\"spans\":[]} x")) {
            mvc.perform(post(body.equals(noTime) ? "/v1/offline/runs" : "/v1/traces").header("X-API-Key", "key-main")
                    .contentType(MediaType.APPLICATION_JSON).content(body)).andExpect(status().isBadRequest());
        }
        mvc.perform(post("/v1/offline/runs").header("X-API-Key", "key-main").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"run_id\":\"x\"}"))
                .andExpect(status().isBadRequest());
        assertThat(store.offlineRuns()).hasSize(3);
        // A stored report of other items cannot be compared: 422, not a verdict.
        ObjectNode fewer = store.offlineRun("offline-lite-v2").orElseThrow().deepCopy();
        fewer.withArray("items").remove(0);
        store.saveOfflineRun("offline-lite-v2", fewer);
        mvc.perform(get("/v1/offline/compare").param("baseline", "offline-pro").param("candidate", "offline-lite-v2"))
                .andExpect(status().isUnprocessableEntity()).andExpect(jsonPath("$.status").value(422));
    }

    @Test
    void opsEndpoints() throws Exception {
        mvc.perform(get("/healthz")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("ok"));
        mvc.perform(get("/readyz")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("ready"));
        mvc.perform(get("/healthz").header("X-Request-Id", "abc-123"))
                .andExpect(header().string("X-Request-Id", "abc-123"));
    }

    @Test
    void theKeyIsCheckedBeforeTheBodyAndTheBodyIsBounded() throws Exception {
        mvc.perform(post("/v1/traces").contentType(MediaType.APPLICATION_JSON).content("{nope"))
                .andExpect(status().isUnauthorized()).andExpect(jsonPath("$.error").value("missing X-API-Key"));
        byte[] large = ("{\"spans\": [], \"pad\": \"" + "x".repeat(8 * 1024 * 1024) + "\"}").getBytes(
                StandardCharsets.UTF_8);
        mvc.perform(post("/v1/traces").header("X-API-Key", "key-bad").contentType(MediaType.APPLICATION_JSON)
                .content(large)).andExpect(status().isPayloadTooLarge()).andExpect(jsonPath("$.status").value(413));
        // Without a Content-Length (a chunked body) the bytes are counted while they are read.
        mvc.perform(context -> {
            MockHttpServletRequest chunked = new MockHttpServletRequest(context, "POST", "/v1/traces") {
                @Override
                public long getContentLengthLong() {
                    return -1;
                }
            };
            chunked.addHeader("X-API-Key", "key-bad");
            chunked.setContentType(MediaType.APPLICATION_JSON_VALUE);
            chunked.setContent(large);
            return chunked;
        }).andExpect(status().isPayloadTooLarge());
    }

    @Test
    void emptyParametersMeanNoFilter() throws Exception {
        for (String path : List.of("/v1/traces?route=&app=&model=&status=&min_latency_ms=&limit=",
                "/v1/alerts?state=&rule=&limit=", "/v1/metrics/summary?window=&group_by=&end=")) {
            mvc.perform(get(URI.create(path))).andExpect(status().isOk());
        }
    }

    @Test
    void aNumberThatIsNotFiniteCostsOnlyItsSpan() throws Exception {
        String good = json.writeValueAsString(span("e".repeat(32), "e000000000000001", null, "s", "chain", 0, 1));
        StringBuilder spans = new StringBuilder(good);
        List<String> bad = List.of("NaN", "Infinity", "-Infinity", "1e400", "1".repeat(400));
        for (int i = 0; i < bad.size(); i++) {
            spans.append(", ").append(good.replace("e000000000000001", "e00000000000001" + i)
                    .replaceFirst("\"attributes\":\\{", "\"attributes\":{\"x\":" + bad.get(i) + ","));
        }
        mvc.perform(post("/v1/traces").header("X-API-Key", "key-main").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"spans\": [" + spans.toString().replace(",}", "}") + "]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.accepted").value(1))
                .andExpect(jsonPath("$.rejected", hasSize(5)));
    }

    @Test
    void readParametersThatPostgresCouldNotTakeAreRefused() throws Exception {
        for (String path : List.of("/v1/traces?route=%00", "/v1/alerts?rule=a%00", "/v1/offline/compare?baseline=%00&candidate=b",
                "/v1/metrics/summary?end=9999-12-31T00:00:00Z", "/v1/metrics/summary?end=0001-01-01T00:00:00Z")) {
            mvc.perform(get(URI.create(path))).andExpect(status().isBadRequest());
        }
    }
}
