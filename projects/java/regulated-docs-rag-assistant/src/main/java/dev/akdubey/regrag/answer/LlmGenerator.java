package dev.akdubey.regrag.answer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.regrag.corpus.Chunk;
import dev.akdubey.regrag.policy.RefusalReason;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.text.Sentences;
import dev.akdubey.regrag.text.Texts;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.ToDoubleFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Answers with a real chat model under a cite-or-refuse system prompt and a strict JSON output schema (the same
 * prompt and schema as the Python build):
 *
 * <pre>{"refused": false, "sentences": [{"text": "...", "citations": ["[doc_id §section]"]}]}</pre>
 *
 * Output that is not exactly that shape (not JSON, a missing field, an empty text, a citation that is not a
 * marker, more than 12 sentences or 6 citations) is malformed and becomes an {@code UNSUPPORTED_ANSWER} refusal;
 * it is never shown. A model refusal becomes {@code NO_EVIDENCE}.
 *
 * @author Animesh Kumar Dubey
 */
public final class LlmGenerator implements AnswerGenerator {

    private static final Logger log = LoggerFactory.getLogger(LlmGenerator.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    static final int MAX_SENTENCES = 12;
    static final int MAX_CITATIONS = 6;

    public static final String SYSTEM_PROMPT = """
            You answer questions about the internal policies of Northwind Payments Ltd using ONLY the
            sources given to you. Rules:
            1. Every sentence of your answer must be supported by the sources and must cite at least one source by
               its marker, exactly as written, for example [kyc-cdd-policy \u00a73.2].
            2. Do not use outside knowledge, do not guess and do not give legal advice or a decision on a specific case.
            3. If the sources do not contain the answer, refuse.
            Reply with one JSON object and nothing else, in this schema:
            {"refused": false, "sentences": [{"text": "...", "citations": ["[doc_id \u00a7section]"]}]}
            or, when you cannot answer from the sources:
            {"refused": true, "sentences": []}""";

    private final ChatModel model;

    public LlmGenerator(ChatModel model) {
        this.model = model;
    }

    @Override
    public String name() {
        return model.name();
    }

    @Override
    public boolean standIn() {
        return false;
    }

    @Override
    public Generated generate(String question, List<RankedChunk> hits, ToDoubleFunction<String> idf) {
        String raw;
        try {
            raw = model.complete(SYSTEM_PROMPT, userPrompt(question, hits));
        } catch (ChatModel.LlmException e) {
            log.warn("model call failed: generator={} error=\"{}\"", name(), e.getMessage());
            return Generated.modelFailure("model call failed");
        }
        Optional<Generated> parsed = parse(raw);
        if (parsed.isEmpty()) {
            log.warn("malformed model output: generator={}", name());
            return Generated.modelFailure("malformed model output");
        }
        return parsed.get();
    }

    /** Sources, each introduced by its marker, then the question. */
    public static String userPrompt(String question, List<RankedChunk> hits) {
        List<String> parts = new ArrayList<>(List.of("Sources:"));
        for (RankedChunk h : hits) {
            Chunk c = h.chunk();
            parts.add(new Marker(c.docId(), c.section()).render() + " " + c.title() + ", version " + c.version()
                    + ", section " + c.section() + " " + c.sectionHeading() + ":\n" + c.text());
        }
        parts.add("Question: " + question);
        return String.join("\n\n", parts);
    }

    /** Parses and validates the model's reply; empty when it is malformed. */
    static Optional<Generated> parse(String raw) {
        if (raw == null) {
            return Optional.empty();
        }
        // Models sometimes wrap JSON in a markdown fence despite the instruction.
        String text = raw.strip().replaceAll("(?m)^```(?:json)?\\s*|\\s*```$", "");
        JsonNode root;
        try {
            root = JSON.readTree(text);
        } catch (Exception e) {
            return Optional.empty();
        }
        if (root == null || !root.isObject() || !root.path("refused").isBoolean()) {
            return Optional.empty();
        }
        JsonNode sentences = root.path("sentences");
        if (!sentences.isMissingNode() && !sentences.isArray() || sentences.size() > MAX_SENTENCES) {
            return Optional.empty();
        }
        List<AnswerSentence> out = new ArrayList<>();
        for (JsonNode s : sentences) {
            JsonNode t = s.path("text");
            JsonNode cites = s.path("citations");
            if (!t.isTextual() || t.asText().isEmpty() || t.asText().length() > 1200 || !cites.isArray()
                    || cites.isEmpty() || cites.size() > MAX_CITATIONS) {
                return Optional.empty();
            }
            List<Marker> markers = new ArrayList<>();
            for (JsonNode c : cites) {
                Optional<Marker> m = c.isTextual() ? Marker.parse(c.asText()) : Optional.empty();
                if (m.isEmpty()) {
                    return Optional.empty();
                }
                markers.add(m.get());
            }
            if (!Texts.storable(t.asText())) {
                return Optional.empty(); // the audit record could not hold it
            }
            // Each sentence is checked on its own, or a supported one would carry an invented one with it.
            Sentences.split(Marker.strip(t.asText())).forEach(part -> out.add(new AnswerSentence(part, markers)));
        }
        if (out.isEmpty() && !root.path("refused").asBoolean() && !sentences.isEmpty()) {
            return Optional.empty(); // nothing but markers: not an answer, and not a refusal either
        }
        if (root.path("refused").asBoolean() || out.isEmpty()) {
            return Optional.of(Generated.refuse(RefusalReason.NO_EVIDENCE, "the model found no answer in the sources"));
        }
        return Optional.of(Generated.of(out));
    }
}
