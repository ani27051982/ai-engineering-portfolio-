package dev.frauddecisioning.messaging;

import com.networknt.schema.Error;
import com.networknt.schema.Schema;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.decision.Transaction;
import dev.frauddecisioning.events.DecisionEvent;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * Encodes and decodes Kafka messages and validates every one against its JSON Schema, on produce and on consume.
 * The schemas are the files under schemas/ at the repository root, packaged into the jar under /schemas.
 *
 * @author Animesh Kumar Dubey
 */
public class MessageCodec {

    public static final int SCHEMA_VERSION = 1;
    public static final String DECISIONS_SCHEMA = "schemas/fraud.decisions.v1.schema.json";
    public static final String RESOLUTIONS_SCHEMA = "schemas/fraud.review-resolutions.v1.schema.json";

    private final ObjectMapper mapper = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            // Fields in the order the records declare them.
            .disable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .build();
    private final Schema decisionsSchema;
    private final Schema resolutionsSchema;

    public MessageCodec() {
        SchemaRegistry registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
        this.decisionsSchema = load(registry, DECISIONS_SCHEMA);
        this.resolutionsSchema = load(registry, RESOLUTIONS_SCHEMA);
    }

    private static Schema load(SchemaRegistry registry, String path) {
        try (InputStream in = MessageCodec.class.getClassLoader().getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalStateException("Schema not on the classpath: " + path);
            }
            return registry.getSchema(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Deterministic event id: the same event re-sent after a relay retry keeps its id. */
    public static UUID eventId(DecisionEvent.Type type, String transactionId) {
        return UUID.nameUUIDFromBytes((type.name() + ":" + transactionId).getBytes(StandardCharsets.UTF_8));
    }

    public DecisionEventMessage toMessage(DecisionEvent event) {
        Transaction tx = event.transaction();
        DecisionEventMessage.TransactionPayload payload = tx == null ? null
                : new DecisionEventMessage.TransactionPayload(tx.amount().toPlainString(), tx.currency(),
                tx.merchantCategory(), tx.country(), tx.deviceId(), tx.timestamp().toString());
        return new DecisionEventMessage(SCHEMA_VERSION, eventId(event.type(), event.transactionId()).toString(),
                event.type().name(), event.recordedAt().toString(), event.transactionId(), event.accountId(),
                event.decision().name(), event.score(), event.reasons(), event.fallbackUsed(), event.modelVersion(),
                payload);
    }

    /** JSON for topic fraud.decisions; throws {@link InvalidMessageException} if it breaks the schema. */
    public String encodeDecisionEvent(DecisionEvent event) {
        JsonNode node = mapper.valueToTree(toMessage(event));
        validate(decisionsSchema, node, "fraud.decisions");
        return write(node);
    }

    public DecisionEventMessage decodeDecisionEvent(String json) {
        JsonNode node = parse(json);
        requireVersion(node);
        validate(decisionsSchema, node, "fraud.decisions");
        return mapper.convertValue(node, DecisionEventMessage.class);
    }

    /** Rebuilds the event record from a stored message (used to show the Postgres outbox as an event list). */
    public DecisionEvent toEvent(long sequence, DecisionEventMessage m) {
        DecisionEventMessage.TransactionPayload p = m.transaction();
        Transaction tx = p == null ? null : new Transaction(m.transactionId(), m.accountId(), new BigDecimal(p.amount()),
                p.currency(), p.merchantCategory(), p.country(), p.deviceId(), Instant.parse(p.timestamp()));
        return new DecisionEvent(sequence, DecisionEvent.Type.valueOf(m.eventType()), Instant.parse(m.occurredAt()),
                m.transactionId(), m.accountId(), tx, Decision.valueOf(m.decision()), m.score(),
                m.reasons() == null ? List.of() : m.reasons(), m.fallbackUsed(), m.modelVersion());
    }

    public String encodeResolution(ReviewResolutionMessage message) {
        JsonNode node = mapper.valueToTree(message);
        validate(resolutionsSchema, node, "fraud.review-resolutions");
        return write(node);
    }

    public ReviewResolutionMessage decodeResolution(String json) {
        JsonNode node = parse(json);
        requireVersion(node);
        validate(resolutionsSchema, node, "fraud.review-resolutions");
        return mapper.convertValue(node, ReviewResolutionMessage.class);
    }

    private JsonNode parse(String json) {
        if (json == null || json.isBlank()) {
            throw new InvalidMessageException("Empty message");
        }
        try {
            return mapper.readTree(json);
        } catch (JacksonException e) {
            throw new InvalidMessageException("Not valid JSON: " + e.getOriginalMessage(), e);
        }
    }

    private static void requireVersion(JsonNode node) {
        JsonNode version = node.get("schemaVersion");
        if (version == null || !version.canConvertToInt() || version.asInt() != SCHEMA_VERSION) {
            throw new InvalidMessageException("Unsupported schemaVersion " + version + ", this consumer reads "
                    + SCHEMA_VERSION);
        }
    }

    private static void validate(Schema schema, JsonNode node, String topic) {
        List<Error> errors = schema.validate(node);
        if (!errors.isEmpty()) {
            throw new InvalidMessageException("Message breaks the " + topic + " v" + SCHEMA_VERSION + " schema: "
                    + errors.stream().map(Error::toString).sorted().collect(Collectors.joining("; ")));
        }
    }

    private String write(JsonNode node) {
        try {
            return mapper.writeValueAsString(node);
        } catch (JacksonException e) {
            throw new IllegalStateException(e);
        }
    }
}
