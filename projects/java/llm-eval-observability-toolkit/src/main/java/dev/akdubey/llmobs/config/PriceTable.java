package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * The price table of {@code config/prices.yaml}: USD per 1M input and output tokens per exact model id. Prices are
 * read as decimal text (never through a double), and the cost is computed in {@link BigDecimal} and rounded
 * half-even to 8 places, the same arithmetic as the Python implementation's {@code Decimal}. An unknown model has
 * no price: the caller records the cost as null instead of zero, because a silent zero hides spend.
 *
 * @author Animesh Kumar Dubey
 */
public final class PriceTable {

    private static final String FILE = "config/prices.yaml";
    private static final BigDecimal MILLION = BigDecimal.valueOf(1_000_000);

    /** Input and output price per 1M tokens. */
    public record Price(BigDecimal input, BigDecimal output) {
    }

    private final Map<String, Price> models;

    public PriceTable(Map<String, Price> models) {
        this.models = Map.copyOf(models);
    }

    public static PriceTable load() {
        return fromYaml(SharedFiles.yaml(FILE));
    }

    public static PriceTable fromYaml(JsonNode root) {
        RuleFile file = new RuleFile(FILE, root).allow(Set.of("version", "currency", "unit", "models"));
        if (file.has("unit") && !"per_1m_tokens".equals(file.text("unit"))) {
            throw file.error("unit", "must be per_1m_tokens");
        }
        Map<String, Price> models = new LinkedHashMap<>();
        for (RuleFile m : file.members("models")) {
            m.allow(Set.of("input", "output")).number("input", 0, Double.MAX_VALUE);
            m.number("output", 0, Double.MAX_VALUE);
            models.put(m.path().substring((FILE + ".models.").length()),
                    new Price(new BigDecimal(m.raw("input").asText()), new BigDecimal(m.raw("output").asText())));
        }
        return new PriceTable(models);
    }

    public boolean knows(String model) {
        return model != null && models.containsKey(model);
    }

    /** Cost of a call, or null when the model is not in the table. */
    public BigDecimal cost(String model, long inputTokens, long outputTokens) {
        Price p = model == null ? null : models.get(model);
        if (p == null) {
            return null;
        }
        BigDecimal in = BigDecimal.valueOf(inputTokens).multiply(p.input()).divide(MILLION);
        BigDecimal out = BigDecimal.valueOf(outputTokens).multiply(p.output()).divide(MILLION);
        return in.add(out).setScale(8, RoundingMode.HALF_EVEN);
    }

    public Map<String, Price> models() {
        return models;
    }
}
