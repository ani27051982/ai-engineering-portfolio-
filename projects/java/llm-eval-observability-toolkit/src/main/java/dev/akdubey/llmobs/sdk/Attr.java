package dev.akdubey.llmobs.sdk;

/**
 * Span attribute names. The {@code gen_ai.*} names follow the OpenTelemetry GenAI semantic conventions; the
 * {@code app.*}, {@code user.*}, {@code tool.*} and {@code llmobs.*} names are this toolkit's own tags. The
 * names are fixed by {@code schemas/span.v1.schema.json}, shared with the Python implementation.
 *
 * @author Animesh Kumar Dubey
 */
public final class Attr {

    public static final String GEN_AI_SYSTEM = "gen_ai.system";
    public static final String GEN_AI_OPERATION = "gen_ai.operation.name";
    public static final String GEN_AI_REQUEST_MODEL = "gen_ai.request.model";
    public static final String GEN_AI_RESPONSE_MODEL = "gen_ai.response.model";
    public static final String GEN_AI_REQUEST_MAX_TOKENS = "gen_ai.request.max_tokens";
    public static final String GEN_AI_REQUEST_TEMPERATURE = "gen_ai.request.temperature";
    public static final String GEN_AI_INPUT_TOKENS = "gen_ai.usage.input_tokens";
    public static final String GEN_AI_OUTPUT_TOKENS = "gen_ai.usage.output_tokens";
    public static final String GEN_AI_FINISH_REASONS = "gen_ai.response.finish_reasons";
    public static final String GEN_AI_PROMPT = "gen_ai.prompt";
    public static final String GEN_AI_COMPLETION = "gen_ai.completion";

    public static final String APP = "app.name";
    public static final String ROUTE = "app.route";
    public static final String USER = "user.id";
    public static final String TOOL_NAME = "tool.name";
    public static final String VARIANT = "llmobs.variant";
    public static final String RUN_ID = "llmobs.run_id";
    public static final String DATASET_ITEM = "llmobs.dataset_item";
    public static final String RETRIEVAL_DOCUMENTS = "llmobs.retrieval.documents";
    public static final String REDACTIONS_PROMPT = "llmobs.redactions.prompt";
    public static final String REDACTIONS_COMPLETION = "llmobs.redactions.completion";
    public static final String ERROR_TYPE = "error.type";

    private Attr() {
    }
}
