package dev.akdubey.regrag.pipeline;

import dev.akdubey.regrag.answer.AnswerGenerator;
import dev.akdubey.regrag.answer.AnthropicChat;
import dev.akdubey.regrag.answer.ExtractiveGenerator;
import dev.akdubey.regrag.answer.LlmGenerator;
import dev.akdubey.regrag.answer.MisattributingGenerator;
import dev.akdubey.regrag.answer.OpenAiChat;
import dev.akdubey.regrag.http.HttpTransport;
import java.time.Duration;
import java.util.function.UnaryOperator;

/**
 * Picks the answer generator by name. {@code auto} uses Anthropic when {@code ANTHROPIC_API_KEY} is set, else
 * OpenAI when {@code OPENAI_API_KEY} is set, else the extractive stand-in, so the default needs no key and calls no
 * model. Asking for {@code openai} or {@code anthropic} without its key is a configuration error.
 *
 * @author Animesh Kumar Dubey
 */
public final class Generators {

    /** Covers the model's thinking as well as the JSON answer. */
    static final int ANTHROPIC_MAX_TOKENS = 8000;

    private Generators() {
    }

    /** @param env reads a setting (an environment variable or a Spring property), null when unset */
    public static AnswerGenerator create(String name, UnaryOperator<String> env, HttpTransport transport) {
        String anthropicKey = blankToNull(env.apply("ANTHROPIC_API_KEY"));
        String openAiKey = blankToNull(env.apply("OPENAI_API_KEY"));
        Duration timeout = Duration.ofSeconds(60);
        String choice = name == null || name.isBlank() ? "auto" : name;
        if (choice.equals("auto")) {
            choice = anthropicKey != null ? "anthropic" : openAiKey != null ? "openai" : "extractive";
        }
        return switch (choice) {
            case "extractive" -> new ExtractiveGenerator();
            case "misattributing" -> new MisattributingGenerator();
            case "anthropic" -> new LlmGenerator(new AnthropicChat(transport,
                    orDefault(env.apply("ANTHROPIC_BASE_URL"), "https://api.anthropic.com"),
                    require(anthropicKey, "ANTHROPIC_API_KEY"),
                    orDefault(env.apply("ANTHROPIC_MODEL"), "claude-sonnet-5-5"), ANTHROPIC_MAX_TOKENS, timeout));
            case "openai" -> new LlmGenerator(new OpenAiChat(transport,
                    orDefault(env.apply("OPENAI_BASE_URL"), "https://api.openai.com/v1"),
                    require(openAiKey, "OPENAI_API_KEY"),
                    orDefault(env.apply("OPENAI_MODEL"), "gpt-4o-mini"), timeout));
            default -> throw new IllegalArgumentException(
                    "generator must be auto, extractive, misattributing, openai or anthropic, got '" + name + "'");
        };
    }

    private static String require(String value, String variable) {
        if (value == null) {
            throw new IllegalArgumentException(variable + " is required for this generator");
        }
        return value;
    }

    private static String orDefault(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value.strip();
    }

    private static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.strip();
    }
}
