package dev.akdubey.llmgateway.provider;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.tools.ToolCallParser;
import java.util.List;
import java.util.stream.Collectors;

/** Shared helpers for remote adapters.
 *
 * @author Animesh Kumar Dubey
 */
final class PromptRendering {

    private PromptRendering() {
    }

    /**
     * Describes the text tool protocol to real models. The gateway, not the
     * provider, parses the reply, so every adapter stays a plain chat client.
     */
    static String toolInstructions(List<String> tools) {
        if (tools.isEmpty()) {
            return null;
        }
        return "You can call one tool by replying with a single line of the form '"
                + ToolCallParser.PREFIX + " <name> <arguments>' and nothing else. Available tools: "
                + String.join(", ", tools)
                + ". current_time takes no arguments. calculator takes an arithmetic expression."
                + " After you receive a tool result, answer the user normally.";
    }

    /** Tool results are sent back to remote models as user turns, since roles differ per vendor. */
    static String roleFor(ChatMessage m) {
        return "tool".equals(m.role()) ? "user" : m.role();
    }

    static String contentFor(ChatMessage m) {
        return "tool".equals(m.role()) ? "Tool result: " + m.content() : m.content();
    }

    static String joinedSystem(List<ChatMessage> messages, List<String> tools) {
        String system = messages.stream()
                .filter(m -> "system".equals(m.role()))
                .map(ChatMessage::content)
                .collect(Collectors.joining("\n\n"));
        String toolText = toolInstructions(tools);
        if (toolText != null) {
            system = system.isEmpty() ? toolText : system + "\n\n" + toolText;
        }
        return system;
    }
}
