package dev.akdubey.llmgateway.provider;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.tools.ToolCallParser;
import java.util.List;

/**
 * Deterministic offline provider. It lets the whole gateway run and be tested
 * without network access or API keys.
 *
 * <ul>
 *   <li>If tools are offered and the last user turn starts with {@code /tool},
 *       it returns that line verbatim, simulating a model that requests a tool.</li>
 *   <li>If the last turn is a tool result, it summarises the result.</li>
 *   <li>Otherwise it echoes the last user message, followed by any system context.</li>
 * </ul>
 *
 * @author Animesh Kumar Dubey
 */
public class EchoProvider implements LlmProvider {

    @Override
    public String name() {
        return "echo";
    }

    @Override
    public ProviderResponse complete(ProviderRequest request) {
        List<ChatMessage> messages = request.messages();
        ChatMessage last = messages.get(messages.size() - 1);
        String content;
        if ("tool".equals(last.role())) {
            content = "[echo:" + request.model() + "] " + last.content();
        } else {
            String userText = lastUserMessage(messages);
            if (!request.tools().isEmpty() && userText.strip().startsWith(ToolCallParser.PREFIX)) {
                content = userText.strip();
            } else {
                StringBuilder sb = new StringBuilder("[echo:").append(request.model()).append("] ").append(userText);
                messages.stream()
                        .filter(m -> "system".equals(m.role()) && m.content().startsWith(CONTEXT_MARKER))
                        .forEach(m -> sb.append("\n").append(m.content()));
                content = sb.toString();
            }
        }
        return new ProviderResponse(content, TokenEstimator.estimate(messages), TokenEstimator.estimate(content));
    }

    /** Marker used by the RAG augmenter so the echo provider can show retrieved context. */
    public static final String CONTEXT_MARKER = "Context:";

    private static String lastUserMessage(List<ChatMessage> messages) {
        for (int i = messages.size() - 1; i >= 0; i--) {
            if ("user".equals(messages.get(i).role())) {
                return messages.get(i).content();
            }
        }
        return "";
    }
}
