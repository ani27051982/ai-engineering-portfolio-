package dev.akdubey.llmgateway.api;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.matchesPattern;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests for tool calling: calculator, current time, tool errors and tools not
 * offered.
 *
 * @author Animesh Kumar Dubey
 */
class ToolCallingTest extends AbstractApiTest {

    private Map<String, Object> toolChat(String prompt, List<String> tools) {
        return Map.of("model", "fast", "tools", tools,
                "messages", List.of(Map.of("role", "user", "content", prompt)));
    }

    @Test
    void calculatorToolIsExecutedAndResultReturned() throws Exception {
        chat(ALPHA, toolChat("/tool calculator 2*(3+4)", List.of("calculator")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.toolCalls[0].name").value("calculator"))
                .andExpect(jsonPath("$.toolCalls[0].arguments").value("2*(3+4)"))
                .andExpect(jsonPath("$.toolCalls[0].result").value("14"))
                .andExpect(jsonPath("$.content").value(containsString("calculator returned: 14")))
                .andExpect(jsonPath("$.cached").value(false));
    }

    @Test
    void currentTimeToolReturnsIsoInstant() throws Exception {
        chat(ALPHA, toolChat("/tool current_time", List.of("current_time")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.toolCalls[0].result").value(matchesPattern("\\d{4}-\\d{2}-\\d{2}T.*Z")));
    }

    @Test
    void toolErrorsAreReturnedToTheModelNotThrown() throws Exception {
        chat(ALPHA, toolChat("/tool calculator 1/0", List.of("calculator")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.toolCalls[0].result").value("error: division by zero"));
    }

    @Test
    void toolNotOfferedInRequestIsNotRun() throws Exception {
        chat(ALPHA, toolChat("/tool current_time", List.of("calculator")))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.toolCalls[0].result").value(containsString("not available")));
    }

    @Test
    void toolSyntaxWithoutToolsIsPlainText() throws Exception {
        chat(ALPHA, "fast", "/tool calculator 5+5")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.toolCalls").doesNotExist());
    }
}
