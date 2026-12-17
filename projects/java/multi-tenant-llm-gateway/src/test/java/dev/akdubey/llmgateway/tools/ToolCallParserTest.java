package dev.akdubey.llmgateway.tools;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * Tests for parsing tool calls with and without arguments and ignoring ordinary
 * text.
 *
 * @author Animesh Kumar Dubey
 */
class ToolCallParserTest {

    @Test
    void parsesNameAndArguments() {
        var call = ToolCallParser.parse("  /tool calculator 2 * 3 ").orElseThrow();
        assertThat(call.name()).isEqualTo("calculator");
        assertThat(call.arguments()).isEqualTo("2 * 3");
    }

    @Test
    void parsesToolWithoutArguments() {
        assertThat(ToolCallParser.parse("/tool current_time").orElseThrow().arguments()).isEmpty();
    }

    @Test
    void ignoresOrdinaryTextAndMultiLineReplies() {
        assertThat(ToolCallParser.parse("The answer is 4")).isEmpty();
        assertThat(ToolCallParser.parse("/tool calculator 1+1\nand more")).isEmpty();
        assertThat(ToolCallParser.parse("/toolbox x")).isEmpty();
    }
}
