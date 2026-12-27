package dev.akdubey.llmgateway.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests for the calculator tool evaluating arithmetic and rejecting anything
 * else.
 *
 * @author Animesh Kumar Dubey
 */
class CalculatorToolTest {

    private final CalculatorTool calculator = new CalculatorTool();

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "1+2|3",
            "2*(3+4)|14",
            "10/4|2.5",
            "-3+5|2",
            "(1.5+1.5)*2|6",
            "2-3-4|-5",
            "8/2/2|2",
            "12345678901234567890/1|12345678901234567890",
            "100000000000000001/1|100000000000000001",
            "1/3*3|1",
            "1/3*3-1|0",
            "1/3|0.3333333333333333333333333333333333",
            "100000000000000000000000000000000000000/3*3|100000000000000000000000000000000000000",
            " ( 1 + 2 ) * 3 |9"
    })
    void evaluates(String expression, String expected) {
        assertThat(calculator.execute(expression)).isEqualTo(expected);
    }

    @Test
    void rejectsAnythingThatIsNotArithmetic() {
        assertThatThrownBy(() -> calculator.execute("java.lang.Runtime")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> calculator.execute("2+")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> calculator.execute("(2+3")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> calculator.execute("1/0")).hasMessage("division by zero");
        assertThatThrownBy(() -> calculator.execute("1 2+3")).hasMessage("unexpected character at position 2");
    }
}
