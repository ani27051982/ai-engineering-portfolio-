package dev.akdubey.llmgateway.tools;

import java.math.BigDecimal;
import java.math.MathContext;
import org.springframework.stereotype.Component;

/**
 * Evaluates + - * / and parentheses over decimal numbers with a small
 * recursive-descent parser. Nothing is ever passed to a script engine.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class CalculatorTool implements Tool {

    private static final int MAX_LENGTH = 200;

    @Override
    public String name() {
        return "calculator";
    }

    @Override
    public String description() {
        return "Evaluates an arithmetic expression with + - * / and parentheses, e.g. 2*(3+4).";
    }

    @Override
    public String execute(String arguments) {
        if (arguments == null || arguments.isBlank()) {
            throw new IllegalArgumentException("expression is required");
        }
        if (arguments.length() > MAX_LENGTH) {
            throw new IllegalArgumentException("expression is too long");
        }
        Parser parser = new Parser(arguments.replaceAll("\\s+", ""));
        BigDecimal value = parser.expression();
        if (parser.pos != parser.input.length()) {
            throw new IllegalArgumentException("unexpected character at position " + parser.pos);
        }
        return value.stripTrailingZeros().toPlainString();
    }

    private static final class Parser {
        private final String input;
        private int pos;

        Parser(String input) {
            this.input = input;
        }

        BigDecimal expression() {
            BigDecimal value = term();
            while (pos < input.length() && (peek() == '+' || peek() == '-')) {
                char op = input.charAt(pos++);
                BigDecimal rhs = term();
                value = op == '+' ? value.add(rhs) : value.subtract(rhs);
            }
            return value;
        }

        BigDecimal term() {
            BigDecimal value = factor();
            while (pos < input.length() && (peek() == '*' || peek() == '/')) {
                char op = input.charAt(pos++);
                BigDecimal rhs = factor();
                if (op == '/') {
                    if (rhs.signum() == 0) {
                        throw new IllegalArgumentException("division by zero");
                    }
                    value = value.divide(rhs, MathContext.DECIMAL64);
                } else {
                    value = value.multiply(rhs);
                }
            }
            return value;
        }

        BigDecimal factor() {
            if (pos >= input.length()) {
                throw new IllegalArgumentException("unexpected end of expression");
            }
            char c = peek();
            if (c == '-') {
                pos++;
                return factor().negate();
            }
            if (c == '(') {
                pos++;
                BigDecimal value = expression();
                if (pos >= input.length() || peek() != ')') {
                    throw new IllegalArgumentException("missing closing parenthesis");
                }
                pos++;
                return value;
            }
            int start = pos;
            while (pos < input.length() && (Character.isDigit(peek()) || peek() == '.')) {
                pos++;
            }
            if (start == pos) {
                throw new IllegalArgumentException("unexpected character at position " + pos);
            }
            return new BigDecimal(input.substring(start, pos));
        }

        char peek() {
            return input.charAt(pos);
        }
    }
}
