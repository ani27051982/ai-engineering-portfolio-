package dev.akdubey.llmgateway.tools;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import org.springframework.stereotype.Component;

/**
 * Evaluates + - * / and parentheses over decimal numbers with a small
 * recursive-descent parser. Nothing is ever passed to a script engine. Results are exact; only a
 * division that has no end, such as 1/3, is rounded, and that once, in the result.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class CalculatorTool implements Tool {

    private static final int MAX_LENGTH = 200;
    /** Digits kept while calculating with an endless fraction, and digits of it that are shown. */
    private static final MathContext WORKING = new MathContext(250);
    private static final int SHOWN_DIGITS = 34;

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
        Parser parser = new Parser(arguments);
        BigDecimal value = parser.expression();
        parser.skipBlanks();
        if (parser.pos != parser.input.length()) {
            throw new IllegalArgumentException("unexpected character at position " + parser.pos);
        }
        if (parser.rounded) {
            // What is left of 1/3*3-1 is far below anything 200 characters can write: that is zero.
            value = value.setScale(Math.min(value.scale(), MAX_LENGTH), RoundingMode.HALF_UP);
            int integerDigits = value.precision() - value.scale();
            value = value.round(new MathContext(Math.max(SHOWN_DIGITS, integerDigits + 1)));
        }
        return value.stripTrailingZeros().toPlainString();
    }

    private static final class Parser {
        private final String input;
        private int pos;
        private boolean rounded;

        Parser(String input) {
            this.input = input;
        }

        BigDecimal expression() {
            BigDecimal value = term();
            while (hasNext() && (peek() == '+' || peek() == '-')) {
                char op = input.charAt(pos++);
                BigDecimal rhs = term();
                value = op == '+' ? value.add(rhs) : value.subtract(rhs);
            }
            return value;
        }

        BigDecimal term() {
            BigDecimal value = factor();
            while (hasNext() && (peek() == '*' || peek() == '/')) {
                char op = input.charAt(pos++);
                BigDecimal rhs = factor();
                if (op == '/') {
                    if (rhs.signum() == 0) {
                        throw new IllegalArgumentException("division by zero");
                    }
                    value = divide(value, rhs);
                } else {
                    value = value.multiply(rhs);
                }
                if (rounded) {
                    value = value.round(WORKING);
                }
            }
            return value;
        }

        BigDecimal divide(BigDecimal value, BigDecimal by) {
            try {
                return value.divide(by);
            } catch (ArithmeticException endless) {
                rounded = true;
                return value.divide(by, WORKING);
            }
        }

        BigDecimal factor() {
            if (!hasNext()) {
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
                if (!hasNext() || peek() != ')') {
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

        /** Blanks may stand between numbers and signs, not inside a number: 1 2+3 is an error, not 15. */
        boolean hasNext() {
            skipBlanks();
            return pos < input.length();
        }

        void skipBlanks() {
            while (pos < input.length() && Character.isWhitespace(input.charAt(pos))) {
                pos++;
            }
        }

        char peek() {
            return input.charAt(pos);
        }
    }
}
