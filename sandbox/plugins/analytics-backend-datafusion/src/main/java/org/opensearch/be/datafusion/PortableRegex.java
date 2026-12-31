/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.be.datafusion;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Parser for the portable field-masking regular-expression subset.
 *
 * <p>The input is a {@link java.util.regex.Pattern} expression and a {@link java.util.regex.Matcher#replaceAll(String)}
 * replacement string, as used by the Lucene field-masking implementation. The parser accepts only a strict subset of
 * the Java syntax and translates it into a canonical form whose meaning does not depend on dialect-specific parsing:
 *
 * <ul>
 *   <li>every literal code point is written as {@code \x{h..h}};</li>
 *   <li>character classes contain only {@code \x{h..h}} items and ranges, optionally negated;</li>
 *   <li>{@code .} and the shorthand classes {@code \d}, {@code \w}, {@code \s} (and their negations) are expanded into
 *       explicit classes that reproduce the {@code java.util.regex} defaults (no flags, ASCII shorthand classes, Java
 *       line terminators);</li>
 *   <li>the anchors {@code ^}, {@code \A} and {@code \z} are kept as they are;</li>
 *   <li>replacement captures are written as {@code ${n}} and literal dollar signs as {@code $$}.</li>
 * </ul>
 *
 * <p>The canonical pattern is accepted with identical semantics by {@code java.util.regex} and by the Rust
 * {@code regex} crate, without lookaround. Java's {@code $} and {@code \Z} also match before a line terminator that ends
 * the input, which has no lookaround-free equivalent; they are rejected in favour of {@code \z}. Patterns that can
 * match the empty string are rejected, because Java and other engines differ in how empty matches are iterated (Java
 * may even split surrogate pairs).
 *
 * @opensearch.internal
 */
final class PortableRegex {

    /** The largest bound accepted in a {@code {n,m}} repetition. */
    public static final int MAX_REPETITION = 1000;

    /** Java's default line terminators, see {@link java.util.regex.Pattern}. */
    private static final String LINE_TERMINATORS = "\\x{a}\\x{d}\\x{85}\\x{2028}\\x{2029}";

    /** Java's {@code .} without DOTALL: any code point except a line terminator. */
    private static final String DOT = "[^" + LINE_TERMINATORS + "]";

    private static final int[][] DIGIT = { { '0', '9' } };
    private static final int[][] WORD = { { '0', '9' }, { 'A', 'Z' }, { '_', '_' }, { 'a', 'z' } };
    private static final int[][] SPACE = { { '\t', '\r' }, { ' ', ' ' } };

    private final String expression;
    private final StringBuilder canonical = new StringBuilder();
    private int position;
    private int captureCount;

    private PortableRegex(String expression) {
        this.expression = expression;
    }

    /** The result of parsing a pattern: its canonical form and its number of capturing groups. */
    public record ParsedPattern(String canonicalPattern, int captureCount) {
    }

    /**
     * Validates a {@link java.util.regex.Pattern} expression against the portable subset and returns its canonical form.
     *
     * @throws IllegalArgumentException if the expression is invalid or uses a construct outside the portable subset
     */
    public static ParsedPattern parsePattern(String expression) {
        Pattern compiled;
        try {
            compiled = Pattern.compile(expression);
        } catch (PatternSyntaxException e) {
            throw new IllegalArgumentException("invalid field-masking regular expression [" + expression + "]", e);
        }
        PortableRegex parser = new PortableRegex(expression);
        parser.parseAlternation();
        if (parser.position != expression.length()) {
            throw parser.unsupported("an unbalanced ')'");
        }
        if (compiled.matcher("").find()) {
            // With ^, \A and \z as the only assertions, a pattern that can match the empty string anywhere can match
            // it at position 0 of the empty input.
            throw new IllegalArgumentException(
                "field-masking regular expression [" + expression + "] can match the empty string, which is not supported"
            );
        }
        assert parser.captureCount == compiled.matcher("").groupCount();
        return new ParsedPattern(parser.canonical.toString(), parser.captureCount);
    }

    /**
     * Translates a {@link java.util.regex.Matcher#replaceAll(String)} replacement into the canonical template syntax,
     * following the Java rules: a backslash escapes the next character, and {@code $} is followed by the longest
     * sequence of digits that still forms a valid capture number.
     */
    public static String canonicalReplacement(String replacement, int captureCount) {
        StringBuilder result = new StringBuilder(replacement.length() + 8);
        int cursor = 0;
        while (cursor < replacement.length()) {
            char character = replacement.charAt(cursor++);
            if (character == '\\') {
                if (cursor == replacement.length()) {
                    throw new IllegalArgumentException("field-masking regex replacement [" + replacement + "] ends with a backslash");
                }
                appendLiteralReplacement(result, replacement.charAt(cursor++));
            } else if (character == '$') {
                if (cursor == replacement.length() || isAsciiDigit(replacement.charAt(cursor)) == false) {
                    throw new IllegalArgumentException(
                        "field-masking regex replacement [" + replacement + "] uses '$' without a capture number; use '\\$' for a literal"
                    );
                }
                int group = replacement.charAt(cursor++) - '0';
                while (cursor < replacement.length() && isAsciiDigit(replacement.charAt(cursor))) {
                    int extended = group * 10 + (replacement.charAt(cursor) - '0');
                    if (extended > captureCount) {
                        break;
                    }
                    group = extended;
                    cursor++;
                }
                if (group > captureCount) {
                    throw new IllegalArgumentException(
                        "field-masking regex replacement references capture $"
                            + group
                            + " but the pattern has "
                            + captureCount
                            + " captures"
                    );
                }
                result.append("${").append(group).append('}');
            } else {
                appendLiteralReplacement(result, character);
            }
        }
        return result.toString();
    }

    private static void appendLiteralReplacement(StringBuilder result, char character) {
        if (character == '$') {
            result.append("$$");
        } else {
            result.append(character);
        }
    }

    private void parseAlternation() {
        parseSequence();
        while (position < expression.length() && expression.charAt(position) == '|') {
            position++;
            canonical.append('|');
            parseSequence();
        }
    }

    private void parseSequence() {
        while (position < expression.length()) {
            char next = expression.charAt(position);
            if (next == '|' || next == ')') {
                return;
            }
            boolean assertion = parseAtom();
            if (parseQuantifier() && assertion) {
                throw unsupported("a quantified anchor");
            }
        }
    }

    /** Parses one atom and returns whether it is a zero-width assertion. */
    private boolean parseAtom() {
        int codePoint = expression.codePointAt(position);
        position += Character.charCount(codePoint);
        switch (codePoint) {
            case '(':
                if (expression.startsWith("?", position)) {
                    if (expression.startsWith("?:", position) == false) {
                        throw new IllegalArgumentException(
                            "field-masking regular expression [" + expression + "] uses unsupported construct [" + specialGroupToken() + "]"
                        );
                    }
                    position += 2;
                    canonical.append("(?:");
                } else {
                    captureCount++;
                    canonical.append('(');
                }
                parseAlternation();
                if (position >= expression.length() || expression.charAt(position) != ')') {
                    throw unsupported("an unclosed group");
                }
                position++;
                canonical.append(')');
                return false;
            case '[':
                parseClass();
                return false;
            case '.':
                canonical.append(DOT);
                return false;
            case '^':
                canonical.append('^');
                return true;
            case '$':
                throw endAnchorNotSupported("$");
            case '\\':
                if (expression.startsWith("Z", position)) {
                    throw endAnchorNotSupported("\\Z");
                }
                if (expression.startsWith("z", position) || expression.startsWith("A", position)) {
                    canonical.append('\\').append(expression.charAt(position++));
                    return true;
                }
                Escape escape = parseEscape(false);
                if (escape.negated() == false && escape.ranges().length == 1 && escape.ranges()[0][0] == escape.ranges()[0][1]) {
                    appendHex(escape.ranges()[0][0]);
                } else {
                    appendClass(List.of(escape.ranges()), escape.negated());
                }
                return false;
            case '*':
            case '+':
            case '?':
            case '{':
                throw unsupported("a dangling quantifier");
            default:
                checkScalar(codePoint);
                appendHex(codePoint);
                return false;
        }
    }

    private String specialGroupToken() {
        for (String token : new String[] { "?<=", "?<!", "?<" }) {
            if (expression.startsWith(token, position)) {
                return "(" + token;
            }
        }
        return "(" + expression.substring(position, Math.min(expression.length(), position + 2));
    }

    /** Parses an optional greedy quantifier and returns whether one was present. */
    private boolean parseQuantifier() {
        if (position >= expression.length()) {
            return false;
        }
        char next = expression.charAt(position);
        switch (next) {
            case '*':
            case '+':
            case '?':
                position++;
                canonical.append(next);
                break;
            case '{':
                int close = expression.indexOf('}', position);
                String body = close < 0 ? "" : expression.substring(position + 1, close);
                if (body.matches("[0-9]{1,4}(,([0-9]{1,4})?)?") == false) {
                    throw unsupported("a malformed repetition");
                }
                int comma = body.indexOf(',');
                int min = Integer.parseInt(comma < 0 ? body : body.substring(0, comma));
                int max = comma < 0 ? min : comma == body.length() - 1 ? -1 : Integer.parseInt(body.substring(comma + 1));
                if (min > MAX_REPETITION || max > MAX_REPETITION) {
                    throw unsupported("a repetition bound above " + MAX_REPETITION);
                }
                position = close + 1;
                canonical.append('{').append(body).append('}');
                break;
            default:
                return false;
        }
        if (position < expression.length() && "?+*{".indexOf(expression.charAt(position)) >= 0) {
            throw new IllegalArgumentException("lazy, possessive and stacked regex quantifiers are not supported in [" + expression + "]");
        }
        return true;
    }

    private void parseClass() {
        boolean negated = expression.startsWith("^", position);
        if (negated) {
            position++;
        }
        List<int[]> ranges = new ArrayList<>();
        boolean first = true;
        while (true) {
            if (position >= expression.length()) {
                throw unsupported("an unclosed character class");
            }
            char next = expression.charAt(position);
            if (next == ']') {
                if (first) {
                    throw unsupported("an unescaped ']' at the start of a character class");
                }
                position++;
                break;
            }
            if (next == '[') {
                throw unsupported("a nested character class or POSIX class");
            }
            if (expression.startsWith("&&", position)) {
                throw unsupported("character class intersection");
            }
            if (next == '-' && first == false && expression.startsWith("]", position + 1) == false) {
                throw unsupported("an ambiguous '-' in a character class");
            }
            int[][] start = parseClassItem();
            first = false;
            if (expression.startsWith("-", position) && expression.startsWith("]", position + 1) == false) {
                position++;
                if (position >= expression.length() || "[]-".indexOf(expression.charAt(position)) >= 0) {
                    throw unsupported("an ambiguous character class range");
                }
                int[][] end = parseClassItem();
                if (isSingle(start) == false || isSingle(end) == false) {
                    throw unsupported("a character class range with a shorthand class endpoint");
                }
                ranges.add(new int[] { start[0][0], end[0][0] });
            } else {
                ranges.addAll(List.of(start));
            }
        }
        appendClass(ranges, negated);
    }

    private int[][] parseClassItem() {
        int codePoint = expression.codePointAt(position);
        position += Character.charCount(codePoint);
        if (codePoint == '\\') {
            Escape escape = parseEscape(true);
            return escape.ranges();
        }
        checkScalar(codePoint);
        return new int[][] { { codePoint, codePoint } };
    }

    /** A parsed escape: a set of code-point ranges, optionally negated (only for {@code \D}, {@code \W}, {@code \S}). */
    private record Escape(int[][] ranges, boolean negated) {
    }

    private Escape parseEscape(boolean inClass) {
        if (position >= expression.length()) {
            throw unsupported("a trailing backslash");
        }
        int codePoint = expression.codePointAt(position);
        position += Character.charCount(codePoint);
        if (codePoint >= 128 || Character.isLetterOrDigit(codePoint) == false) {
            // Java treats a backslash before any character that is not an ASCII letter or digit as a literal.
            checkScalar(codePoint);
            return literal(codePoint);
        }
        switch (codePoint) {
            case 't':
                return literal('\t');
            case 'n':
                return literal('\n');
            case 'r':
                return literal('\r');
            case 'f':
                return literal('\f');
            case 'a':
                return literal(0x07);
            case 'e':
                return literal(0x1B);
            case 'x':
                return literal(parseHexEscape());
            case 'd':
                return new Escape(DIGIT, false);
            case 'w':
                return new Escape(WORD, false);
            case 's':
                return new Escape(SPACE, false);
            case 'D':
            case 'W':
            case 'S':
                if (inClass) {
                    throw unsupported("a negated shorthand class inside a character class");
                }
                return new Escape(codePoint == 'D' ? DIGIT : codePoint == 'W' ? WORD : SPACE, true);
            default:
                throw new IllegalArgumentException(
                    "field-masking regular expression ["
                        + expression
                        + "] contains an unsupported escape [\\"
                        + Character.toString(codePoint)
                        + "]"
                );
        }
    }

    private int parseHexEscape() {
        String digits;
        if (expression.startsWith("{", position)) {
            int close = expression.indexOf('}', position);
            digits = expression.substring(position + 1, close);
            position = close + 1;
        } else {
            digits = expression.substring(position, position + 2);
            position += 2;
        }
        int codePoint = Integer.parseInt(digits, 16);
        checkScalar(codePoint);
        return codePoint;
    }

    private void appendClass(List<int[]> ranges, boolean negated) {
        canonical.append(negated ? "[^" : "[");
        for (int[] range : ranges) {
            appendHex(range[0]);
            if (range[1] != range[0]) {
                canonical.append('-');
                appendHex(range[1]);
            }
        }
        canonical.append(']');
    }

    private void appendHex(int codePoint) {
        canonical.append("\\x{").append(Integer.toHexString(codePoint)).append('}');
    }

    private void checkScalar(int codePoint) {
        if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
            throw unsupported("an unpaired surrogate");
        }
    }

    private static Escape literal(int codePoint) {
        return new Escape(new int[][] { { codePoint, codePoint } }, false);
    }

    private static boolean isSingle(int[][] ranges) {
        return ranges.length == 1 && ranges[0][0] == ranges[0][1];
    }

    private static boolean isAsciiDigit(char character) {
        return character >= '0' && character <= '9';
    }

    private IllegalArgumentException endAnchorNotSupported(String anchor) {
        return new IllegalArgumentException(
            "field-masking regular expression ["
                + expression
                + "] uses '"
                + anchor
                + "', which also matches before a final line terminator; use '\\z' to anchor at the end of the input"
        );
    }

    private IllegalArgumentException unsupported(String construct) {
        return new IllegalArgumentException("field-masking regular expression [" + expression + "] contains " + construct);
    }
}
