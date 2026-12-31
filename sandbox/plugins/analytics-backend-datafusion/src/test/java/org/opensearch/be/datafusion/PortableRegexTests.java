/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.be.datafusion;

import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.test.OpenSearchTestCase;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.hamcrest.Matchers.containsString;

public class PortableRegexTests extends OpenSearchTestCase {

    /**
     * The same vectors are checked against the native implementation in
     * the Rust tests of the native masking, see rust/src/masking.rs.
     */
    private static final String VECTORS = "portable_regex_vectors.json";

    public void testSharedVectors() throws IOException {
        List<Map<String, String>> vectors = loadVectors();
        assertFalse(vectors.isEmpty());
        for (Map<String, String> vector : vectors) {
            String name = vector.get("name");
            Canonical replacement = Canonical.of(vector.get("pattern"), vector.get("replacement"));
            // The expected value is what the Lucene field-masking implementation produces.
            assertEquals(
                name,
                vector.get("expected"),
                Pattern.compile(vector.get("pattern")).matcher(vector.get("input")).replaceAll(vector.get("replacement"))
            );
            assertEquals(name, vector.get("canonical_pattern"), replacement.pattern());
            assertEquals(name, vector.get("canonical_replacement"), replacement.replacement());
            assertEquals(name, vector.get("expected"), applyCanonical(replacement, vector.get("input")));
        }
    }

    public void testCanonicalFormIsEquivalentOnRandomInput() {
        String[][] cases = {
            { "^[a-z]+\\z", "MASK" },
            { "[0-9]{1,3}\\z", "XXX" },
            { "\\r\\z", "<$0>" },
            { "\\n\\z", "<$0>" },
            { "\\A.", "<$0>" },
            { "[^a]\\z", "<$0>" },
            { "a.c", "X" },
            { "[^a-c]+", "-" },
            { "\\d+|\\s+", "_" },
            { "\\W\\w", "$0$0" },
            { "\\D\\S", "[$0]" },
            { "(a|b)(c)?", "$2$1" },
            { "(?:ab|\\.){1,2}", "\\$" },
            { "\\<[-a]", "!" } };
        String[] alphabet = {
            "a",
            "b",
            "c",
            "0",
            "7",
            "_",
            ".",
            "-",
            "<",
            " ",
            "\t",
            "\n",
            "\r",
            "\r\n",
            Character.toString(0x85),
            Character.toString(0x2028),
            Character.toString(0x2029),
            Character.toString(0xA0),
            Character.toString(0x663),
            Character.toString(0xE9),
            Character.toString(0x1F600) };
        for (String[] c : cases) {
            Canonical replacement = Canonical.of(c[0], c[1]);
            Pattern pattern = Pattern.compile(c[0]);
            for (int i = 0; i < 200; i++) {
                StringBuilder input = new StringBuilder();
                int length = randomIntBetween(0, 8);
                for (int j = 0; j < length; j++) {
                    input.append(randomFrom(alphabet));
                }
                String value = input.toString();
                assertEquals(c[0] + " on [" + value + "]", pattern.matcher(value).replaceAll(c[1]), applyCanonical(replacement, value));
            }
        }
    }

    public void testRejectsNonPortableConstructs() {
        assertRejected("a(?=b)", "uses unsupported construct [(?=]");
        assertRejected("(?<=a)b", "uses unsupported construct [(?<=]");
        assertRejected("(?<!a)b", "uses unsupported construct [(?<!]");
        assertRejected("(?<name>a)", "uses unsupported construct [(?<]");
        assertRejected("(?i)a", "uses unsupported construct [(?i]");
        assertRejected("(?>a)", "uses unsupported construct [(?>]");
        assertRejected("(a)\\1", "unsupported escape [\\1]");
        assertRejected("\\bab", "unsupported escape [\\b]");
        assertRejected("\\p{L}", "unsupported escape [\\p]");
        assertRejected("\\Qa\\E", "unsupported escape [\\Q]");
        // Java's $ and \Z also match before a final line terminator, which needs lookaround to emulate.
        assertRejected("a$", "uses '$', which also matches before a final line terminator; use '\\z'");
        assertRejected("^[a-z]+$", "uses '$'");
        assertRejected("a\\Z", "uses '\\Z', which also matches before a final line terminator");
        assertRejected("[\\z]", "invalid field-masking regular expression");
        // Rust interprets these as a set difference and a POSIX class.
        assertRejected("[a-z--c]", "an ambiguous '-' in a character class");
        assertRejected("[!--]", "an ambiguous character class range");
        assertRejected("[[:alpha:]]", "a nested character class or POSIX class");
        assertRejected("[a[b]]", "a nested character class or POSIX class");
        assertRejected("[a&&b]", "character class intersection");
        assertRejected("[]a]", "an unescaped ']' at the start of a character class");
        assertRejected("[\\D]", "a negated shorthand class inside a character class");
        assertRejected("[\\d-z]", "a character class range with a shorthand class endpoint");
        assertRejected("a++", "lazy, possessive and stacked regex quantifiers");
        assertRejected("a+?", "lazy, possessive and stacked regex quantifiers");
        assertRejected("a{2}{3}", "lazy, possessive and stacked regex quantifiers");
        assertRejected("a{1001}", "a repetition bound above 1000");
        assertRejected("^+a", "a quantified anchor");
        // Java and other engines iterate empty matches differently, and Java may split surrogate pairs.
        assertRejected("x*", "can match the empty string");
        assertRejected("^.*\\z", "can match the empty string");
        assertRejected("a|", "can match the empty string");
        assertRejected("^", "can match the empty string");
        assertRejected("\\A\\z", "can match the empty string");
        assertRejected("(", "invalid field-masking regular expression");
    }

    public void testValidatesReplacements() {
        assertRejectedReplacement("(a)", "$2", "references capture $2 but the pattern has 1 captures");
        assertRejectedReplacement("a", "$", "uses '$' without a capture number");
        assertRejectedReplacement("(?:a)", "${name}", "uses '$' without a capture number");
        assertRejectedReplacement("a", "x\\", "ends with a backslash");

        assertEquals("${1}a${1}2$$\\${0}", Canonical.of("(b)", "$1a$12\\$\\\\$0").replacement());
    }

    private static void assertRejected(String pattern, String message) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> Canonical.of(pattern, "x"));
        assertThat(e.getMessage(), containsString(message));
    }

    private static void assertRejectedReplacement(String pattern, String replacement, String message) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> Canonical.of(pattern, replacement));
        assertThat(e.getMessage(), containsString(message));
    }

    /**
     * Applies the canonical pattern and template with {@code java.util.regex}; this checks that canonicalization
     * preserves the meaning of the configured pattern.
     */
    private static String applyCanonical(Canonical replacement, String input) {
        String template = replacement.replacement();
        Matcher matcher = Pattern.compile(replacement.pattern()).matcher(input);
        StringBuilder result = new StringBuilder();
        int last = 0;
        while (matcher.find()) {
            result.append(input, last, matcher.start());
            for (int i = 0; i < template.length(); i++) {
                char character = template.charAt(i);
                if (character != '$') {
                    result.append(character);
                } else if (template.charAt(i + 1) == '$') {
                    result.append('$');
                    i++;
                } else {
                    int close = template.indexOf('}', i);
                    String group = matcher.group(Integer.parseInt(template.substring(i + 2, close)));
                    result.append(group == null ? "" : group);
                    i = close;
                }
            }
            last = matcher.end();
        }
        return result.append(input, last, input.length()).toString();
    }

    /** The canonical forms of a pattern and its replacement, as {@link FieldMaskingFfmCodec} encodes them. */
    private record Canonical(String pattern, String replacement) {
        static Canonical of(String pattern, String replacement) {
            PortableRegex.ParsedPattern parsed = PortableRegex.parsePattern(pattern);
            return new Canonical(parsed.canonicalPattern(), PortableRegex.canonicalReplacement(replacement, parsed.captureCount()));
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, String>> loadVectors() throws IOException {
        try (InputStream input = PortableRegexTests.class.getResourceAsStream(VECTORS)) {
            assertNotNull("missing test resource " + VECTORS, input);
            Map<String, Object> root = XContentHelper.convertToMap(JsonXContent.jsonXContent, input, false);
            return (List<Map<String, String>>) root.get("vectors");
        }
    }
}
