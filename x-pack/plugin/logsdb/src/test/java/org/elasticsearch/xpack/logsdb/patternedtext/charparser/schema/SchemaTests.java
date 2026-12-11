/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.schema;

import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.EncodingType;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@SuppressForbidden(reason = "prints out the schema for debugging purposes within test")
public class SchemaTests extends ESTestCase {
    public void testReadAndPrintSchema() {
        Schema schema = Schema.getInstance();
        assertNotNull(schema);
        System.out.println(schema);
    }

    public void testMultiTokenTypesParsing() {
        Schema schema = Schema.getInstance();
        assertNotNull(schema);

        // build name->type map for easy assertions
        Map<String, MultiTokenType> nameToType = schema.getMultiTokenTypes()
            .stream()
            .collect(Collectors.toMap(MultiTokenType::name, t -> t));

        // ensure expected multi-token types from schema.yaml are present
        assertTrue("RFC-1123-timestamp should be present", nameToType.containsKey("RFC-1123-timestamp"));
        assertTrue(
            "logging-libraries-datetime-timestamp should be present",
            nameToType.containsKey("logging-libraries-datetime-timestamp")
        );

        MultiTokenType t1 = nameToType.get("RFC-1123-timestamp");
        MultiTokenType t2 = nameToType.get("logging-libraries-datetime-timestamp");

        // encoding type expected to be %T (Timestamp)
        assertEquals("encodingType for RFC-1123-timestamp", EncodingType.TIMESTAMP, t1.encodingType());
        assertEquals("encodingType for logging-libraries-datetime-timestamp", EncodingType.TIMESTAMP, t2.encodingType());

        nameToType.values().forEach(t -> {
            StringBuilder formatFromParts = new StringBuilder();
            List<String> delimiterParts = t.getFormat().getDelimiterParts();
            List<TokenType> tokens = t.getFormat().getTokens();
            for (int i = 0; i < tokens.size(); i++) {
                formatFromParts.append('$').append(tokens.get(i).name());
                if (i < delimiterParts.size()) {
                    formatFromParts.append(delimiterParts.get(i));
                }
            }
            assertEquals(t.getFormat().getRawFormat(), formatFromParts.toString());
        });
    }

    public void testDefaultSchemaSeverity() {
        Severity severity = Schema.getInstance().getSeverity();
        assertNotNull(severity);
        assertEquals(Severity.Detect.FIRST, severity.detect());
        assertEquals(18, severity.words().size());
        assertEquals(Integer.valueOf(9), severity.words().get("informational"));
        assertEquals(Integer.valueOf(21), severity.words().get("panic"));
        assertEquals(Map.of('V', 1, 'D', 5, 'I', 9, 'W', 13, 'E', 17, 'F', 21, 'A', 21), severity.letters());
    }

    public void testSeverityIsParsed() {
        Severity severity = schemaWithSeverity("""
            severity:
              detect: none
              words: { Warn: 13, info: 9 }
            """).getSeverity();
        assertEquals(Severity.Detect.NONE, severity.detect());
        // words are matched case-insensitively, so they are kept in lower case, sorted
        assertEquals(List.of("info", "warn"), List.copyOf(severity.words().keySet()));
        assertEquals(Integer.valueOf(13), severity.words().get("warn"));
        // letters are optional
        assertTrue(severity.letters().isEmpty());
    }

    public void testSeveritySectionIsOptional() {
        assertNull(schemaWithSeverity("").getSeverity());
    }

    public void testUnknownDetectFails() {
        assertSeverityError("unknown severity detect [all], expected one of [none, first]", """
            severity:
              detect: all
              words: { info: 9 }
            """);
    }

    public void testEmptyWordsFail() {
        assertSeverityError("severity words must not be empty", """
            severity:
              detect: first
              words: {}
            """);
    }

    public void testNonLetterWordFails() {
        assertSeverityError("severity word [in-fo] must consist of ASCII letters only", """
            severity:
              detect: first
              words: { in-fo: 9 }
            """);
    }

    public void testDuplicateWordFails() {
        assertSeverityError("duplicate severity word [info] (words are matched case-insensitively)", """
            severity:
              detect: first
              words: { info: 9, INFO: 9 }
            """);
    }

    public void testTooLongWordFails() {
        assertSeverityError("severity word [abcdefghijklmnopq] is longer than 16 letters", """
            severity:
              detect: first
              words: { abcdefghijklmnopq: 9 }
            """);
    }

    public void testSeverityNumberOutOfRangeFails() {
        assertSeverityError("severity number of [info] must be between 1 and 24, got [0]", """
            severity:
              detect: first
              words: { info: 0 }
            """);
    }

    public void testLettersAreParsed() {
        Severity severity = schemaWithSeverity("""
            severity:
              detect: first
              words: { info: 9 }
              letters: { I: 9, W: 13 }
            """).getSeverity();
        assertEquals(Map.of('I', 9, 'W', 13), severity.letters());
    }

    public void testLowerCaseLetterFails() {
        assertSeverityError("severity letter [d] must be a single upper-case ASCII letter", """
            severity:
              detect: first
              words: { info: 9 }
              letters: { d: 5 }
            """);
    }

    public void testMultiLetterLetterFails() {
        assertSeverityError("severity letter [DE] must be a single upper-case ASCII letter", """
            severity:
              detect: first
              words: { info: 9 }
              letters: { DE: 5 }
            """);
    }

    public void testLetterNumberOutOfRangeFails() {
        assertSeverityError("severity number of [E] must be between 1 and 24, got [25]", """
            severity:
              detect: first
              words: { info: 9 }
              letters: { E: 25 }
            """);
    }

    public void testDuplicateLetterFails() {
        // the YAML parser itself rejects a duplicate key
        expectThrows(RuntimeException.class, () -> schemaWithSeverity("""
            severity:
              detect: first
              words: { info: 9 }
              letters: { E: 17, E: 18 }
            """));
    }

    public void testDefaultSchemaSeverityRules() {
        Severity severity = Schema.getInstance().getSeverity();
        assertEquals(6, severity.rules().size());
        assertEquals("(?:^|[^A-Za-z0-9._=])({WORD})(?:[^A-Za-z0-9._=]|$)", severity.rules().getFirst());
        assertEquals("(?:^|[ \\t|])(?:%[ILT])+[ \\t|]+({letter})(?:[ \\t|]|$)", severity.rules().getLast());
        String pattern = severity.pattern();
        assertTrue(pattern, pattern.startsWith("(?:(?:^|[^A-Za-z0-9._=])(INFORMATIONAL|INFORMATION|EMERGENCY|CRITICAL|WARNING|NOTICE|"));
        assertTrue(pattern, pattern.contains("(?i:informational|information|emergency|critical|warning|notice|severe|alert|debug|"));
        // the letters are sorted
        assertTrue(pattern, pattern.endsWith("[ \\t|]+([ADEFIVW])(?:[ \\t|]|$))"));
    }

    public void testSeverityRulesAreParsedAndExpanded() {
        Severity severity = schemaWithSeverity("""
            severity:
              detect: first
              words: { Warn: 13, info: 9, err: 17 }
              letters: { W: 13, I: 9 }
              rules:
                - '({WORD})'
                - '\\[(?i:({word}))\\]'
                - '^({letter})$'
            """).getSeverity();
        assertEquals(List.of("({WORD})", "\\[(?i:({word}))\\]", "^({letter})$"), severity.rules());
        // words longest first, then alphabetical; letters alphabetical
        assertEquals("(?:(INFO|WARN|ERR))|(?:\\[(?i:(info|warn|err))\\])|(?:^([IW])$)", severity.pattern());
    }

    public void testSeverityWithoutRules() {
        Severity severity = schemaWithSeverity("""
            severity:
              detect: first
              words: { info: 9 }
            """).getSeverity();
        assertTrue(severity.rules().isEmpty());
        assertEquals("", severity.pattern());
    }

    public void testSeverityRulesMustBeAListOfStrings() {
        assertSeverityError("severity rules must be a list of regular expressions", """
            severity:
              detect: first
              words: { info: 9 }
              rules: '(info)'
            """);
        assertSeverityError("severity rule [0] must be a string, got [5]", """
            severity:
              detect: first
              words: { info: 9 }
              rules: [ 5 ]
            """);
    }

    public void testInvalidSeverityRuleFails() {
        assertSeverityError("severity rule [1] must have exactly one capturing group, found 2", """
            severity:
              detect: first
              words: { info: 9 }
              rules: [ '(info)', '(i)(nfo)' ]
            """);
    }

    private static void assertSeverityError(String expectedMessage, String severityYaml) {
        Exception e = expectThrows(RuntimeException.class, () -> schemaWithSeverity(severityYaml));
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        assertEquals(expectedMessage, root.getMessage());
    }

    /** A minimal schema with no types, and the given top-level severity section (may be empty). */
    private static Schema schemaWithSeverity(String severityYaml) {
        String yaml = """
            special_characters:
              token_delimiters: " "
              sub_token_delimiters: "."
              token_boundary_characters: "[]"
            """ + severityYaml + """
            schema:
              sub_token_base_types: []
              sub_token_types: []
              token_types: []
              multi_token_types: []
            """;
        return Schema.load(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
    }
}
