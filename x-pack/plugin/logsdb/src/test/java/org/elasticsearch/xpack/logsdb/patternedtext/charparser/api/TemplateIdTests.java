/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser.CharParser;
import org.junit.BeforeClass;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * The template and its id are built during the parse itself. These tests pin three things: the id matches {@code pattern_text}'s
 * known values, the in-pass template equals the one rebuilt from the arguments by {@link Parser#constructTemplate}, and the
 * template is the typed form ({@code %X} placeholders, a literal {@code %} written as {@code %%}) so that a literal that looks
 * like a placeholder can never share an id with a real argument.
 */
public class TemplateIdTests extends ESTestCase {

    private static CharParser parser;

    @BeforeClass
    public static void setUpParser() {
        parser = ParserFactory.createCharParser();
    }

    private static String inPassTemplate() {
        return new String(parser.templateUtf8(), 0, parser.templateUtf8Length(), StandardCharsets.UTF_8);
    }

    private static String referenceTemplate(String message, List<Argument<?>> arguments) {
        StringBuilder template = new StringBuilder();
        Parser.constructTemplate(message, arguments, template);
        return template.toString();
    }

    public void testKnownIdsFromPatternText() {
        // the values asserted by PatternTextValueProcessorTests and PatternTextFieldMapperTests
        assertEquals("1l_PtCLQ5xY", TemplateId.of("[] Found  errors for service []"));
        assertEquals("AAAAAAAAAAA", TemplateId.of(""));
    }

    public void testIdIsComputedInPass() throws ParseException {
        String message = "Response from 127.0.0.1 took 2000 ms";
        parser.parse(message);
        assertEquals("Response from %4 took %I ms", inPassTemplate());
        assertEquals(TemplateId.of("Response from %4 took %I ms"), parser.templateId().asString());
        assertEquals(TemplateId.LENGTH, parser.templateId().bytes().length);
    }

    public void testLiteralPercentIsEscaped() throws ParseException {
        String message = "disk 95% full, literal %I here";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals("disk %I%% full, literal %%I here", inPassTemplate());
        assertEquals(referenceTemplate(message, arguments), inPassTemplate());
    }

    public void testLiteralPlaceholderDoesNotCollideWithArgument() throws ParseException {
        parser.parse("count %I");
        String literalId = parser.templateId().asString();
        parser.parse("count 7");
        assertNotEquals(literalId, parser.templateId().asString());
    }

    public void testMessageWithoutArguments() throws ParseException {
        parser.parse("all quiet");
        assertEquals("all quiet", inPassTemplate());
        assertEquals(TemplateId.of("all quiet"), parser.templateId().asString());
    }

    public void testEmptyMessage() throws ParseException {
        parser.parse("first a long message with 1 2 3 arguments");
        parser.parse("");
        assertEquals("", inPassTemplate());
        assertEquals("AAAAAAAAAAA", parser.templateId().asString());
    }

    public void testShorterMessageDoesNotSeeStaleTemplate() throws ParseException {
        parser.parse("x".repeat(500) + " 42 " + "y".repeat(500));
        parser.parse("ok 1");
        assertEquals("ok %I", inPassTemplate());
    }

    public void testNonAsciiIsEncodedAsUtf8() throws ParseException {
        // 2-, 3- and 4-byte characters around arguments, and a non-ASCII keyword argument
        String message = "café 12 € 3.5 😀 ÿ7 done";
        List<Argument<?>> arguments = parser.parse(message);
        String expected = referenceTemplate(message, arguments);
        assertEquals("café %I € %F 😀 %A done", expected);
        assertEquals(expected, inPassTemplate());
        assertArrayEquals(expected.getBytes(StandardCharsets.UTF_8), Arrays.copyOf(parser.templateUtf8(), parser.templateUtf8Length()));
        assertEquals(TemplateId.of(expected), parser.templateId().asString());
    }

    public void testIpv4WithPortTemplate() throws ParseException {
        parser.parse("connect to 10.0.0.1:8080 ok");
        assertEquals("connect to %4:%I ok", inPassTemplate());
    }

    public void testInPassMatchesReferenceOnRandomMessages() throws ParseException {
        String[] pieces = {
            "INFO",
            "12",
            "-7",
            "3.25",
            "1e5",
            "0x1F",
            "a1b2",
            "deadbeef1",
            "10.0.0.1",
            "10.0.0.1:80",
            "2023-10-05T14:48:00Z",
            "Jun 14 15:16:01",
            "user42",
            "50%",
            "%%",
            "[7]",
            "(x=9)",
            "123e4567-e89b-12d3-a456-426614174000",
            "café",
            "€5",
            "added",
            "-e",
            "|" };
        for (int iteration = 0; iteration < 200; iteration++) {
            StringBuilder message = new StringBuilder();
            int count = randomIntBetween(1, 12);
            for (int i = 0; i < count; i++) {
                if (i > 0) {
                    message.append(randomFrom(" ", "  ", "\t", ", ", "="));
                }
                message.append(randomFrom(pieces));
            }
            String text = message.toString();
            List<Argument<?>> arguments = parser.parse(text);
            String expected = referenceTemplate(text, arguments);
            assertEquals(text, expected, inPassTemplate());
            assertEquals(text, TemplateId.of(expected), parser.templateId().asString());
        }
    }
}
