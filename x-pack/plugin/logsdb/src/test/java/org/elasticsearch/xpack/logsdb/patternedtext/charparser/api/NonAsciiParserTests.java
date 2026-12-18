/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.EncodingType;
import org.junit.BeforeClass;

import java.util.List;

/**
 * Non-ASCII input must parse as opaque content rather than throwing.
 *
 * <p>Every case here used to fail with {@code ArrayIndexOutOfBoundsException}: the per-character lookup
 * tables were 128 entries wide and were indexed by the raw character before any range check ran, so a
 * single non-ASCII character aborted the whole message. Real corpora hit it — {@code mac_full.log} has
 * 20 such lines out of 100,294, and every one was reported as a parse failure.
 *
 * <p>The contract these tests pin down: a character outside the recognition alphabet narrows every
 * bitmask to nothing, so it can never be part of a typed argument, but it also never aborts the parse
 * and never alters how the ASCII around it is recognized.
 */
public class NonAsciiParserTests extends ESTestCase {

    private static Parser parser;
    private static StringBuilder patternedMessage;

    @BeforeClass
    public static void setUpParser() {
        parser = ParserFactory.createParser();
        patternedMessage = new StringBuilder();
    }

    private String templateOf(String message) throws ParseException {
        List<Argument<?>> parsedArguments = parser.parse(message);
        Parser.constructPattern(message, parsedArguments, patternedMessage, true);
        return patternedMessage.toString();
    }

    public void testLatin1CharacterIsOpaque() throws ParseException {
        // 'e' with acute accent, U+00E9: inside the table range but non-ASCII. Character.isAlphabetic()
        // is true for it, so it must be forced to OTHER rather than classified as alphabetic.
        assertEquals("café took %I ms", templateOf("café took 25 ms"));
    }

    public void testHighLatin1CharacterIsOpaque() throws ParseException {
        // A digit-bearing token that fails every schema type falls back to a single keyword argument
        // covering the whole token, so the non-ASCII char is carried inside the argument, not the template.
        assertEquals("%A", templateOf("ÿ7"));
        assertEquals("ÿ7", parser.parse("ÿ7").get(0).value());
    }

    public void testThreeByteBmpCharacterIsOpaque() throws ParseException {
        // Euro sign U+20AC is above the table range and folds onto a non-ASCII slot.
        assertEquals("price € %I", templateOf("price € 42"));
    }

    public void testSupplementaryCharacterIsOpaque() throws ParseException {
        // U+1F600 is a surrogate pair in UTF-16 - the hazard the old guard's comment warned about.
        assertEquals("emoji 😀 %I", templateOf("emoji 😀 7"));
    }

    public void testLoneHighSurrogateIsOpaque() throws ParseException {
        assertEquals("\ud83d %I", templateOf("\ud83d 7"));
    }

    public void testLoneLowSurrogateIsOpaque() throws ParseException {
        assertEquals("\ude00 %I", templateOf("\ude00 7"));
    }

    public void testNonAsciiIsNotAliasedOntoAsciiDigits() throws ParseException {
        // The anti-masking assertion. Normalizing with (c & 0x7F) would map U+00B1 onto '1', making this
        // token parse as the integer 15 - a fabricated value from a byte that is not a digit at all.
        // U+00B1 is opaque, so the token yields one keyword argument holding the original text.
        List<Argument<?>> parsedArguments = parser.parse("±5");
        assertEquals(1, parsedArguments.size());
        assertEquals(EncodingType.TEXT, parsedArguments.get(0).type());
        assertEquals("±5", parsedArguments.get(0).value());
    }

    public void testNonAsciiDoesNotAliasOntoDelimiter() throws ParseException {
        // U+00A0 would become a space, and U+00AE a '.', under masking - either would split the token.
        assertEquals("a b®c %I", templateOf("a b®c 9"));
    }

    public void testNonAsciiInsideNumericTokenBlocksRecognition() throws ParseException {
        // The digits are still digits, but the token as a whole is no longer a valid integer, so it
        // degrades to a keyword rather than being split into 12 and 34.
        assertEquals("%A", templateOf("12é34"));
        List<Argument<?>> parsedArguments = parser.parse("12é34");
        assertEquals(1, parsedArguments.size());
        assertEquals(EncodingType.TEXT, parsedArguments.get(0).type());
        assertEquals("12é34", parsedArguments.get(0).value());
    }

    public void testAsciiRecognitionSurvivesAdjacentNonAscii() throws ParseException {
        // Rather than pin a template (which would couple this test to the schema's timestamp formats),
        // assert the invariant: swapping an ASCII token for a non-ASCII one leaves every other argument
        // untouched. Only the substituted token may differ.
        assertEquals(argumentsOf("2023-10-05T14:48:00 EUR took 2000 ms"), argumentsOf("2023-10-05T14:48:00 € took 2000 ms"));
        assertEquals(argumentsOf("host z took 2000 ms"), argumentsOf("host é took 2000 ms"));
    }

    /**
     * Type and encoded value of every argument, so two parses can be compared without pinning a template.
     * Uses {@link Argument#encode()} rather than {@code value()}: the byte[]-backed types (hex, UUID, IPv4)
     * would otherwise compare by array identity.
     */
    private List<String> argumentsOf(String message) throws ParseException {
        return parser.parse(message).stream().map(a -> a.type() + "=" + a.encode()).toList();
    }

    public void testMessageOfOnlyNonAscii() throws ParseException {
        assertEquals("é€😀", templateOf("é€😀"));
    }

    public void testRandomUnicodeDoesNotThrow() throws ParseException {
        // Fuzz the whole char range: the only contract is that nothing throws.
        for (int i = 0; i < 500; i++) {
            parser.parse(randomUnicodeOfLength(randomIntBetween(1, 40)));
        }
    }

    public void testRandomUnicodeAroundAsciiValueDoesNotThrow() throws ParseException {
        for (int i = 0; i < 500; i++) {
            parser.parse(randomUnicodeOfLength(randomIntBetween(0, 12)) + " 12345 " + randomUnicodeOfLength(randomIntBetween(0, 12)));
        }
    }
}
