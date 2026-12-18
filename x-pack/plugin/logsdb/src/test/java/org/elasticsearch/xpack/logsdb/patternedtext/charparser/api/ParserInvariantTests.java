/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.test.ESTestCase;
import org.junit.BeforeClass;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Properties every parse must have, checked over generated messages rather than single examples. The example tests and the Go
 * conformance goldens compare outputs with earlier outputs, so they cannot catch a defect that was there from the start; these
 * tests state what a correct template is.
 */
public class ParserInvariantTests extends ESTestCase {

    private static final Pattern PLACEHOLDER = Pattern.compile("%[A-Z4]");

    private static Parser parser;

    @BeforeClass
    public static void setUpParser() throws Exception {
        parser = ParserFactory.createParser();
    }

    private static String template(String message) throws ParseException {
        StringBuilder pattern = new StringBuilder();
        List<Argument<?>> arguments = parser.parse(message);
        Parser.constructPattern(message, arguments, pattern, true);
        return pattern.toString();
    }

    /**
     * Digits are values: a digit in the literal text of a template means a value was baked into it, so the template changes with
     * the value (a date baked in makes a new template every day). Checked for every date and time shape, alone and combined.
     */
    public void testTemplateLiteralTextHasNoDigits() throws ParseException {
        String[] dates = { "2017-05-16", "16/05/2017", "17/05/16", "2017.05.16", "05.16", "Jul 16", "Tue Jul 16" };
        String[] times = { "", "10:00:00", "10:00:00.123", "10:00:00,123", "10:00:00.123456", "10:00:00 +0000", "10:00:00 PM" };
        String[] suffixes = { "", ",", ".", ":", ")" };
        for (String date : dates) {
            for (String time : times) {
                for (String suffix : suffixes) {
                    String value = time.isEmpty() ? date : date + " " + time;
                    for (String message : List.of(value + suffix + " x 1", "a " + value + suffix + " b 2", "a " + value + suffix)) {
                        String literal = PLACEHOLDER.matcher(template(message)).replaceAll("");
                        assertFalse(
                            "digit in the literal text of [" + template(message) + "] for [" + message + "]",
                            literal.matches(".*\\d.*")
                        );
                    }
                }
            }
        }
    }

    /**
     * A typed value keeps its type whatever punctuation surrounds it: a sentence-ending period, a separating colon, brackets or
     * quotes must not turn an address into four integers.
     */
    public void testTypedValueIsIndependentOfSurroundingPunctuation() throws ParseException {
        String[][] values = {
            { "10.86.165.66", "%4" },
            { "10.86.165.66:51951", "%4:%I" },
            { "3.14", "%F" },
            { "42", "%I" },
            { "12:30:45", "%L" },
            { "12:30:45.123", "%L" },
            { "123e4567-e89b-12d3-a456-426614174000", "%U" } };
        String[] prefixes = { "", "/", "(", "[", "\"", "'", "<", "x/", "=" };
        String[] suffixes = { "", ".", ":", ",", ";", ")", "]", "\"", "'", ">", "...", ".)", ").", ":)" };
        for (String[] value : values) {
            for (String prefix : prefixes) {
                for (String suffix : suffixes) {
                    String message = "a " + prefix + value[0] + suffix + " b";
                    assertEquals("template of [" + message + "]", "a " + prefix + value[1] + suffix + " b", template(message));
                    String atEnd = "a " + prefix + value[0] + suffix;
                    assertEquals("template of [" + atEnd + "]", "a " + prefix + value[1] + suffix, template(atEnd));
                }
            }
        }
    }
}
