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

import static org.hamcrest.Matchers.instanceOf;

/**
 * A bare time of day without a date ({@code HH:mm:ss}, optionally with milliseconds or microseconds) is one {@code %L} argument
 * whose value is the millisecond of the day, instead of three or four unrelated integers. A time that is part of a full date-time
 * is still consumed by the {@code %T} timestamp.
 */
public class LocalTimeTests extends ESTestCase {

    private static Parser parser;

    @BeforeClass
    public static void setUpParser() {
        parser = ParserFactory.createParser();
    }

    private static String templateOf(String message, List<Argument<?>> arguments) {
        StringBuilder template = new StringBuilder();
        Parser.constructTemplate(message, arguments, template);
        return template.toString();
    }

    private static LocalTimeArgument onlyLocalTime(List<Argument<?>> arguments) {
        List<Argument<?>> times = arguments.stream().filter(LocalTimeArgument.class::isInstance).toList();
        assertEquals(1, times.size());
        return (LocalTimeArgument) times.getFirst();
    }

    public void testSecondResolution() throws ParseException {
        String message = "took 02:48:07 total";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals("took %L total", templateOf(message, arguments));
        LocalTimeArgument time = onlyLocalTime(arguments);
        assertThat(arguments.getFirst(), instanceOf(LocalTimeArgument.class));
        assertEquals((2 * 3600 + 48 * 60 + 7) * 1000, time.getMillisOfDay());
        assertEquals("02:48:07", message.substring(time.startPosition(), time.startPosition() + time.length()));
    }

    public void testMillisecondResolution() throws ParseException {
        String message = "at 17:41:44.747 done";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals("at %L done", templateOf(message, arguments));
        assertEquals((17 * 3600 + 41 * 60 + 44) * 1000 + 747, onlyLocalTime(arguments).getMillisOfDay());
    }

    public void testCommaMillisecondResolution() throws ParseException {
        String message = "at 17:41:44,747 done";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals("at %L done", templateOf(message, arguments));
        assertEquals((17 * 3600 + 41 * 60 + 44) * 1000 + 747, onlyLocalTime(arguments).getMillisOfDay());
    }

    public void testMicrosecondResolutionIsTruncatedToMillis() throws ParseException {
        String message = "at 00:00:01.123456 done";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals("at %L done", templateOf(message, arguments));
        assertEquals(1123, onlyLocalTime(arguments).getMillisOfDay());
    }

    public void testTimeAfterBufferedTokensKeepsItsComponents() throws ParseException {
        // "Jun 32" is buffered as the possible start of a timestamp, so the time's components do not start at buffer index 0
        String message = "Jun 32 15:16:01 x";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals("Jun %I %L x", templateOf(message, arguments));
        assertEquals((15 * 3600 + 16 * 60 + 1) * 1000, onlyLocalTime(arguments).getMillisOfDay());
    }

    public void testOutOfRangeHourIsNotATime() throws ParseException {
        String message = "x 25:16:01 y";
        assertEquals("x %I:%I:%I y", templateOf(message, parser.parse(message)));
    }

    public void testFullTimestampStillWins() throws ParseException {
        String message = "Jun 14 15:16:01 host";
        List<Argument<?>> arguments = parser.parse(message);
        assertEquals("%T host", templateOf(message, arguments));
        assertThat(arguments.getFirst(), instanceOf(Timestamp.class));
    }
}
