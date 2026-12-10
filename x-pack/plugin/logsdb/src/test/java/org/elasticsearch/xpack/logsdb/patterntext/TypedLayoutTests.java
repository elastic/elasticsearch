/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.logsdb.patterntext.TypedLayout.Kind;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Base64;

import static org.elasticsearch.xpack.logsdb.patterntext.TypedLayout.NO_ARG;

public class TypedLayoutTests extends ESTestCase {

    private static final int[] TWO_SLOTS_EACH = { 2, 2, 2, 2, 2, 2, 2, 2 };

    public void testExactArgumentsGoToSlots() {
        String message = "value -42 and 1.5 from 10.0.0.1 at 12:00:00";
        TypedLayout layout = layout(
            message,
            TWO_SLOTS_EACH,
            100,
            false,
            0,
            false,
            span(6, 3, 'I'),
            span(14, 3, 'F'),
            span(23, 8, '4'),
            span(35, 8, 'L')
        );
        assertEquals("value %I and %F from %4 at %L", layout.template().utf8ToString());
        assertEquals(0, layout.slotArg(Kind.LONG, 0));
        assertEquals(1, layout.slotArg(Kind.DOUBLE, 0));
        assertEquals(2, layout.slotArg(Kind.IP, 0));
        assertEquals(3, layout.slotArg(Kind.TIME_OF_DAY, 0));
        assertEquals(NO_ARG, layout.slotArg(Kind.LONG, 1));
        assertEquals(0, layout.overflow().length);
        assertEquals(NO_ARG, layout.timestampArg());
    }

    public void testNonCanonicalNumbersGoToSlots() {
        String message = "retry 007 of +3 at 010.0.0.1 took 1.50";
        TypedLayout layout = layout(
            message,
            TWO_SLOTS_EACH,
            100,
            false,
            0,
            false,
            span(6, 3, 'I'),
            span(13, 2, 'I'),
            span(19, 9, '4'),
            span(34, 4, 'F')
        );
        assertEquals("retry %I of %I at %4 took %F", layout.template().utf8ToString());
        assertEquals(0, layout.slotArg(Kind.LONG, 0));
        assertEquals(1, layout.slotArg(Kind.LONG, 1));
        assertEquals(2, layout.slotArg(Kind.IP, 0));
        assertEquals(3, layout.slotArg(Kind.DOUBLE, 0));
        assertEquals(0, layout.overflow().length);
    }

    public void testExtremeLongs() {
        String message = Long.MIN_VALUE + " " + Long.MAX_VALUE + " 0";
        int min = Long.toString(Long.MIN_VALUE).length();
        int max = Long.toString(Long.MAX_VALUE).length();
        TypedLayout layout = layout(
            message,
            new int[] { 3, 0, 0, 0, 0, 0, 0, 0 },
            100,
            false,
            0,
            false,
            span(0, min, 'I'),
            span(min + 1, max, 'I'),
            span(min + max + 2, 1, 'I')
        );
        assertEquals(0, layout.slotArg(Kind.LONG, 0));
        assertEquals(1, layout.slotArg(Kind.LONG, 1));
        assertEquals(2, layout.slotArg(Kind.LONG, 2));
        assertEquals(0, layout.overflow().length);
    }

    public void testNonFiniteDoubleOverflows() {
        TypedLayout layout = layout("x Infinity", TWO_SLOTS_EACH, 100, false, 0, false, new int[] { 2, 8, 'F' }, values -> {
            values.write(0);
            values.write(0);
            values.write(0);
            values.write(0);
            values.write(0);
            values.write(0);
            values.write(0xF0);
            values.write(0x7F);
        });
        assertEquals(NO_ARG, layout.slotArg(Kind.DOUBLE, 0));
        assertEquals(overflow(0, "Infinity"), layout.overflow());
    }

    public void testLiteralPercentIsDoubled() {
        TypedLayout layout = layout("100% of 5%", TWO_SLOTS_EACH, 100, false, 0, false, span(8, 1, 'I'));
        assertEquals("100%% of %I%%", layout.template().utf8ToString());
    }

    public void testUnknownTypeIsText() {
        TypedLayout layout = layout("id abc", TWO_SLOTS_EACH, 100, false, 0, false, span(3, 3, 'V'));
        assertEquals("id %A", layout.template().utf8ToString());
        assertEquals(0, layout.slotArg(Kind.TEXT, 0));
    }

    public void testSlotsFillByOccurrenceAndExcessOverflows() {
        String message = "a1 b2 c3";
        TypedLayout layout = layout(message, TWO_SLOTS_EACH, 100, false, 0, false, span(1, 1, 'I'), span(4, 1, 'I'), span(7, 1, 'I'));
        assertEquals(0, layout.slotArg(Kind.LONG, 0));
        assertEquals(1, layout.slotArg(Kind.LONG, 1));
        assertEquals(overflow(2, "3"), layout.overflow());
    }

    public void testOverflowArgumentKeepsItsSlotNumbering() {
        TypedLayout layout = layout("abcdef ab", TWO_SLOTS_EACH, 3, false, 0, false, span(0, 6, 'A'), span(7, 2, 'A'));
        assertEquals(NO_ARG, layout.slotArg(Kind.TEXT, 0));
        assertEquals(1, layout.slotArg(Kind.TEXT, 1));
        assertEquals(overflow(0, "abcdef"), layout.overflow());
    }

    public void testLongTextOverflows() {
        TypedLayout layout = layout("u abcdef abc", TWO_SLOTS_EACH, 3, false, 0, false, span(2, 6, 'A'), span(9, 3, 'H'));
        assertEquals(NO_ARG, layout.slotArg(Kind.TEXT, 0));
        assertEquals(1, layout.slotArg(Kind.HEX, 0));
        assertEquals(overflow(0, "abcdef"), layout.overflow());
    }

    public void testFirstResolvedTimeMatchingMillisTimestampIsDropped() {
        long nanos = 1_796_889_300_123_456_789L;
        TypedLayout layout = layout(
            "a t1 t2",
            TWO_SLOTS_EACH,
            100,
            true,
            nanos / 1_000_000,
            false,
            new int[] { 2, 2, 'T' },
            times(nanos, nanos)
        );
        assertEquals(0, layout.timestampArg());
        assertEquals("a %t %T", layout.template().utf8ToString());
        assertEquals(456_789, layout.subMillis());
        assertEquals(NO_ARG, layout.slotArg(Kind.TIME, 0));
        assertEquals(1, layout.slotArg(Kind.TIME, 1));
    }

    public void testTimeMatchingNanosTimestamp() {
        long nanos = 1_796_889_300_123_456_789L;
        TypedLayout matching = layout("a t1", TWO_SLOTS_EACH, 100, true, nanos, true, new int[] { 2, 2, 'T' }, times(nanos));
        assertEquals(0, matching.timestampArg());
        assertEquals("a %n", matching.template().utf8ToString());
        assertEquals(0, matching.subMillis());
        TypedLayout different = layout("a t1", TWO_SLOTS_EACH, 100, true, nanos + 1, true, new int[] { 2, 2, 'T' }, times(nanos));
        assertEquals(NO_ARG, different.timestampArg());
        assertEquals("a %T", different.template().utf8ToString());
        assertEquals(0, different.slotArg(Kind.TIME, 0));
    }

    public void testOnlyFirstResolvedTimeIsCompared() {
        long nanos = 1_796_889_300_000_000_000L;
        int[] threeTimeSlots = { 2, 2, 2, 3, 2, 2, 2, 2 };
        TypedLayout layout = layout("a t1 t2 t3", threeTimeSlots, 100, true, nanos / 1_000_000, false, new int[] { 2, 2, 'T' }, values -> {
            values.write(0);
            writeTime(values, nanos + 1_000_000_000L);
            writeTime(values, nanos);
        });
        assertEquals(NO_ARG, layout.timestampArg());
        assertEquals(overflow(0, "t1"), layout.overflow());
        assertEquals(NO_ARG, layout.slotArg(Kind.TIME, 0));
        assertEquals(1, layout.slotArg(Kind.TIME, 1));
        assertEquals(2, layout.slotArg(Kind.TIME, 2));
    }

    public void testNegativeTimeAgainstMillisTimestamp() {
        long nanos = -1L;
        TypedLayout layout = layout("a t1", TWO_SLOTS_EACH, 100, true, -1L, false, new int[] { 2, 2, 'T' }, times(nanos));
        assertEquals(0, layout.timestampArg());
        assertEquals(999_999, layout.subMillis());
    }

    public void testTimeBefore1970Overflows() {
        TypedLayout layout = layout("a t1", TWO_SLOTS_EACH, 100, false, 0, false, new int[] { 2, 2, 'T' }, times(-1L));
        assertEquals(NO_ARG, layout.slotArg(Kind.TIME, 0));
        assertEquals(overflow(0, "t1"), layout.overflow());
    }

    public void testNoTimestampKeepsTimeInSlot() {
        long nanos = 1_796_889_300_000_000_000L;
        TypedLayout layout = layout("a t1", TWO_SLOTS_EACH, 100, false, nanos / 1_000_000, false, new int[] { 2, 2, 'T' }, times(nanos));
        assertEquals(NO_ARG, layout.timestampArg());
        assertEquals(0, layout.slotArg(Kind.TIME, 0));
    }

    public void testReuseClearsPreviousMessage() {
        TypedLayout layout = new TypedLayout(TWO_SLOTS_EACH, 1);
        lay(layout, "0 xy", false, 0, false, encodeSpans(span(0, 1, 'I'), span(2, 2, 'A')), "AA==");
        assertEquals(overflow(1, "xy"), layout.overflow());
        lay(layout, "7", false, 0, false, encodeSpans(span(0, 1, 'I')), "Dg==");
        assertEquals("%I", layout.template().utf8ToString());
        assertEquals(0, layout.overflow().length);
        assertEquals(0, layout.slotArg(Kind.LONG, 0));
        assertEquals(NO_ARG, layout.slotArg(Kind.TEXT, 0));
    }

    private interface ValueWriter {
        void write(ByteArrayOutputStream values);
    }

    private static int[] span(int start, int length, char type) {
        return new int[] { start, length, type };
    }

    /** Lays out {@code message} with spans of types I, F, 4, L or text, computing their values from the span text. */
    private static TypedLayout layout(
        String message,
        int[] slotCounts,
        int maxTextBytes,
        boolean hasTimestamp,
        long timestamp,
        boolean timestampNanos,
        int[]... spans
    ) {
        ByteArrayOutputStream values = new ByteArrayOutputStream();
        for (int[] span : spans) {
            String text = message.substring(span[0], span[0] + span[1]);
            switch (span[2]) {
                case 'I' -> writeUvarint(values, zigzag(Long.parseLong(text)));
                case 'F' -> writeLittleEndian(values, Double.doubleToRawLongBits(Double.parseDouble(text)));
                case '4' -> Arrays.stream(text.split("\\.")).forEach(octet -> values.write(Integer.parseInt(octet)));
                case 'L' -> {
                    values.write(1);
                    writeUvarint(values, LocalTime.parse(text).toNanoOfDay() / 1_000_000);
                    writeUvarint(values, 1);
                }
                case 'T' -> throw new AssertionError("time values need explicit records");
                default -> {
                }
            }
        }
        TypedLayout layout = new TypedLayout(slotCounts, maxTextBytes);
        lay(
            layout,
            message,
            hasTimestamp,
            timestamp,
            timestampNanos,
            encodeSpans(spans),
            Base64.getEncoder().encodeToString(values.toByteArray())
        );
        return layout;
    }

    /** Lays out {@code message} with every span shaped like {@code spanShape}: same length, type and gap, repeated over the message. */
    private static TypedLayout layout(
        String message,
        int[] slotCounts,
        int maxTextBytes,
        boolean hasTimestamp,
        long timestamp,
        boolean timestampNanos,
        int[] spanShape,
        ValueWriter writer
    ) {
        int count = 0;
        int[][] spans = new int[message.length()][];
        for (int start = spanShape[0]; start + spanShape[1] <= message.length(); start += spanShape[1] + 1) {
            spans[count++] = new int[] { start, spanShape[1], spanShape[2] };
        }
        ByteArrayOutputStream values = new ByteArrayOutputStream();
        writer.write(values);
        TypedLayout layout = new TypedLayout(slotCounts, maxTextBytes);
        lay(
            layout,
            message,
            hasTimestamp,
            timestamp,
            timestampNanos,
            encodeSpans(Arrays.copyOf(spans, count)),
            Base64.getEncoder().encodeToString(values.toByteArray())
        );
        return layout;
    }

    private static void lay(
        TypedLayout layout,
        String message,
        boolean hasTimestamp,
        long timestamp,
        boolean timestampNanos,
        String spansBase64,
        String valuesBase64
    ) {
        BytesRef utf8 = new BytesRef(message);
        PreParsedSpans spans = new PreParsedSpans();
        spans.decode(new BytesRef(spansBase64), utf8);
        PreParsedValues values = new PreParsedValues();
        values.decode(new BytesRef(valuesBase64), spans);
        layout.layout(utf8, spans, values, hasTimestamp, timestamp, timestampNanos);
    }

    private static String encodeSpans(int[]... spans) {
        return PreParsedTestUtils.encodeSpans(spans);
    }

    private static ValueWriter times(long... nanos) {
        return values -> {
            for (long n : nanos) {
                writeTime(values, n);
            }
        };
    }

    private static void writeTime(ByteArrayOutputStream values, long nanos) {
        values.write(1);
        writeUvarint(values, zigzag(nanos));
        writeUvarint(values, 10);
    }

    private static long zigzag(long value) {
        return (value << 1) ^ (value >> 63);
    }

    private static void writeUvarint(ByteArrayOutputStream out, long value) {
        while ((value & ~0x7FL) != 0) {
            out.write((int) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        out.write((int) value);
    }

    private static void writeLittleEndian(ByteArrayOutputStream out, long value) {
        for (int i = 0; i < 8; i++) {
            out.write((int) (value >>> (8 * i)) & 0xFF);
        }
    }

    private static BytesRef overflow(Object... argsAndTexts) {
        BytesRefBuilder out = new BytesRefBuilder();
        for (int i = 0; i < argsAndTexts.length; i += 2) {
            byte[] text = ((String) argsAndTexts[i + 1]).getBytes(StandardCharsets.UTF_8);
            TypedLayout.appendUvarint(out, (Integer) argsAndTexts[i]);
            TypedLayout.appendUvarint(out, text.length);
            out.append(text, 0, text.length);
        }
        return out.toBytesRef();
    }
}
