/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/**
 * Checks {@link PreParsedValues} against {@code typed_values_vectors.jsonl}, which the producer's test suite writes: {@code corpus}
 * lines are real messages with the values the producer's parser computed, {@code values_static} lines cover every record shape and
 * edge value, and {@code values_invalid} lines are value streams the contract rejects.
 */
public class PreParsedValuesTests extends ESTestCase {

    private static final String M = "a b c d e f g h i j k l m n o p";

    public void testProducerVectors() throws IOException {
        int corpus = 0;
        int valid = 0;
        int invalid = 0;
        for (Map<String, Object> vector : vectors()) {
            String kind = (String) vector.get("kind");
            String message = (String) vector.get("message");
            PreParsedSpans spans = new PreParsedSpans();
            spans.decode(new BytesRef((String) vector.get("spans_b64")), new BytesRef(message));
            PreParsedValues values = new PreParsedValues();
            BytesRef valuesBase64 = new BytesRef((String) vector.get("values_b64"));
            switch (kind) {
                case "corpus", "values_static" -> {
                    values.decode(valuesBase64, spans);
                    assertValues(message, spans, values, vector);
                    if (kind.equals("corpus")) {
                        corpus++;
                    } else {
                        valid++;
                    }
                }
                case "values_invalid" -> {
                    expectThrows(IllegalArgumentException.class, () -> values.decode(valuesBase64, spans));
                    invalid++;
                }
                default -> throw new AssertionError("unexpected vector kind [" + kind + "]");
            }
        }
        assertEquals(136, corpus);
        assertEquals(1, valid);
        assertEquals(14, invalid);
    }

    public void testRecordShapes() {
        PreParsedValues values = decode("AAFJAQFGAQE0AQFUAQFUAQFMAQFIAQFVAQFBAQFW", records());
        assertTrue(values.resolved(0));
        assertEquals(-42L, values.longValue(0));
        assertEquals(1.5, values.doubleValue(1), 0.0);
        assertEquals(0x0A0000FF, values.ipv4(2));
        assertTrue(values.resolved(3));
        assertEquals(-1L, values.longValue(3));
        assertEquals(65535, values.format(3));
        assertFalse(values.resolved(4));
        assertTrue(values.resolved(5));
        assertEquals(43_200_000L, values.longValue(5));
        assertEquals(1, values.format(5));
        for (int i = 6; i < 10; i++) {
            assertFalse(values.resolved(i));
        }
    }

    public void testEmptyValuesForUntypedSpans() {
        PreParsedValues values = decode("AAFIAQFVAQFB", "");
        for (int i = 0; i < 3; i++) {
            assertFalse(values.resolved(i));
        }
    }

    public void testReusesBuffersAcrossDecodes() {
        PreParsedValues values = new PreParsedValues();
        PreParsedSpans spans = new PreParsedSpans();
        spans.decode(new BytesRef(PreParsedTestUtils.encodeSpans(new int[][] { { 0, 1, 'T' }, { 2, 1, 'I' } })), new BytesRef(M));
        values.decode(new BytesRef(base64(new byte[] { 1, 2, 3, 4 })), spans);
        assertTrue(values.resolved(0));
        assertEquals(1L, values.longValue(0));
        assertEquals(3, values.format(0));
        assertEquals(2L, values.longValue(1));
        values.decode(new BytesRef(base64(new byte[] { 0, 5 })), spans);
        assertFalse(values.resolved(0));
        assertEquals(-3L, values.longValue(1));
    }

    public void testRejectsTrailingBytes() {
        assertRejected("AAFI", base64(new byte[] { 0 }), "[values] has [1] bytes after the last record");
        assertRejected("AAFJ", base64(new byte[] { 2, 0 }), "[values] has [1] bytes after the last record");
    }

    public void testRejectsTruncatedRecords() {
        assertRejected("AAFJ", "", "[values] ends inside the record of span [0]");
        assertRejected("AAFJ", base64(new byte[] { (byte) 0x80 }), "[values] ends inside the record of span [0]");
        assertRejected("AAFG", base64(new byte[7]), "[values] ends inside the record of span [0]");
        assertRejected("AAE0", base64(new byte[3]), "[values] ends inside the record of span [0]");
        assertRejected("AAFJAQFU", base64(new byte[] { 0, 1, 2 }), "[values] ends inside the record of span [1]");
    }

    public void testRejectsBadOkByte() {
        assertRejected("AAFU", base64(new byte[] { 2 }), "span [0] has an ok byte of [2], not 0 or 1");
        assertRejected("AAFM", base64(new byte[] { (byte) 0xFF }), "span [0] has an ok byte of [255], not 0 or 1");
    }

    public void testRejectsFormatOver16Bits() {
        assertRejected("AAFU", base64(new byte[] { 1, 0, (byte) 0x80, (byte) 0x80, 4 }), "span [0] has a format index over 16 bits");
        byte[] maxFormat = { 1, 0, (byte) 0xFF, (byte) 0xFF, 3 };
        PreParsedValues values = decode("AAFU", base64(maxFormat));
        assertEquals(0xFFFF, values.format(0));
    }

    public void testVarintLimits() {
        byte[] maxUnsigned = {
            (byte) 0xFF,
            (byte) 0xFF,
            (byte) 0xFF,
            (byte) 0xFF,
            (byte) 0xFF,
            (byte) 0xFF,
            (byte) 0xFF,
            (byte) 0xFF,
            (byte) 0xFF,
            1 };
        assertEquals(Long.MIN_VALUE, decode("AAFJ", base64(maxUnsigned)).longValue(0));
        byte[] over64Bits = maxUnsigned.clone();
        over64Bits[9] = 2;
        assertRejected("AAFJ", base64(over64Bits), "span [0] has a varint over 64 bits");
        byte[] elevenBytes = new byte[11];
        Arrays.fill(elevenBytes, 0, 10, (byte) 0x80);
        assertRejected("AAFJ", base64(elevenBytes), "span [0] has a varint over 64 bits");
        assertEquals(0L, decode("AAFJ", base64(new byte[] { (byte) 0x80, (byte) 0x80, 0 })).longValue(0));
    }

    public void testRejectsInvalidBase64() {
        assertRejected("AAFJ", "AA", "[values] is not valid padded base64");
        assertRejected("AAFJ", "AB==", "[values] is not valid padded base64");
    }

    /** Spans I F 4 T T L H U A V over {@link #M}, with values -42, 1.5, 10.0.0.255, (-1, 65535), unresolved and (12:00, 1). */
    private static String records() {
        byte[] f = new byte[8];
        long bits = Double.doubleToLongBits(1.5);
        for (int i = 0; i < 8; i++) {
            f[i] = (byte) (bits >>> (8 * i));
        }
        byte[] head = { 83 };
        byte[] tail = { 10, 0, 0, (byte) 0xFF, 1, 1, (byte) 0xFF, (byte) 0xFF, 3, 0, 1, (byte) 0x80, (byte) 0xDC, (byte) 0xCC, 0x14, 1 };
        byte[] all = new byte[head.length + f.length + tail.length];
        System.arraycopy(head, 0, all, 0, head.length);
        System.arraycopy(f, 0, all, head.length, f.length);
        System.arraycopy(tail, 0, all, head.length + f.length, tail.length);
        return base64(all);
    }

    private static String base64(byte[] bytes) {
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static PreParsedValues decode(String spansBase64, String valuesBase64) {
        PreParsedSpans spans = new PreParsedSpans();
        spans.decode(new BytesRef(spansBase64), new BytesRef(M));
        PreParsedValues values = new PreParsedValues();
        values.decode(new BytesRef(valuesBase64), spans);
        return values;
    }

    private static void assertRejected(String spansBase64, String valuesBase64, String reason) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> decode(spansBase64, valuesBase64));
        assertThat(e.getMessage(), containsString(reason));
    }

    @SuppressWarnings("unchecked")
    private static void assertValues(String message, PreParsedSpans spans, PreParsedValues values, Map<String, Object> vector) {
        List<Map<String, Object>> expected = (List<Map<String, Object>>) vector.getOrDefault("values", List.of());
        assertEquals(message, expected.size(), spans.count());
        for (int i = 0; i < expected.size(); i++) {
            Map<String, Object> e = expected.get(i);
            String where = message + " span " + i;
            int type = ((Number) e.get("type")).intValue();
            assertEquals(where, type, spans.type(i));
            switch (type) {
                case 'I' -> {
                    assertTrue(where, values.resolved(i));
                    assertEquals(where, ((Number) e.get("int")).longValue(), values.longValue(i));
                }
                case 'F' -> {
                    assertTrue(where, values.resolved(i));
                    String bits = HexFormat.of().toHexDigits(Double.doubleToRawLongBits(values.doubleValue(i)));
                    assertEquals(where, e.get("float_bits"), bits);
                }
                case '4' -> {
                    assertTrue(where, values.resolved(i));
                    InetAddress address = InetAddresses.forString((String) e.get("ip"));
                    byte[] octets = address.getAddress();
                    int expectedOctets = (octets[0] & 0xFF) << 24 | (octets[1] & 0xFF) << 16 | (octets[2] & 0xFF) << 8 | (octets[3] & 0xFF);
                    assertEquals(where, expectedOctets, values.ipv4(i));
                }
                case 'T', 'L' -> {
                    boolean ok = (Boolean) e.get("ok");
                    assertEquals(where, ok, values.resolved(i));
                    if (ok) {
                        assertEquals(where, ((Number) e.get("int")).longValue(), values.longValue(i));
                        assertEquals(where, ((Number) e.get("format")).intValue(), values.format(i));
                    }
                }
                default -> assertFalse(where, values.resolved(i));
            }
        }
    }

    private static List<Map<String, Object>> vectors() throws IOException {
        List<Map<String, Object>> vectors = new ArrayList<>();
        try (
            InputStream in = PreParsedValuesTests.class.getResourceAsStream("typed_values_vectors.jsonl");
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))
        ) {
            String line;
            while ((line = reader.readLine()) != null) {
                try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, line)) {
                    vectors.add(parser.map());
                }
            }
        }
        return vectors;
    }
}
