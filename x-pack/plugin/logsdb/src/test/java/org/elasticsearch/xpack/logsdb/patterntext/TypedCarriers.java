/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.common.Strings;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds {@code typed_pattern_text} carriers for tests the way the producer does: arguments are located in the message by their
 * text, and each one carries the value record of its type.
 */
final class TypedCarriers {

    static final String ID = "GfiziCkMPjc";

    /**
     * A message with one argument of each typed kind and two text arguments: {@code I}, {@code F}, {@code 4}, {@code L},
     * {@code A} and {@code H}.
     */
    static final String MIXED = "value -42 and 1.5 from 10.0.0.1 at 12:00:00 user=bob id=deadbeef";

    private TypedCarriers() {}

    /** The carrier of {@link #MIXED}. */
    static Map<String, Object> mixed() {
        return builder(MIXED).i("-42", -42)
            .f("1.5", 1.5)
            .ip("10.0.0.1", 10, 0, 0, 1)
            .l("12:00:00", 43_200_000L, 1)
            .text('A', "bob")
            .text('H', "deadbeef")
            .carrier();
    }

    static Builder builder(String message) {
        return new Builder(message);
    }

    /** The carrier as JSON. */
    static String json(Map<String, Object> carrier) {
        try {
            return Strings.toString(JsonXContent.contentBuilder().map(carrier));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Adds the arguments of a message in order; each is the first occurrence of its text after the previous argument. */
    static final class Builder {
        private final String message;
        private final List<int[]> spans = new ArrayList<>();
        private final ByteArrayOutputStream values = new ByteArrayOutputStream();
        private int searchFrom;
        private String id = ID;

        private Builder(String message) {
            this.message = message;
        }

        Builder id(String id) {
            this.id = id;
            return this;
        }

        Builder i(String text, long value) {
            span(text, 'I');
            writeUvarint(zigzag(value));
            return this;
        }

        Builder f(String text, double value) {
            span(text, 'F');
            long bits = Double.doubleToRawLongBits(value);
            for (int i = 0; i < 8; i++) {
                values.write((int) (bits >>> (8 * i)) & 0xFF);
            }
            return this;
        }

        Builder ip(String text, int a, int b, int c, int d) {
            span(text, '4');
            values.write(a);
            values.write(b);
            values.write(c);
            values.write(d);
            return this;
        }

        Builder t(String text, long nanos, int format) {
            span(text, 'T');
            values.write(1);
            writeUvarint(zigzag(nanos));
            writeUvarint(format);
            return this;
        }

        Builder unresolved(String text, char type) {
            span(text, type);
            values.write(0);
            return this;
        }

        Builder l(String text, long millisOfDay, int format) {
            span(text, 'L');
            values.write(1);
            writeUvarint(millisOfDay);
            writeUvarint(format);
            return this;
        }

        /** An argument whose record has no bytes: {@code H}, {@code U}, {@code A} or an unknown type. */
        Builder text(char type, String text) {
            span(text, type);
            return this;
        }

        String spans() {
            return PreParsedTestUtils.encodeSpans(spans.toArray(int[][]::new));
        }

        String values() {
            return Base64.getEncoder().encodeToString(values.toByteArray());
        }

        Map<String, Object> carrier() {
            Map<String, Object> carrier = new LinkedHashMap<>();
            carrier.put("message", message);
            carrier.put("id", id);
            carrier.put("spans", spans());
            carrier.put("values", values());
            return carrier;
        }

        private void span(String text, char type) {
            int utf16Start = message.indexOf(text, searchFrom);
            if (utf16Start < 0) {
                throw new IllegalArgumentException("[" + text + "] is not in [" + message + "] after " + searchFrom);
            }
            int start = message.substring(0, utf16Start).getBytes(StandardCharsets.UTF_8).length;
            spans.add(new int[] { start, text.getBytes(StandardCharsets.UTF_8).length, type });
            searchFrom = utf16Start + text.length();
        }

        private void writeUvarint(long value) {
            while ((value & ~0x7FL) != 0) {
                values.write((int) ((value & 0x7F) | 0x80));
                value >>>= 7;
            }
            values.write((int) value);
        }

        private static long zigzag(long value) {
            return (value << 1) ^ (value >> 63);
        }
    }

    /** The overflow records of {@code (argument index, text)} pairs. */
    static BytesRef overflow(Object... argsAndTexts) {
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
