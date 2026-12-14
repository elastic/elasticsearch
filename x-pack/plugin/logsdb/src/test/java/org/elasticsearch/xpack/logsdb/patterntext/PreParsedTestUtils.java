/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.ESTestCase.randomBoolean;
import static org.elasticsearch.test.ESTestCase.randomIntBetween;

/**
 * Builds pre-parsed {@code pattern_text} values for tests: a reference spans encoder, the object that reproduces
 * Elasticsearch's own split of a message, and objects with random valid spans.
 */
final class PreParsedTestUtils {

    static final String M1 = "Found 5 errors for service [cheddar1]";
    static final String M2 = "naïve user 42 logged in from 10.0.0.1";
    static final String M3 = "at Mon Jan 5 10:00:00 2026 job done";

    private static final char[] ID_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".toCharArray();

    private PreParsedTestUtils() {}

    /** Describes a Lucene field as its name, doc values type, index options and value, for comparing documents. */
    static String describe(IndexableField field) {
        String value = field.stringValue() != null ? field.stringValue()
            : field.binaryValue() != null ? field.binaryValue().toString()
            : String.valueOf(field.numericValue());
        return field.name() + " " + field.fieldType().docValuesType() + " " + field.fieldType().indexOptions() + " " + value;
    }

    /** Encodes {@code (start, length, type)} triples, in UTF-8 byte offsets, as padded standard base64. */
    static String encodeSpans(int[][] startLenType) {
        return Base64.getEncoder().encodeToString(rawSpans(startLenType));
    }

    /** The decoded spans bytes: {@code uvarint(gap) uvarint(len) u8(type)} per span. */
    static byte[] rawSpans(int[][] startLenType) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int prevEnd = 0;
        for (int[] span : startLenType) {
            writeUvarint(out, span[0] - prevEnd);
            writeUvarint(out, span[1]);
            out.write(span[2]);
            prevEnd = span[0] + span[1];
        }
        return out.toByteArray();
    }

    private static void writeUvarint(ByteArrayOutputStream out, int value) {
        while ((value & ~0x7F) != 0) {
            out.write((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        out.write(value);
    }

    /**
     * The pre-parsed object whose spans are the arguments of {@link PatternTextValueProcessor#split} and whose id is its
     * template id, so it must index exactly like {@code message} sent as a string.
     */
    static Map<String, Object> esEquivalent(String message) {
        PatternTextValueProcessor.Parts parts = PatternTextValueProcessor.split(message);
        List<int[]> spans = new ArrayList<>();
        if (parts.useBinaryDocValuesForRawText() == false) {
            int argsBefore = 0;
            for (int i = 0; i < parts.args().size(); i++) {
                String arg = parts.args().get(i);
                int utf16Start = parts.argsInfo().get(i).offsetInTemplate() + argsBefore;
                int start = new BytesRef(message.substring(0, utf16Start)).length;
                spans.add(new int[] { start, new BytesRef(arg).length, 'A' });
                argsBefore += arg.length();
            }
        }
        return object(message, parts.templateId(), encodeSpans(spans.toArray(int[][]::new)));
    }

    /** A pre-parsed object with random spans on code point boundaries, random type bytes and a random template id. */
    static Map<String, Object> randomValid(String message) {
        BytesRef ref = new BytesRef(message);
        byte[] utf8 = ref.bytes;
        int length = ref.length;
        List<Integer> boundaries = new ArrayList<>();
        for (int i = 0; i <= length; i++) {
            if (i == length || (utf8[i] & 0xC0) != 0x80) {
                boundaries.add(i);
            }
        }
        List<int[]> spans = new ArrayList<>();
        int b = 0;
        while (b < boundaries.size() - 1) {
            b += randomIntBetween(0, 3);
            if (b >= boundaries.size() - 1) {
                break;
            }
            int end = Math.min(boundaries.size() - 1, b + randomIntBetween(1, 4));
            spans.add(new int[] { boundaries.get(b), boundaries.get(end) - boundaries.get(b), randomIntBetween(0, 255) });
            b = end;
        }
        return object(message, randomTemplateId(), encodeSpans(spans.toArray(int[][]::new)));
    }

    static String randomTemplateId() {
        StringBuilder id = new StringBuilder(PatternTextFieldMapper.TEMPLATE_ID_LENGTH);
        for (int i = 0; i < PatternTextFieldMapper.TEMPLATE_ID_LENGTH; i++) {
            id.append(ID_CHARS[randomIntBetween(0, ID_CHARS.length - 1)]);
        }
        return id.toString();
    }

    /** Either the ES-equivalent or a random valid object; message-only when {@code allowMessageOnly} and chosen. */
    static Map<String, Object> randomObject(String message, boolean allowMessageOnly) {
        if (allowMessageOnly && randomIntBetween(0, 4) == 0) {
            return messageOnly(message);
        }
        return randomBoolean() ? esEquivalent(message) : randomValid(message);
    }

    static Map<String, Object> messageOnly(String message) {
        Map<String, Object> object = new LinkedHashMap<>();
        object.put("message", message);
        return object;
    }

    static Map<String, Object> object(String message, String id, String spans) {
        Map<String, Object> object = new LinkedHashMap<>();
        object.put("message", message);
        object.put("id", id);
        object.put("spans", spans);
        return object;
    }
}
