/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.index.mapper.SourceLoader;

import java.io.IOException;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Restores {@code typed_pattern_text} carriers in the synthetic {@code _source} that history snapshots replay. Synthetic
 * {@code _source} returns the rebuilt message string, and re-indexing a string stores it whole, without its template. For every
 * document with a template id this loader patches the field to a carrier rebuilt from the sub-fields, with one span per argument
 * of the rebuilt message and the stored template id, which re-indexes into the same sub-fields.
 * <p>
 * Format indexes are not stored and are written as 0. An argument taken from an overflow record goes to overflow again: a
 * {@code T} or {@code L} argument comes back unresolved and an {@code F} argument as {@code NaN}, and an {@code I} or {@code 4}
 * argument, which overflows only when its kind has no slot left, gets the value 0. A pre-1970 {@code T} argument therefore
 * comes back unresolved, so when it preceded the
 * argument that equals {@code @timestamp}, the latter becomes the first resolved {@code T}. A document stored whole because its
 * template was too long comes back with no spans.
 */
final class TypedPatternTextRecoverySourcePatchLoader implements SourceLoader.SyntheticVectorsLoader {

    private final String fullPath;
    private final TypedPatternTextFieldType fieldType;

    TypedPatternTextRecoverySourcePatchLoader(String fullPath, TypedPatternTextFieldType fieldType) {
        this.fullPath = fullPath;
        this.fieldType = fieldType;
    }

    @Override
    public Leaf leaf(LeafReaderContext context) throws IOException {
        final SortedSetDocValues templateIds = DocValues.getSortedSet(context.reader(), fieldType.templateIdFieldName());
        if (templateIds.getValueCount() == 0) {
            return null;
        }
        final TypedMessageDocValues messages = TypedMessageDocValues.from(context.reader(), fieldType);
        assert messages != null : "a segment with template ids has messages";
        final BytesRefBuilder spans = new BytesRefBuilder();
        final BytesRefBuilder values = new BytesRefBuilder();
        return (doc, acc) -> {
            if (templateIds.advanceExact(doc) == false) {
                return;
            }
            final String id = templateIds.lookupOrd(templateIds.nextOrd()).utf8ToString();
            final boolean found = messages.advanceExact(doc);
            assert found : "a document with a template id has a message";
            final BytesRef message = messages.binaryValue();
            spans.clear();
            values.clear();
            int previousEnd = 0;
            for (int arg = 0; arg < messages.argCount(); arg++) {
                final int start = messages.argStart(arg);
                final int end = messages.argEnd(arg);
                TypedLayout.appendUvarint(spans, start - previousEnd);
                TypedLayout.appendUvarint(spans, end - start);
                spans.append(messages.argType(arg));
                previousEnd = end;
                appendValue(values, messages, arg);
            }
            final Map<String, Object> carrier = new LinkedHashMap<>();
            carrier.put(PatternTextFieldMapper.PRE_PARSED_MESSAGE, message.utf8ToString());
            carrier.put(PatternTextFieldMapper.PRE_PARSED_ID, id);
            carrier.put(PatternTextFieldMapper.PRE_PARSED_SPANS, base64(spans.get()));
            if (values.length() > 0) {
                carrier.put(TypedPatternTextFieldMapper.PRE_PARSED_VALUES, base64(values.get()));
            }
            acc.add(new SourceLoader.LeafStringReplacePatch(fullPath, carrier));
        };
    }

    /** Appends the {@link PreParsedValues} record of argument {@code arg}. */
    private static void appendValue(BytesRefBuilder out, TypedMessageDocValues messages, int arg) {
        final boolean resolved = messages.argResolved(arg);
        final long value = messages.argValue(arg);
        switch (messages.argType(arg)) {
            case 'I' -> appendUvarint64(out, zigzag(resolved ? value : 0));
            case 'F' -> {
                final long bits = resolved ? value : Double.doubleToRawLongBits(Double.NaN);
                for (int i = 0; i < Long.BYTES; i++) {
                    out.append((byte) (bits >>> (8 * i)));
                }
            }
            case '4' -> {
                final int octets = resolved ? (int) value : 0;
                for (int shift = 24; shift >= 0; shift -= 8) {
                    out.append((byte) (octets >>> shift));
                }
            }
            case 'T', 'L' -> {
                out.append((byte) (resolved ? 1 : 0));
                if (resolved) {
                    appendUvarint64(out, messages.argType(arg) == 'T' ? zigzag(value) : value);
                    out.append((byte) 0);
                }
            }
            default -> {
                // H, U and A have no record bytes
            }
        }
    }

    private static long zigzag(long value) {
        return (value << 1) ^ (value >> 63);
    }

    private static void appendUvarint64(BytesRefBuilder out, long value) {
        while ((value & ~0x7FL) != 0) {
            out.append((byte) ((value & 0x7F) | 0x80));
            value >>>= 7;
        }
        out.append((byte) value);
    }

    private static String base64(BytesRef bytes) {
        return Base64.getEncoder().encodeToString(Arrays.copyOfRange(bytes.bytes, bytes.offset, bytes.offset + bytes.length));
    }
}
