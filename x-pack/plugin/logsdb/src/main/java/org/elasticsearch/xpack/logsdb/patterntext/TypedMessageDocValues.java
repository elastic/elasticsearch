/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fielddata.LeafFieldData;
import org.elasticsearch.index.fielddata.LeafNumericFieldData;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.fielddata.SortedNumericDoubleValues;
import org.elasticsearch.index.fielddata.SortedNumericLongValues;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.SortedNumericDocValuesSyntheticFieldLoaderLayer;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.xpack.logsdb.patterntext.TypedLayout.Kind;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;

/**
 * The messages of a {@code typed_pattern_text} field, rebuilt from its sub-fields. A document without a template has its whole
 * message in the {@code raw} sub-field. Any other document has a template, and each of its arguments comes from an overflow record,
 * from its slot, or, when the template names it {@link TypedLayout#TIMESTAMP_MILLIS} or {@link TypedLayout#TIMESTAMP_NANOS},
 * from {@code @timestamp} and the sub-millisecond sub-field.
 * <p>
 * Overflow records and text slots hold the argument's text, so those arguments are rebuilt exactly. {@code I}, {@code F} and
 * {@code 4} slots hold a value, which is rendered canonically ({@code Long.toString}, {@code Double.toString}, the dotted quad),
 * whatever text it was written as. Time slots hold an instant, which is rendered as an ISO-8601 instant ({@code T}) or as
 * {@code HH:mm:ss.SSS} ({@code L}), whatever text it was written as.
 * <p>
 * Only {@link #advanceExact} is supported, with increasing documents. Besides the message, the last rebuilt document's arguments
 * are exposed so that the producer's carrier can be rebuilt for recovery.
 */
final class TypedMessageDocValues extends BinaryDocValues {

    private static final BytesRef NO_OVERFLOW = new BytesRef();

    private final LeafReader reader;
    private final TypedPatternTextFieldType fieldType;
    private final SortedSetDocValues templates;
    private final BinaryDocValues raw;
    private final BinaryDocValues overflow;
    private final SlotValues[][] slots = new SlotValues[Kind.VALUES.length][];
    private final int[] occurrences = new int[Kind.VALUES.length];
    private final BytesRefBuilder message = new BytesRefBuilder();
    private final SortedNumericDocValues timestamps;
    private final SortedNumericLongValues subMillis;
    private BytesRef value;
    private int docID = -1;

    private int argCount;
    private int[] argStarts = new int[8];
    private int[] argEnds = new int[8];
    private byte[] argTypes = new byte[8];
    private boolean[] argResolved = new boolean[8];
    private long[] argValues = new long[8];

    private int overflowPos;
    private int overflowEnd;
    private int nextOverflowArg;

    /**
     * Opens every sub-field up front: a reader that rebuilds one in-memory document at a time, as {@code columnar_stored}
     * source does, only fills the doc values that were requested before the first document.
     */
    private TypedMessageDocValues(
        LeafReader reader,
        TypedPatternTextFieldType fieldType,
        SortedSetDocValues templates,
        BinaryDocValues raw,
        BinaryDocValues overflow
    ) throws IOException {
        this.reader = reader;
        this.fieldType = fieldType;
        this.templates = templates;
        this.raw = raw;
        this.overflow = overflow;
        for (Kind kind : Kind.VALUES) {
            slots[kind.ordinal()] = new SlotValues[fieldType.slotCount(kind)];
            for (int slot = 0; slot < slots[kind.ordinal()].length; slot++) {
                slots[kind.ordinal()][slot] = loadSlot(kind, slot);
            }
        }
        this.timestamps = SortedNumericDocValuesSyntheticFieldLoaderLayer.docValuesOrNull(
            reader,
            DataStreamTimestampFieldMapper.DEFAULT_PATH
        );
        this.subMillis = ((LeafNumericFieldData) load(fieldType.subMillisFieldType())).getLongValues();
    }

    /** The messages of {@code fieldType} in {@code reader}, or {@code null} when no document of the segment has one. */
    static TypedMessageDocValues from(LeafReader reader, TypedPatternTextFieldType fieldType) throws IOException {
        final SortedSetDocValues templates = reader.getSortedSetDocValues(fieldType.templateFieldName());
        final BinaryDocValues raw = reader.getBinaryDocValues(fieldType.rawFieldName());
        if (templates == null && raw == null) {
            return null;
        }
        return new TypedMessageDocValues(reader, fieldType, templates, raw, reader.getBinaryDocValues(fieldType.overflowFieldName()));
    }

    @Override
    public boolean advanceExact(int target) throws IOException {
        docID = target;
        argCount = 0;
        if (raw != null && raw.advanceExact(target)) {
            value = raw.binaryValue();
            return true;
        }
        if (templates == null || templates.advanceExact(target) == false) {
            value = null;
            return false;
        }
        final BytesRef template = templates.lookupOrd(templates.nextOrd());
        rebuild(target, template, overflow != null && overflow.advanceExact(target) ? overflow.binaryValue() : NO_OVERFLOW);
        value = message.get();
        return true;
    }

    @Override
    public BytesRef binaryValue() {
        return value;
    }

    @Override
    public int docID() {
        return docID;
    }

    @Override
    public int nextDoc() {
        throw new UnsupportedOperationException();
    }

    @Override
    public int advance(int target) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long cost() {
        return (templates == null ? 0 : templates.cost()) + (raw == null ? 0 : raw.cost());
    }

    /** The number of arguments of the last rebuilt message; 0 for a message without a template. */
    int argCount() {
        return argCount;
    }

    /** The UTF-8 offset in the message where argument {@code arg} starts. */
    int argStart(int arg) {
        return argStarts[arg];
    }

    /** The UTF-8 offset in the message where argument {@code arg} ends. */
    int argEnd(int arg) {
        return argEnds[arg];
    }

    /** The producer's type byte of argument {@code arg}, as normalized by the template. */
    byte argType(int arg) {
        return argTypes[arg];
    }

    /** Whether argument {@code arg} came with its typed value: false for one taken from an overflow record or a text slot. */
    boolean argResolved(int arg) {
        return argResolved[arg];
    }

    /** The typed value of a resolved argument, in the representation of {@link PreParsedValues#longValue}. */
    long argValue(int arg) {
        return argValues[arg];
    }

    private void rebuild(int doc, BytesRef template, BytesRef overflowRecords) throws IOException {
        message.clear();
        Arrays.fill(occurrences, 0);
        final byte[] overflowBytes = overflowRecords.bytes;
        overflowPos = overflowRecords.offset;
        overflowEnd = overflowRecords.offset + overflowRecords.length;
        nextOverflowArg = overflowPos < overflowEnd ? readUvarint(overflowBytes) : TypedLayout.NO_ARG;

        final byte[] bytes = template.bytes;
        final int end = template.offset + template.length;
        int literalStart = template.offset;
        int i = template.offset;
        while (i < end) {
            if (bytes[i] != '%') {
                i++;
                continue;
            }
            message.append(bytes, literalStart, i - literalStart);
            final byte type = bytes[i + 1];
            i += 2;
            literalStart = i;
            if (type == '%') {
                message.append((byte) '%');
                continue;
            }
            final int arg = argCount;
            final int start = message.length();
            if (type == TypedLayout.TIMESTAMP_MILLIS || type == TypedLayout.TIMESTAMP_NANOS) {
                occurrences[Kind.TIME.ordinal()]++;
                final long nanos = timestampNanos(doc, type == TypedLayout.TIMESTAMP_NANOS);
                appendAscii(Instant.ofEpochSecond(0, nanos).toString());
                recordArg(start, Kind.TIME.typeByte, true, nanos);
                continue;
            }
            final Kind kind = Kind.of(type);
            final int slot = occurrences[kind.ordinal()]++;
            if (arg == nextOverflowArg) {
                final int length = readUvarint(overflowBytes);
                message.append(overflowBytes, overflowPos, length);
                overflowPos += length;
                nextOverflowArg = overflowPos < overflowEnd ? readUvarint(overflowBytes) : TypedLayout.NO_ARG;
                recordArg(start, kind.typeByte, false, 0);
            } else {
                appendSlot(doc, kind, slot, start);
            }
        }
        message.append(bytes, literalStart, end - literalStart);
        if (nextOverflowArg != TypedLayout.NO_ARG) {
            throw new IllegalStateException(
                "[" + fieldType.name() + "] has an overflow record for argument [" + nextOverflowArg + "] that its template lacks"
            );
        }
    }

    private void appendSlot(int doc, Kind kind, int slot, int start) throws IOException {
        if (slot >= slots[kind.ordinal()].length) {
            throw missingSlot(doc, kind, slot);
        }
        final SlotValues values = slots[kind.ordinal()][slot];
        if (values.advanceExact(doc) == false) {
            throw missingSlot(doc, kind, slot);
        }
        switch (kind) {
            case LONG -> {
                final long v = values.longs.nextValue();
                appendAscii(Long.toString(v));
                recordArg(start, kind.typeByte, true, v);
            }
            case DOUBLE -> {
                final double v = values.doubles.nextValue();
                appendAscii(Double.toString(v));
                recordArg(start, kind.typeByte, true, Double.doubleToRawLongBits(v));
            }
            case IP -> {
                final BytesRef ip = values.bytes.nextValue();
                assert ip.length == 16 : ip.length;
                int octets = 0;
                for (int i = 12; i < 16; i++) {
                    final int octet = ip.bytes[ip.offset + i] & 0xFF;
                    octets = (octets << 8) | octet;
                    if (i > 12) {
                        message.append((byte) '.');
                    }
                    appendAscii(Integer.toString(octet));
                }
                recordArg(start, kind.typeByte, true, octets);
            }
            case TIME -> {
                final long nanos = values.longs.nextValue();
                appendAscii(Instant.ofEpochSecond(0, nanos).toString());
                recordArg(start, kind.typeByte, true, nanos);
            }
            case TIME_OF_DAY -> {
                final long millisOfDay = values.longs.nextValue();
                appendTimeOfDay(millisOfDay);
                recordArg(start, kind.typeByte, true, millisOfDay);
            }
            case HEX, UUID, TEXT -> {
                message.append(values.bytes.nextValue());
                recordArg(start, kind.typeByte, false, 0);
            }
        }
    }

    private long timestampNanos(int doc, boolean timestampIsNanos) throws IOException {
        if (timestamps == null || timestamps.advanceExact(doc) == false) {
            throw new IllegalStateException(
                "[" + fieldType.name() + "] takes an argument from [@timestamp], which doc [" + doc + "] does not have"
            );
        }
        final long timestamp = timestamps.nextValue();
        if (timestampIsNanos) {
            return timestamp;
        }
        return timestamp * 1_000_000L + (subMillis.advanceExact(doc) ? subMillis.nextValue() : 0);
    }

    private SlotValues loadSlot(Kind kind, int slot) {
        final LeafFieldData leaf = load(fieldType.slotFieldType(kind, slot));
        return switch (kind) {
            case LONG, TIME_OF_DAY -> new SlotValues(((LeafNumericFieldData) leaf).getLongValues(), null, null);
            case TIME -> new SlotValues(((SortedNumericIndexFieldData.NanoSecondFieldData) leaf).getLongValuesAsNanos(), null, null);
            case DOUBLE -> new SlotValues(null, ((LeafNumericFieldData) leaf).getDoubleValues(), null);
            case IP, HEX, UUID, TEXT -> new SlotValues(null, null, leaf.getBytesValues());
        };
    }

    private LeafFieldData load(MappedFieldType subField) {
        return subField.fielddataBuilder(
            FieldDataContext.noRuntimeFields(fieldType.indexName(), "rebuilding [" + TypedPatternTextFieldType.CONTENT_TYPE + "] messages")
        ).build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService()).load(reader.getContext());
    }

    private IllegalStateException missingSlot(int doc, Kind kind, int slot) {
        return new IllegalStateException(
            "doc [" + doc + "] has no value in [" + fieldType.slotFieldName(kind, slot) + "], which its template takes an argument from"
        );
    }

    private void recordArg(int start, byte type, boolean resolved, long argValue) {
        if (argCount == argStarts.length) {
            final int size = ArrayUtil.oversize(argCount + 1, Long.BYTES);
            argStarts = ArrayUtil.growExact(argStarts, size);
            argEnds = ArrayUtil.growExact(argEnds, size);
            argTypes = ArrayUtil.growExact(argTypes, size);
            argResolved = Arrays.copyOf(argResolved, size);
            argValues = ArrayUtil.growExact(argValues, size);
        }
        argStarts[argCount] = start;
        argEnds[argCount] = message.length();
        argTypes[argCount] = type;
        argResolved[argCount] = resolved;
        argValues[argCount] = argValue;
        argCount++;
    }

    private void appendAscii(String text) {
        for (int i = 0; i < text.length(); i++) {
            message.append((byte) text.charAt(i));
        }
    }

    private void appendTimeOfDay(long millisOfDay) {
        appendPadded(millisOfDay / 3_600_000, 2);
        message.append((byte) ':');
        appendPadded(millisOfDay / 60_000 % 60, 2);
        message.append((byte) ':');
        appendPadded(millisOfDay / 1_000 % 60, 2);
        message.append((byte) '.');
        appendPadded(millisOfDay % 1_000, 3);
    }

    private void appendPadded(long value, int width) {
        final String digits = Long.toString(value);
        for (int i = digits.length(); i < width; i++) {
            message.append((byte) '0');
        }
        appendAscii(digits);
    }

    private int readUvarint(byte[] bytes) {
        int value = 0;
        for (int shift = 0;; shift += 7) {
            final byte b = bytes[overflowPos++];
            value |= (b & 0x7F) << shift;
            if (b >= 0) {
                return value;
            }
        }
    }

    /** The values of one slot, in the one form its kind is read as. */
    private record SlotValues(SortedNumericLongValues longs, SortedNumericDoubleValues doubles, SortableBinaryDocValues bytes) {
        boolean advanceExact(int doc) throws IOException {
            if (longs != null) {
                return longs.advanceExact(doc);
            }
            if (doubles != null) {
                return doubles.advanceExact(doc);
            }
            return bytes.advanceExact(doc);
        }
    }
}
