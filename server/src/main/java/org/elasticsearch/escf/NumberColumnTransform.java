/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import com.carrotsearch.hppc.IntArrayList;

import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.sourcebatch.FloatNarrowing;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.support.AbstractXContentParser;

import java.util.function.Consumer;
import java.util.function.LongUnaryOperator;

/**
 * Converts a numeric {@link EscfColumn} (LONG, DOUBLE, STRING, ARRAY, or UNION) into an
 * {@link EscfColumnData} of LONG kind holding the sortable-long doc-values encoding for a given
 * {@link NumberFieldMapper.NumberType}. STRING values are parsed with indexing-path semantics:
 * integer types try an ASCII fast path then fall back to {@link AbstractXContentParser};
 * float/double go straight to {@link String} parsing. {@code coerce=false} rejects any string.
 */
public final class NumberColumnTransform {

    private NumberColumnTransform() {}

    /**
     * Converts a LONG or ARRAY {@link EscfColumn} whose values are
     * {@link HalfFloatPoint#halfFloatToSortableShort} encoded sortable shorts into a BINARY
     * {@link EscfColumnData} containing the 2-byte {@link HalfFloatPoint} BKD point encoding for
     * each value. Use the result with a {@link org.elasticsearch.escf.LuceneBinaryColumn} to emit
     * the points column for an indexed {@code half_float} field. An ARRAY source yields an ARRAY of
     * BINARY, one element per source element.
     */
    public static EscfColumnData toHalfFloatPointBinaryColumn(EscfColumn source, Recycler<BytesRef> recycler) {
        assert source.kind() == EscfColumnKind.LONG || source.kind() == EscfColumnKind.ARRAY
            : "expected LONG or ARRAY, got " + EscfColumnKind.name(source.kind());
        try (EscfColumnBuilder builder = newBytesBuilder(recycler)) {
            final byte[] buf = new byte[Short.BYTES];
            final BytesRef ref = new BytesRef(buf);
            LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                HalfFloatPoint.encodeDimension(HalfFloatPoint.sortableShortToHalfFloat((short) cursor.longValue()), buf, 0);
                builder.setBinary(doc, ref);
            }
            return builder.finish(source.docCount());
        }
    }

    public static EscfColumnData toSortableLongColumn(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler
    ) {
        return toSortableLongColumn(source, type, coerce, recycler, null, false);
    }

    public static EscfColumnData toSortableLongColumn(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement,
        boolean rejectDroppedValues
    ) {
        return toSortableLongColumn(source, type, coerce, recycler, nullReplacement, rejectDroppedValues, data -> {});
    }

    public static EscfColumnData toSortableLongColumn(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement,
        boolean rejectDroppedValues,
        Consumer<EscfColumnData> ownedSink
    ) {
        return toSortableLongColumn(source, type, coerce, recycler, nullReplacement, rejectDroppedValues, ownedSink, null);
    }

    /**
     * @param rejectDroppedValues whether to throw rather than let an array element produce no output value. The
     *     row path records such a slot in the offsets sidecar as a null ordinal, which {@link ColumnarOffsetsBuilder}
     *     does not emit. Callers that record a sidecar pass {@code true} to fall the chunk back to the row path instead.
     * @param malformed where to report the documents whose value the row path would reject, which have no value in the result;
     *     with {@code null}, or for an ARRAY column, the first such value throws {@link IllegalArgumentException}
     */
    public static EscfColumnData toSortableLongColumn(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement,
        boolean rejectDroppedValues,
        Consumer<EscfColumnData> ownedSink,
        @Nullable MalformedSink malformed
    ) {
        final boolean perRow = source.kind() == EscfColumnKind.LONG
            || source.kind() == EscfColumnKind.DOUBLE
            || source.kind() == EscfColumnKind.STRING
            || source.kind() == EscfColumnKind.UNION;
        if (malformed == null || perRow == false) {
            return convertBulk(source, type, coerce, recycler, nullReplacement, rejectDroppedValues, ownedSink);
        }
        EscfColumnData result;
        if (malformed.isSkipOnly()) {
            result = convertSkippingMalformed(source, type, coerce, recycler, nullReplacement, malformed);
        } else {
            try {
                return convertBulk(source, type, coerce, recycler, nullReplacement, rejectDroppedValues, ownedSink);
            } catch (IllegalArgumentException e) {
                result = convertSkippingMalformed(source, type, coerce, recycler, nullReplacement, malformed);
            }
        }
        ownedSink.accept(result);
        return result;
    }

    private static EscfColumnData convertBulk(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement,
        boolean rejectDroppedValues,
        Consumer<EscfColumnData> ownedSink
    ) {
        return switch (source.kind()) {
            case EscfColumnKind.LONG -> fromLong(source, type, recycler, ownedSink);
            case EscfColumnKind.DOUBLE -> {
                EscfColumnData result = fromDouble(source, type, coerce, recycler);
                ownedSink.accept(result);
                yield result;
            }
            case EscfColumnKind.STRING -> {
                // A scalar "" is a bare null, which records no offsets slot (see ColumnarNullPolicy#keepsNullSlot).
                EscfColumnData result = fromString(source, type, coerce, recycler, nullReplacement, false);
                ownedSink.accept(result);
                yield result;
            }
            case EscfColumnKind.ARRAY -> fromArray(source, type, coerce, recycler, nullReplacement, rejectDroppedValues, ownedSink);
            case EscfColumnKind.UNION -> {
                EscfColumnData result = fromUnion(source, type, coerce, recycler, nullReplacement);
                ownedSink.accept(result);
                yield result;
            }
            default -> throw new UnsupportedOperationException(
                "toSortableLongColumn: unsupported ESCF column kind ["
                    + EscfColumnKind.name(source.kind())
                    + "] — only LONG, DOUBLE, STRING, ARRAY, and UNION are supported"
            );
        };
    }

    /**
     * Converts a UNION column row by row on its type byte, e.g. integers mixed with floats. Rows that the row path would
     * reject throw {@link IllegalArgumentException}, which a {@link MalformedSink} turns into a malformed document. Rows it would
     * record differently (booleans, objects, arrays, a double that needs its original spelling) throw
     * {@link UnsupportedOperationException} so that the batch falls back to the row path.
     */
    private static EscfColumnData fromUnion(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement
    ) {
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            final long min = integerMinForType(type);
            final long max = integerMaxForType(type);
            final long[] scratch = new long[1];
            final EscfColumnCursor rows = source.cursor();
            while (rows.nextPresent()) {
                convertUnionRow(builder, rows, type, coerce, nullReplacement, min, max, scratch);
            }
            return builder.finish(source.docCount());
        }
    }

    /** Converts one row of a UNION column on its type byte; see {@link #fromUnion} for the rows it refuses. */
    private static void convertUnionRow(
        EscfColumnBuilder builder,
        EscfColumnCursor row,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Long nullReplacement,
        long min,
        long max,
        long[] scratch
    ) {
        final int doc = row.row();
        final byte rowType = row.typeByteForPresent();
        switch (rowType) {
            case SourceValueType.LONG -> builder.setLong(doc, longToSortable(row.longValue(), type));
            case SourceValueType.INT -> builder.setLong(doc, longToSortable(row.intValue(), type));
            case SourceValueType.DOUBLE -> builder.setLong(doc, doubleToSortable(row, row.doubleValue(), type, coerce));
            // The row path widens a float to a double, as the implicit conversion does here.
            case SourceValueType.FLOAT -> builder.setLong(doc, doubleToSortable(row, row.floatValue(), type, coerce));
            case SourceValueType.STRING -> {
                // Checked for each row, so that with coerce=false every string is malformed rather than only the first.
                AbstractXContentParser.checkCoerceString(coerce, classForType(type));
                BytesRef value = row.binaryValue();
                if (coerce && value.length == 0) {
                    if (nullReplacement != null) {
                        builder.setLong(doc, nullReplacement);
                    }
                } else {
                    builder.setLong(doc, stringToSortableLong(value, type, min, max, scratch));
                }
            }
            case SourceValueType.NULL -> {
                if (nullReplacement != null) {
                    builder.setLong(doc, nullReplacement);
                }
            }
            case SourceValueType.TRUE, SourceValueType.FALSE, SourceValueType.BINARY, SourceValueType.KEY_VALUE,
                SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY, SourceValueType.ABSENT -> throw new UnsupportedOperationException(
                    "toSortableLongColumn: UNION row type [" + SourceValueType.name(rowType) + "] is not supported for a number"
                );
            default -> throw new IllegalStateException("unexpected union value type [" + SourceValueType.name(rowType) + "]");
        }
    }

    /** The sortable long for one long value, as {@link #fromLong} computes it for a whole column. */
    private static long longToSortable(long l, NumberFieldMapper.NumberType type) {
        return switch (type) {
            case LONG -> l;
            case BYTE -> checkedRange(l, Byte.MIN_VALUE, Byte.MAX_VALUE, "a byte");
            case SHORT -> checkedRange(l, Short.MIN_VALUE, Short.MAX_VALUE, "a short");
            case INTEGER -> checkedRange(l, Integer.MIN_VALUE, Integer.MAX_VALUE, "an integer");
            case FLOAT -> NumericUtils.floatToSortableInt((float) l);
            case DOUBLE -> NumericUtils.doubleToSortableLong((double) l);
            case HALF_FLOAT -> toValidatedHalfFloat((float) l);
        };
    }

    private static long checkedRange(long l, long min, long max, String typeName) {
        if (l < min || l > max) {
            throw new IllegalArgumentException("Value [" + l + "] is out of range for " + typeName);
        }
        return l;
    }

    /**
     * The sortable long for the double {@code d} of the row {@code row} is on, as {@link #fromDouble} computes it for a whole column.
     * A union row carries no spelling, so a float midpoint, which the row path parses from the client's text, is left to the row path.
     */
    private static long doubleToSortable(EscfColumnCursor row, double d, NumberFieldMapper.NumberType type, boolean coerce) {
        return switch (type) {
            case DOUBLE -> NumericUtils.doubleToSortableLong(finite(d));
            case FLOAT -> floatToSortable(narrowToFloat(row, d));
            case HALF_FLOAT -> toValidatedHalfFloat(narrowToFloat(row, d));
            case BYTE -> narrowedDouble(d, Byte.MIN_VALUE, Byte.MAX_VALUE, "a byte", coerce, true);
            case SHORT -> narrowedDouble(d, Short.MIN_VALUE, Short.MAX_VALUE, "a short", coerce, true);
            case INTEGER -> narrowedDouble(d, Integer.MIN_VALUE, Integer.MAX_VALUE, "an integer", coerce, false);
            case LONG -> narrowedDouble(d, Long.MIN_VALUE, Long.MAX_VALUE, "a long", coerce, false);
        };
    }

    private static float narrowToFloat(EscfColumnCursor row, double d) {
        if (row.column().kind() == EscfColumnKind.DOUBLE) {
            return doubleAsFloat(row, d);
        }
        if (FloatNarrowing.isFloatMidpoint(d)) {
            throw new UnsupportedOperationException("toSortableLongColumn: a UNION double [" + d + "] needs its original spelling");
        }
        return (float) d;
    }

    /** The row path rejects a non-finite double, which {@code 1e400} or a binary format can give; reject it here as well. */
    private static double finite(double d) {
        if (Double.isFinite(d) == false) {
            throw new IllegalArgumentException("[double] supports only finite values, but got [" + d + "]");
        }
        return d;
    }

    /** False for NaN. */
    private static boolean fitsRange(double d, double min, double max) {
        return d >= min && d <= max;
    }

    /**
     * @param truncateFirst whether the range applies to the value with its fraction cut off, as the row path reads a byte or a short
     *     through an int; an integer or a long is judged as the double it is
     */
    private static long narrowedDouble(double d, double min, double max, String typeName, boolean coerce, boolean truncateFirst) {
        if (Double.isNaN(d)) {
            // The row path reads a numeric NaN as 0 when coercing, as Jackson's (int) and (long) casts do, and rejects it otherwise
            // as a lossy conversion. The range check below would reject it in both cases.
            if (coerce) {
                return 0L;
            }
            throw new IllegalArgumentException("Value [" + d + "] has a decimal part");
        }
        final double judged = truncateFirst ? (d < 0 ? Math.ceil(d) : Math.floor(d)) : d;
        if (fitsRange(judged, min, max) == false) {
            throw new IllegalArgumentException("Value [" + d + "] is out of range for " + typeName);
        }
        if (coerce == false && d % 1 != 0) {
            throw new IllegalArgumentException("Value [" + d + "] has a decimal part");
        }
        return (long) judged;
    }

    private static EscfColumnData fromArray(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement,
        boolean rejectDroppedValues,
        Consumer<EscfColumnData> ownedSink
    ) {
        // Materialize the array structure: offsets + child data. The child is always dense (all
        // elements present — absent rows are represented by an empty offset range, not a child gap).
        EscfColumnData sourceData = source.toColumnData();
        EscfColumnData childData = sourceData.child();
        EscfColumn child = EscfColumn.from(childData);
        return switch (child.kind()) {
            case EscfColumnKind.STRING -> {
                EscfColumnData result = fromString(source, type, coerce, recycler, nullReplacement, rejectDroppedValues);
                ownedSink.accept(result);
                yield result;
            }
            case EscfColumnKind.LONG -> {
                // Register the child's allocation (not the ARRAY wrapper): EscfColumnData.close()
                // recurses into child, so registering the ARRAY wrapper when the child is zero-copy
                // would incorrectly decRef source-batch buffers.
                EscfColumnData childResult = fromLong(child, type, recycler, ownedSink);
                yield EscfColumnData.ofArray(sourceData.docCount(), sourceData.validity(), sourceData.offsets(), childResult);
            }
            case EscfColumnKind.DOUBLE -> {
                EscfColumnData childResult = fromDouble(child, type, coerce, recycler);
                ownedSink.accept(childResult);
                yield EscfColumnData.ofArray(sourceData.docCount(), sourceData.validity(), sourceData.offsets(), childResult);
            }
            default -> throw new UnsupportedOperationException(
                "toSortableLongColumn: ARRAY child kind ["
                    + EscfColumnKind.name(child.kind())
                    + "] is not supported — child must be LONG, DOUBLE, or STRING"
            );
        };
    }

    private static EscfColumnData fromString(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement,
        boolean rejectDroppedValues
    ) {
        AbstractXContentParser.checkCoerceString(coerce, classForType(type));
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            // retainValues=false: each value is parsed inside the loop body, before the cursor advances.
            ObjectTupleCursor<BytesRef> cursor = source.bytesRefCursor(false);
            final long min = integerMinForType(type);
            final long max = integerMaxForType(type);
            final long[] scratch = new long[1];
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                BytesRef value = cursor.value();
                if (coerce && value.length == 0) {
                    if (nullReplacement != null) {
                        builder.setLong(doc, nullReplacement);
                    } else if (rejectDroppedValues) {
                        throw new UnsupportedOperationException(
                            "toSortableLongColumn: an empty string with no null_value records a null offsets slot as an array element, "
                                + "which the columnar offsets sidecar does not emit"
                        );
                    }
                    continue;
                }
                builder.setLong(doc, stringToSortableLong(value, type, min, max, scratch));
            }
            return builder.finish(source.docCount());
        }
    }

    /**
     * Parses a UTF-8 {@link BytesRef} into the sortable-long encoding for {@code type}: integer
     * types try the ASCII fast path first, float/double go straight to the string slow path.
     */
    private static long stringToSortableLong(BytesRef ref, NumberFieldMapper.NumberType type, long min, long max, long[] scratch) {
        if (ref.length > AbstractXContentParser.MAX_NUMERIC_STRING_LENGTH) {
            throw new IllegalArgumentException(
                "Numeric value length ["
                    + ref.length
                    + "] exceeds the maximum of ["
                    + AbstractXContentParser.MAX_NUMERIC_STRING_LENGTH
                    + "]"
            );
        }
        return switch (type) {
            case FLOAT, HALF_FLOAT, DOUBLE -> stringSlowPath(ref, type);
            case BYTE, SHORT, INTEGER, LONG -> tryParseAsciiLong(ref, min, max, scratch) ? scratch[0] : stringSlowPath(ref, type);
        };
    }

    /** Lower bound for the integer ASCII fast path; float/double are unused (they take the slow path). */
    private static long integerMinForType(NumberFieldMapper.NumberType type) {
        return switch (type) {
            case BYTE -> Byte.MIN_VALUE;
            case SHORT -> Short.MIN_VALUE;
            case INTEGER -> Integer.MIN_VALUE;
            case LONG, FLOAT, HALF_FLOAT, DOUBLE -> Long.MIN_VALUE;
        };
    }

    /** Upper bound for the integer ASCII fast path; float/double are unused (they take the slow path). */
    private static long integerMaxForType(NumberFieldMapper.NumberType type) {
        return switch (type) {
            case BYTE -> Byte.MAX_VALUE;
            case SHORT -> Short.MAX_VALUE;
            case INTEGER -> Integer.MAX_VALUE;
            case LONG, FLOAT, HALF_FLOAT, DOUBLE -> Long.MAX_VALUE;
        };
    }

    /** Slow-path String fallback; separate to avoid inlining cold code into the hot path. */
    private static long stringSlowPath(BytesRef ref, NumberFieldMapper.NumberType type) {
        String s = ref.utf8ToString();
        return switch (type) {
            case LONG -> AbstractXContentParser.toLong(s, true);
            case INTEGER -> AbstractXContentParser.parseInt(s);
            case SHORT -> AbstractXContentParser.parseShort(s);
            case BYTE -> {
                // BYTE indexes via parser.intValue, so the coerce-rejection class is Integer.
                int intVal = AbstractXContentParser.parseInt(s);
                if (intVal < Byte.MIN_VALUE || intVal > Byte.MAX_VALUE) {
                    throw new IllegalArgumentException("Value [" + intVal + "] is out of range for a byte");
                }
                yield intVal;
            }
            case FLOAT -> floatToSortable(Float.parseFloat(s));
            case HALF_FLOAT -> toValidatedHalfFloat(Float.parseFloat(s));
            case DOUBLE -> {
                double d = Double.parseDouble(s);
                if (Double.isFinite(d) == false) {
                    throw new IllegalArgumentException("[double] supports only finite values, but got [" + d + "]");
                }
                yield NumericUtils.doubleToSortableLong(d);
            }
        };
    }

    /**
     * Parses a plain ASCII decimal integer from {@code ref} into {@code out[0]} without allocating
     * a {@link String}. Accepts optional {@code '-'} then one or more ASCII digits, nothing else;
     * accumulates negatively to handle {@link Long#MIN_VALUE} without overflow. Returns {@code true}
     * on success; {@code false} if the bytes are not a plain integer or the value is outside
     * {@code [min, max]} — the caller then falls back to {@link String} parsing.
     */
    private static boolean tryParseAsciiLong(BytesRef ref, long min, long max, long[] out) {
        byte[] bytes = ref.bytes;
        int offset = ref.offset;
        int len = ref.length;
        if (len == 0) {
            return false;
        }
        int pos = offset;
        int end = offset + len;
        boolean negative = false;
        if (bytes[pos] == '-') {
            negative = true;
            pos++;
            if (pos == end) {
                return false; // bare '-' is not a number
            }
        }
        long negativeAcc = 0;
        while (pos < end) {
            int digit = bytes[pos] - '0';
            if (digit < 0 || digit > 9) {
                return false; // non-digit byte (e.g. '.', 'e', '+', whitespace)
            }
            if (negativeAcc < Long.MIN_VALUE / 10) {
                return false; // would overflow on next multiply
            }
            negativeAcc = negativeAcc * 10 - digit;
            if (negativeAcc > 0) {
                return false; // wrapped around (only possible for very large magnitudes)
            }
            pos++;
        }
        long value = negative ? negativeAcc : -negativeAcc;
        if (negative == false && negativeAcc == Long.MIN_VALUE) {
            return false; // -Long.MIN_VALUE overflows; narrower types can't represent it anyway
        }
        if (value < min || value > max) {
            return false; // out of target-type range → let String path produce the proper error message
        }
        out[0] = value;
        return true;
    }

    private static Class<? extends Number> classForType(NumberFieldMapper.NumberType type) {
        return switch (type) {
            case LONG -> Long.class;
            case INTEGER -> Integer.class;
            case SHORT -> Short.class;
            case BYTE -> Integer.class; // BYTE indexes via parser.intValue
            case FLOAT, HALF_FLOAT -> Float.class;
            case DOUBLE -> Double.class;
        };
    }

    private static EscfColumnData fromLong(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        Recycler<BytesRef> recycler,
        Consumer<EscfColumnData> ownedSink
    ) {
        return switch (type) {
            // Two's-complement longs are already the sortable encoding: zero-copy no-op.
            // These alias the source column — do NOT register with ownedSink.
            case LONG -> source.toColumnData();
            case BYTE -> {
                validateLongRange(source, Byte.MIN_VALUE, Byte.MAX_VALUE, "a byte");
                yield source.toColumnData();
            }
            case SHORT -> {
                validateLongRange(source, Short.MIN_VALUE, Short.MAX_VALUE, "a short");
                yield source.toColumnData();
            }
            case INTEGER -> {
                validateLongRange(source, Integer.MIN_VALUE, Integer.MAX_VALUE, "an integer");
                yield source.toColumnData();
            }
            // These allocate recycler-backed buffers — register with ownedSink.
            // (float) l and (double) l match the row path: Jackson uses l2f/l2d directly.
            case FLOAT -> {
                EscfColumnData result = copyLong(source, l -> (long) NumericUtils.floatToSortableInt((float) l), recycler);
                ownedSink.accept(result);
                yield result;
            }
            case DOUBLE -> {
                EscfColumnData result = copyLong(source, l -> NumericUtils.doubleToSortableLong((double) l), recycler);
                ownedSink.accept(result);
                yield result;
            }
            case HALF_FLOAT -> {
                EscfColumnData result = copyLong(source, l -> toValidatedHalfFloat((float) l), recycler);
                ownedSink.accept(result);
                yield result;
            }
        };
    }

    private static void validateLongRange(EscfColumn source, long min, long max, String typeName) {
        LongTupleCursor cursor = source.longCursor();
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            checkedRange(cursor.longValue(), min, max, typeName);
        }
    }

    private static EscfColumnData copyLong(EscfColumn source, LongUnaryOperator convert, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                builder.setLong(doc, convert.applyAsLong(cursor.longValue()));
            }
            return builder.finish(source.docCount());
        }
    }

    private static EscfColumnData fromDouble(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler
    ) {
        return switch (type) {
            case DOUBLE -> copyDoubleBits(source, recycler);
            case FLOAT -> copyDoubleAsFloat(source, NumberColumnTransform::floatToSortable, recycler);
            case BYTE -> narrowDoubleToInteger(source, Byte.MIN_VALUE, Byte.MAX_VALUE, "a byte", coerce, true, recycler);
            case SHORT -> narrowDoubleToInteger(source, Short.MIN_VALUE, Short.MAX_VALUE, "a short", coerce, true, recycler);
            case INTEGER -> narrowDoubleToInteger(source, Integer.MIN_VALUE, Integer.MAX_VALUE, "an integer", coerce, false, recycler);
            case LONG -> narrowDoubleToInteger(source, Long.MIN_VALUE, Long.MAX_VALUE, "a long", coerce, false, recycler);
            case HALF_FLOAT -> copyDoubleAsFloat(source, NumberColumnTransform::toValidatedHalfFloat, recycler);
        };
    }

    private static EscfColumnData copyDoubleBits(EscfColumn source, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                finite(Double.longBitsToDouble(cursor.longValue()));
                builder.setLong(doc, NumericUtils.sortableDoubleBits(cursor.longValue()));
            }
            return builder.finish(source.docCount());
        }
    }

    /** Converts a float into the sortable long a float-typed column stores. */
    @FunctionalInterface
    private interface FloatToLongFunction {
        long applyAsLong(float value);
    }

    /**
     * Narrows each double to the float the row path parses from the same text, then converts it. {@code (float) d} rounds the
     * value a second time, which differs from parsing the text straight to float only when {@code d} is a float midpoint; only
     * then is the row's text parsed (see {@link FloatNarrowing}). A scalar column renders the client's spelling, so the result is
     * exactly the row path's; an array element renders canonically, as array elements carry no spelling yet.
     */
    private static EscfColumnData copyDoubleAsFloat(EscfColumn source, FloatToLongFunction convert, Recycler<BytesRef> recycler) {
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            LongTupleCursor cursor = source.longCursor();
            final EscfColumnCursor spellings = source.cursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                double d = Double.longBitsToDouble(cursor.longValue());
                float f = FloatNarrowing.isFloatMidpoint(d) ? midpointAsFloat(spellings, doc) : (float) d;
                builder.setLong(doc, convert.applyAsLong(f));
            }
            return builder.finish(source.docCount());
        }
    }

    /** Parses the text of row {@code doc} straight to float, moving {@code spellings} forward to it. */
    private static float midpointAsFloat(EscfColumnCursor spellings, int doc) {
        spellings.advanceTo(doc);
        return Float.parseFloat(spellings.stringValue().string());
    }

    /**
     * The float the row path reads from the double {@code d} of the row {@code row} is on: {@code (float) d}, or for a float midpoint
     * the float parsed from the client's spelling (see {@link FloatNarrowing}).
     */
    private static float doubleAsFloat(EscfColumnCursor row, double d) {
        return FloatNarrowing.isFloatMidpoint(d) ? Float.parseFloat(row.stringValue().string()) : (float) d;
    }

    private static long floatToSortable(float f) {
        if (Float.isFinite(f) == false) {
            throw new IllegalArgumentException("[float] supports only finite values, but got [" + f + "]");
        }
        return NumericUtils.floatToSortableInt(f);
    }

    /**
     * Narrows a double to an integer type. Out-of-range always throws (coerce-independent);
     * a fractional value throws when {@code coerce=false}. See {@link #narrowedDouble} for {@code truncateFirst}.
     */
    private static EscfColumnData narrowDoubleToInteger(
        EscfColumn source,
        double min,
        double max,
        String typeName,
        boolean coerce,
        boolean truncateFirst,
        Recycler<BytesRef> recycler
    ) {
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                builder.setLong(
                    doc,
                    narrowedDouble(Double.longBitsToDouble(cursor.longValue()), min, max, typeName, coerce, truncateFirst)
                );
            }
            return builder.finish(source.docCount());
        }
    }

    private static short toValidatedHalfFloat(float f) {
        short s = HalfFloatPoint.halfFloatToSortableShort(f);
        if (Float.isFinite(HalfFloatPoint.sortableShortToHalfFloat(s)) == false) {
            throw new IllegalArgumentException("[half_float] supports only finite values, but got [" + f + "]");
        }
        return s;
    }

    /**
     * Converts a LONG, DOUBLE, STRING or UNION column row by row, leaving out each row the row path would reject. A {@code skipping} sink
     * leaves out its known documents instead, and lets any other failure through.
     */
    private static EscfColumnData convertSkippingMalformed(
        EscfColumn source,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Recycler<BytesRef> recycler,
        Long nullReplacement,
        MalformedSink malformed
    ) {
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            final long min = integerMinForType(type);
            final long max = integerMaxForType(type);
            final long[] scratch = new long[1];
            final boolean skipOnly = malformed.isSkipOnly();
            final IntArrayList known = malformed.docs();
            int nextKnown = 0;
            final EscfColumnCursor rows = source.cursor();
            while (rows.nextPresent()) {
                final int doc = rows.row();
                if (skipOnly) {
                    while (nextKnown < known.size() && known.get(nextKnown) < doc) {
                        nextKnown++;
                    }
                    if (nextKnown < known.size() && known.get(nextKnown) == doc) {
                        continue;
                    }
                }
                try {
                    convertRow(builder, rows, type, coerce, nullReplacement, min, max, scratch);
                } catch (IllegalArgumentException e) {
                    if (skipOnly) {
                        throw e;
                    }
                    // An oversized number token is a STRING here and on the fallback row path, so the two agree.
                    malformed.add(doc);
                }
            }
            return builder.finish(source.docCount());
        }
    }

    /** Converts one row of a LONG, DOUBLE, STRING or UNION column; the bulk converters apply the same rules to the whole column. */
    private static void convertRow(
        EscfColumnBuilder builder,
        EscfColumnCursor row,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        Long nullReplacement,
        long min,
        long max,
        long[] scratch
    ) {
        final int doc = row.row();
        final byte kind = row.column().kind();
        switch (kind) {
            case EscfColumnKind.LONG -> builder.setLong(doc, longToSortable(row.longValue(), type));
            case EscfColumnKind.DOUBLE -> builder.setLong(doc, doubleToSortable(row, row.doubleValue(), type, coerce));
            case EscfColumnKind.STRING -> {
                AbstractXContentParser.checkCoerceString(coerce, classForType(type));
                BytesRef value = row.binaryValue();
                if (coerce && value.length == 0) {
                    if (nullReplacement != null) {
                        builder.setLong(doc, nullReplacement);
                    }
                } else {
                    builder.setLong(doc, stringToSortableLong(value, type, min, max, scratch));
                }
            }
            case EscfColumnKind.UNION -> convertUnionRow(builder, row, type, coerce, nullReplacement, min, max, scratch);
            default -> throw new IllegalStateException("unexpected column kind [" + EscfColumnKind.name(kind) + "]");
        }
    }

    private static EscfColumnBuilder newLongBuilder(Recycler<BytesRef> recycler) {
        EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
        b.lockScalar(EscfColumnKind.LONG);
        return b;
    }

    private static EscfColumnBuilder newBytesBuilder(Recycler<BytesRef> recycler) {
        EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
        b.lockScalar(EscfColumnKind.BINARY);
        return b;
    }
}
