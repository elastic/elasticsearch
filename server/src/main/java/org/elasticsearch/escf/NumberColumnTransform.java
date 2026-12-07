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
import org.elasticsearch.xcontent.XContentString;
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

    /**
     * @param rejectDroppedValues whether to throw rather than let an array element produce no output value. The
     *     row path records such a slot in the offsets sidecar as a null ordinal, which {@link ColumnarOffsetsBuilder}
     *     does not emit. Callers that record a sidecar pass {@code true} to fall the chunk back to the row path instead.
     */
    public static EscfColumnData toSortableLongColumn(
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
                // A scalar "" is a bare null, which records no offsets slot (see MultiValuedBinaryDocValuesField#keepsNullSlot).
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
     * reject or record differently (booleans, objects, arrays, a double that needs its original spelling) throw so that the
     * batch falls back to the row path.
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
            boolean coerceChecked = false;
            PresentDocIterator present = source.presentDocs();
            for (int doc = present.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = present.nextDoc()) {
                final byte rowType = source.typeByteForPresent(doc);
                switch (rowType) {
                    case SourceValueType.LONG -> builder.setLong(doc, longToSortable(source.getLongValue(doc), type));
                    case SourceValueType.INT -> builder.setLong(doc, longToSortable(source.getIntValue(doc), type));
                    case SourceValueType.DOUBLE -> builder.setLong(doc, doubleToSortable(source.getDoubleValue(doc), type, coerce));
                    // The row path widens a float to a double, as the implicit conversion does here.
                    case SourceValueType.FLOAT -> builder.setLong(doc, doubleToSortable(source.getFloatValue(doc), type, coerce));
                    case SourceValueType.STRING -> {
                        if (coerceChecked == false) {
                            AbstractXContentParser.checkCoerceString(coerce, classForType(type));
                            coerceChecked = true;
                        }
                        BytesRef value = source.getBinaryValue(doc);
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
                        SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY, SourceValueType.ABSENT ->
                        throw new UnsupportedOperationException(
                            "toSortableLongColumn: UNION row type [" + SourceValueType.name(rowType) + "] is not supported for a number"
                        );
                    default -> throw new IllegalStateException("unexpected union value type [" + SourceValueType.name(rowType) + "]");
                }
            }
            return builder.finish(source.docCount());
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
     * The sortable long for one double value, as {@link #fromDouble} computes it for a whole column. A union row carries no
     * spelling, so a float midpoint, which the row path parses from the client's text, is left to the row path.
     */
    private static long doubleToSortable(double d, NumberFieldMapper.NumberType type, boolean coerce) {
        return switch (type) {
            case DOUBLE -> NumericUtils.doubleToSortableLong(finite(d));
            case FLOAT -> floatToSortable(narrowToFloat(d));
            case HALF_FLOAT -> toValidatedHalfFloat(narrowToFloat(d));
            case BYTE -> narrowedDouble(d, Byte.MIN_VALUE, Byte.MAX_VALUE, "a byte", coerce);
            case SHORT -> narrowedDouble(d, Short.MIN_VALUE, Short.MAX_VALUE, "a short", coerce);
            case INTEGER -> narrowedDouble(d, Integer.MIN_VALUE, Integer.MAX_VALUE, "an integer", coerce);
            case LONG -> narrowedDouble(d, Long.MIN_VALUE, Long.MAX_VALUE, "a long", coerce);
        };
    }

    private static float narrowToFloat(double d) {
        if (FloatNarrowing.isFloatMidpoint(d)) {
            throw new UnsupportedOperationException("toSortableLongColumn: a UNION double [" + d + "] needs its original spelling");
        }
        return (float) d;
    }

    /** A union row can hold a non-finite double that JSON cannot; the row path rejects it, so reject it to fall back to it. */
    private static double finite(double d) {
        if (Double.isFinite(d) == false) {
            throw new IllegalArgumentException("[double] supports only finite values, but got [" + d + "]");
        }
        return d;
    }

    private static long narrowedDouble(double d, double min, double max, String typeName, boolean coerce) {
        if (fitsRange(d, min, max) == false) {
            throw new IllegalArgumentException("Value [" + d + "] is out of range for " + typeName);
        }
        if (coerce == false && d % 1 != 0) {
            throw new IllegalArgumentException("Value [" + d + "] has a decimal part");
        }
        return (long) d;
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
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            // retainValues=false: each value is parsed inside the loop body, before the cursor advances.
            ObjectTupleCursor<BytesRef> cursor = source.bytesRefCursor(false);
            final long min = integerMinForType(type);
            final long max = integerMaxForType(type);
            final long[] scratch = new long[1];
            boolean coerceChecked = false;
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                // Checked on the first string, so a column left without values (all malformed) does not throw.
                if (coerceChecked == false) {
                    AbstractXContentParser.checkCoerceString(coerce, classForType(type));
                    coerceChecked = true;
                }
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
            long l = cursor.longValue();
            if (l < min || l > max) {
                throw new IllegalArgumentException("Value [" + l + "] is out of range for " + typeName);
            }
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
            case BYTE -> narrowDoubleToInteger(source, Byte.MIN_VALUE, Byte.MAX_VALUE, "a byte", coerce, recycler);
            case SHORT -> narrowDoubleToInteger(source, Short.MIN_VALUE, Short.MAX_VALUE, "a short", coerce, recycler);
            case INTEGER -> narrowDoubleToInteger(source, Integer.MIN_VALUE, Integer.MAX_VALUE, "an integer", coerce, recycler);
            case LONG -> narrowDoubleToInteger(source, Long.MIN_VALUE, Long.MAX_VALUE, "a long", coerce, recycler);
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
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                double d = Double.longBitsToDouble(cursor.longValue());
                builder.setLong(doc, convert.applyAsLong(doubleAsFloat(source, doc, d)));
            }
            return builder.finish(source.docCount());
        }
    }

    /**
     * The float the row path reads from the double {@code d} of {@code doc}, a scalar of a DOUBLE column: {@code (float) d}, or the
     * float parsed from the client's spelling when {@code d} is a float midpoint (see {@link FloatNarrowing}). Used both to convert
     * a value and to store a malformed one for synthetic source, so that the two agree.
     */
    public static float doubleAsFloat(EscfColumn source, int doc, double d) {
        return FloatNarrowing.isFloatMidpoint(d) ? Float.parseFloat(source.getStringValue(doc).string()) : (float) d;
    }

    private static long floatToSortable(float f) {
        if (Float.isFinite(f) == false) {
            throw new IllegalArgumentException("[float] supports only finite values, but got [" + f + "]");
        }
        return NumericUtils.floatToSortableInt(f);
    }

    /**
     * Narrows a double to an integer type. Out-of-range always throws (coerce-independent);
     * a fractional value throws when {@code coerce=false}.
     */
    private static EscfColumnData narrowDoubleToInteger(
        EscfColumn source,
        double min,
        double max,
        String typeName,
        boolean coerce,
        Recycler<BytesRef> recycler
    ) {
        try (EscfColumnBuilder builder = newLongBuilder(recycler)) {
            LongTupleCursor cursor = source.longCursor();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                builder.setLong(doc, narrowedDouble(Double.longBitsToDouble(cursor.longValue()), min, max, typeName, coerce));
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
     * Finds the documents of a LONG, DOUBLE or STRING column whose value the row path would reject, so that a field with
     * {@code ignore_malformed} can skip them. Each value is judged as {@link #toSortableLongColumn} converts it, and a
     * value it would reject is malformed. With {@code coerce=false} every quoted string is malformed, as the row path rejects
     * each one. An empty string under {@code coerce=true} is a null, not a malformed value.
     * <p>
     * The encoder stores a number token too large for a long or a double ({@code BIG_INTEGER}, {@code BIG_DECIMAL}) as a
     * STRING, so the column cannot tell it from the quoted string of the same digits. The row path accepts the token where it
     * rejects the string, and keeps its numeric type for synthetic source. A malformed string that reads as such a number is
     * therefore not decided here.
     *
     * @return the malformed documents in ascending order, empty if there are none; or {@code null} when a malformed value
     *         may be an unquoted number, which only the row path can tell from a quoted string
     */
    @Nullable
    public static IntArrayList findMalformedDocs(EscfColumn source, NumberFieldMapper.NumberType type, boolean coerce) {
        final IntArrayList malformed = new IntArrayList();
        switch (source.kind()) {
            case EscfColumnKind.LONG -> {
                LongTupleCursor cursor = source.longCursor();
                for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                    if (isValidLong(cursor.longValue(), type) == false) {
                        malformed.add(doc);
                    }
                }
            }
            case EscfColumnKind.DOUBLE -> {
                LongTupleCursor cursor = source.longCursor();
                for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                    if (isValidDouble(source, doc, Double.longBitsToDouble(cursor.longValue()), type, coerce) == false) {
                        malformed.add(doc);
                    }
                }
            }
            case EscfColumnKind.STRING -> {
                ObjectTupleCursor<BytesRef> cursor = source.bytesRefCursor(false);
                final long min = integerMinForType(type);
                final long max = integerMaxForType(type);
                final long[] scratch = new long[1];
                for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                    BytesRef value = cursor.value();
                    if (isValidString(value, type, coerce, min, max, scratch)) {
                        continue;
                    }
                    if (mayBeUnquotedBigNumber(value)) {
                        return null;
                    }
                    malformed.add(doc);
                }
            }
            default -> throw new UnsupportedOperationException(
                "findMalformedDocs: unsupported ESCF column kind [" + EscfColumnKind.name(source.kind()) + "]"
            );
        }
        return malformed;
    }

    /** Whether {@link #longToSortable} accepts {@code l}, without the cost of an exception. */
    private static boolean isValidLong(long l, NumberFieldMapper.NumberType type) {
        return switch (type) {
            case LONG, FLOAT, DOUBLE -> true;
            case BYTE -> l >= Byte.MIN_VALUE && l <= Byte.MAX_VALUE;
            case SHORT -> l >= Short.MIN_VALUE && l <= Short.MAX_VALUE;
            case INTEGER -> l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE;
            case HALF_FLOAT -> isValidHalfFloat((float) l);
        };
    }

    /**
     * Whether the bulk conversion for {@code type} ({@link #copyDoubleBits}, {@link #copyDoubleAsFloat} or
     * {@link #narrowDoubleToInteger}) accepts the double {@code d} of {@code doc}.
     */
    private static boolean isValidDouble(EscfColumn source, int doc, double d, NumberFieldMapper.NumberType type, boolean coerce) {
        return switch (type) {
            case DOUBLE -> Double.isFinite(d);
            case FLOAT -> Float.isFinite(doubleAsFloat(source, doc, d));
            case HALF_FLOAT -> isValidHalfFloat(doubleAsFloat(source, doc, d));
            case BYTE -> isNarrowable(d, Byte.MIN_VALUE, Byte.MAX_VALUE, coerce);
            case SHORT -> isNarrowable(d, Short.MIN_VALUE, Short.MAX_VALUE, coerce);
            case INTEGER -> isNarrowable(d, Integer.MIN_VALUE, Integer.MAX_VALUE, coerce);
            case LONG -> isNarrowable(d, Long.MIN_VALUE, Long.MAX_VALUE, coerce);
        };
    }

    private static boolean isNarrowable(double d, double min, double max, boolean coerce) {
        return fitsRange(d, min, max) && (coerce || d % 1 == 0);
    }

    /** False for NaN. */
    private static boolean fitsRange(double d, double min, double max) {
        return d >= min && d <= max;
    }

    private static boolean isValidHalfFloat(float f) {
        return Float.isFinite(HalfFloatPoint.sortableShortToHalfFloat(HalfFloatPoint.halfFloatToSortableShort(f)));
    }

    /**
     * Whether {@link #fromString} accepts {@code ref} for {@code type}. Only a string that may be valid is parsed, and a
     * parse that throws is the slow, rare case.
     */
    private static boolean isValidString(
        BytesRef ref,
        NumberFieldMapper.NumberType type,
        boolean coerce,
        long min,
        long max,
        long[] scratch
    ) {
        if (ref.length == 0) {
            // An empty string is a null under coerce=true, and rejected otherwise.
            return coerce;
        }
        if (coerce == false) {
            // AbstractXContentParser.checkCoerceString rejects every string when coerce is off.
            return false;
        }
        if (hasAsciiDigit(ref) == false) {
            // "NaN" and "Infinity" parse, but no type accepts a non-finite value.
            return false;
        }
        // Integer types take the ASCII fast path first, as fromString does; the rest parse below.
        final boolean integral = switch (type) {
            case BYTE, SHORT, INTEGER, LONG -> true;
            case FLOAT, HALF_FLOAT, DOUBLE -> false;
        };
        if (integral && tryParseAsciiLong(ref, min, max, scratch)) {
            return true;
        }
        try {
            stringToSortableLong(ref, type, min, max, scratch);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean hasAsciiDigit(BytesRef ref) {
        for (int i = ref.offset, end = ref.offset + ref.length; i < end; i++) {
            if (ref.bytes[i] >= '0' && ref.bytes[i] <= '9') {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code ref} reads as a JSON number other than an integer that fits a long: the spelling a number token too large
     * for its type has. An integer that fits a long never reaches a STRING column as a number token.
     */
    private static boolean mayBeUnquotedBigNumber(BytesRef ref) {
        final byte[] b = ref.bytes;
        int i = ref.offset;
        final int end = ref.offset + ref.length;
        if (i < end && b[i] == '-') {
            i++;
        }
        int digits = 0;
        while (i < end && b[i] >= '0' && b[i] <= '9') {
            i++;
            digits++;
        }
        if (digits == 0) {
            return false;
        }
        boolean integral = true;
        if (i < end && b[i] == '.') {
            integral = false;
            i++;
            int fraction = 0;
            while (i < end && b[i] >= '0' && b[i] <= '9') {
                i++;
                fraction++;
            }
            if (fraction == 0) {
                return false;
            }
        }
        if (i < end && (b[i] == 'e' || b[i] == 'E')) {
            integral = false;
            i++;
            if (i < end && (b[i] == '+' || b[i] == '-')) {
                i++;
            }
            int exponent = 0;
            while (i < end && b[i] >= '0' && b[i] <= '9') {
                i++;
                exponent++;
            }
            if (exponent == 0) {
                return false;
            }
        }
        if (i != end) {
            return false;
        }
        return integral == false || tryParseAsciiLong(ref, Long.MIN_VALUE, Long.MAX_VALUE, new long[1]) == false;
    }

    /**
     * Copies a LONG, DOUBLE or STRING column without the given documents, which are left absent.
     *
     * @param skip documents to leave out, in ascending order, as {@link #findMalformedDocs} returns them
     * @return a new column that the caller must release
     */
    public static EscfColumnData withoutDocs(EscfColumn source, IntArrayList skip, Recycler<BytesRef> recycler) {
        final byte kind = source.kind();
        EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
        try {
            builder.lockScalar(kind);
            int next = 0;
            switch (kind) {
                case EscfColumnKind.LONG, EscfColumnKind.DOUBLE -> {
                    LongTupleCursor cursor = source.longCursor();
                    for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                        while (next < skip.size() && skip.get(next) < doc) {
                            next++;
                        }
                        if (next < skip.size() && skip.get(next) == doc) {
                            continue;
                        }
                        if (kind == EscfColumnKind.LONG) {
                            builder.setLong(doc, cursor.longValue());
                        } else {
                            // Keep a stored spelling: a float field narrows a float midpoint from it. Without one, the
                            // canonical rendering is the spelling, which the format does not store.
                            BytesRef spelling = ((EscfDoubleColumn) source).lexicalForm(doc);
                            builder.setDouble(
                                doc,
                                Double.longBitsToDouble(cursor.longValue()),
                                spelling == null ? null : new XContentString.UTF8Bytes(spelling.bytes, spelling.offset, spelling.length)
                            );
                        }
                    }
                }
                case EscfColumnKind.STRING -> {
                    ObjectTupleCursor<BytesRef> cursor = source.bytesRefCursor(false);
                    for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                        while (next < skip.size() && skip.get(next) < doc) {
                            next++;
                        }
                        if (next < skip.size() && skip.get(next) == doc) {
                            continue;
                        }
                        builder.setString(doc, cursor.value());
                    }
                }
                default -> throw new UnsupportedOperationException(
                    "withoutDocs: unsupported ESCF column kind [" + EscfColumnKind.name(kind) + "]"
                );
            }
            return builder.finish(source.docCount());
        } finally {
            builder.close();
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
