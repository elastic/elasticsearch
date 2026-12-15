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

import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.NumberFieldMapper.NumberType;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.escf.ColumnReads.at;

public class NumberColumnTransformTests extends ESTestCase {

    private static EscfBatch encode(String... jsonDocs) throws IOException {
        List<BytesReference> sources = java.util.Arrays.stream(jsonDocs).map(s -> (BytesReference) new BytesArray(s)).toList();
        return EscfEncoder.encode(sources, XContentType.JSON);
    }

    private static EscfColumn column(EscfBatch batch, String field) {
        for (int i = 0; i < batch.schema().leafCount(); i++) {
            if (batch.schema().getFullPath(i).equals(field)) {
                return batch.column(i);
            }
        }
        throw new AssertionError("field [" + field + "] not found in batch");
    }

    /**
     * Reads all present-row sortable-long values from an {@link EscfColumnData} (must be LONG kind)
     * via a {@link LuceneLongColumn} cursor. Absent rows are recorded as {@link Long#MIN_VALUE} as a
     * sentinel (the actual test never uses out-of-range values that would collide with this).
     */
    private static long[] readValues(EscfColumnData data, int docCount) {
        LuceneLongColumn col = LuceneLongColumn.of(data, "_test", SortedNumericDocValuesField.TYPE, LongColumn.NumericKind.LONG);
        long[] result = new long[docCount];
        java.util.Arrays.fill(result, Long.MIN_VALUE);
        LongTupleCursor cursor = col.tuples();
        for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
            result[doc] = cursor.longValue();
        }
        return result;
    }

    public void testLongToLong_noop() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 5}", "{\"f\": 100}", "{\"f\": -3}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.LONG,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 3);
            assertEquals(5L, vals[0]);
            assertEquals(100L, vals[1]);
            assertEquals(-3L, vals[2]);
        }
    }

    public void testLongToLong_sparse() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 7}", "{}", "{\"f\": 42}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.LONG,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 3);
            assertEquals(7L, vals[0]);
            assertEquals(Long.MIN_VALUE, vals[1]); // absent
            assertEquals(42L, vals[2]);
        }
    }

    public void testLongToInteger_validationOnly_inRange() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 0}", "{\"f\": 2147483647}", "{\"f\": -2147483648}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.INTEGER,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 3);
            assertEquals(0L, vals[0]);
            assertEquals((long) Integer.MAX_VALUE, vals[1]);
            assertEquals((long) Integer.MIN_VALUE, vals[2]);
        }
    }

    public void testLongToInteger_outOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 2147483648}")) {
            EscfColumn src = column(batch, "f");
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.INTEGER, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
            assertTrue(ex.getMessage().contains("2147483648"));
        }
    }

    public void testLongToShort_validationOnly_inRange() throws IOException {
        try (EscfBatch batch = encode("{\"f\": -1}", "{\"f\": 32767}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.SHORT,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 2);
            assertEquals(-1L, vals[0]);
            assertEquals(32767L, vals[1]);
        }
    }

    public void testLongToShort_outOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 32768}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.SHORT, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
        }
    }

    public void testLongToByte_validationOnly_inRange() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 0}", "{\"f\": 127}", "{\"f\": -128}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.BYTE,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 3);
            assertEquals(0L, vals[0]);
            assertEquals(127L, vals[1]);
            assertEquals(-128L, vals[2]);
        }
    }

    public void testLongToByte_outOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 300}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.BYTE, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
        }
    }

    public void testLongToFloat_conversion() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 5}", "{\"f\": -100}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.FLOAT,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 2);
            assertEquals((long) NumericUtils.floatToSortableInt(5f), vals[0]);
            assertEquals((long) NumericUtils.floatToSortableInt(-100f), vals[1]);
        }
    }

    public void testLongToDouble_conversion() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 5}", "{\"f\": -100}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.DOUBLE,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 2);
            assertEquals(NumericUtils.doubleToSortableLong(5.0), vals[0]);
            assertEquals(NumericUtils.doubleToSortableLong(-100.0), vals[1]);
        }
    }

    public void testDoubleToDouble_conversion() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1.5}", "{\"f\": -2.25}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.DOUBLE,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 2);
            assertEquals(NumericUtils.doubleToSortableLong(1.5), vals[0]);
            assertEquals(NumericUtils.doubleToSortableLong(-2.25), vals[1]);
        }
    }

    public void testDoubleToDouble_sparse() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1.5}", "{}", "{\"f\": 3.0}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.DOUBLE,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 3);
            assertEquals(NumericUtils.doubleToSortableLong(1.5), vals[0]);
            assertEquals(Long.MIN_VALUE, vals[1]); // absent
            assertEquals(NumericUtils.doubleToSortableLong(3.0), vals[2]);
        }
    }

    public void testDoubleToFloat_conversion() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1.5}", "{\"f\": -2.25}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.FLOAT,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 2);
            assertEquals((long) NumericUtils.floatToSortableInt(1.5f), vals[0]);
            assertEquals((long) NumericUtils.floatToSortableInt(-2.25f), vals[1]);
        }
    }

    /**
     * Texts on either side of the midpoint between two floats parse to the double that is the midpoint, which a cast narrows to the
     * even float. The transform narrows them to the float the row path parses from each text, as in
     * https://github.com/elastic/elasticsearch/issues/165790; the last text is the canonical rendering of the midpoint itself.
     */
    public void testDoubleToFloat_midpoint() throws IOException {
        String[] texts = { "1.0000001788139343261718749", "1.0000001788139343261718751", "1.0000001788139343" };
        String[] docs = java.util.Arrays.stream(texts).map(t -> "{\"f\": " + t + "}").toArray(String[]::new);
        try (EscfBatch batch = encode(docs)) {
            EscfColumn src = column(batch, "f");
            long[] floats = readValues(
                NumberColumnTransform.toSortableLongColumn(src, NumberType.FLOAT, false, BytesRefRecycler.NON_RECYCLING_INSTANCE),
                texts.length
            );
            long[] halfFloats = readValues(
                NumberColumnTransform.toSortableLongColumn(src, NumberType.HALF_FLOAT, false, BytesRefRecycler.NON_RECYCLING_INSTANCE),
                texts.length
            );
            for (int i = 0; i < texts.length; i++) {
                float expected = Float.parseFloat(texts[i]);
                assertEquals(texts[i], (long) NumericUtils.floatToSortableInt(expected), floats[i]);
                assertEquals(texts[i], (long) HalfFloatPoint.halfFloatToSortableShort(expected), halfFloats[i]);
            }
            assertEquals(Math.nextUp(1f), Float.parseFloat(texts[0]), 0f);
            assertEquals(Math.nextUp(Math.nextUp(1f)), Float.parseFloat(texts[1]), 0f);
        }
    }

    public void testDoubleToLong_wholeValue() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 3.0}", "{\"f\": -7.0}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.LONG,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 2);
            assertEquals(3L, vals[0]);
            assertEquals(-7L, vals[1]);
        }
    }

    public void testDoubleToLong_fractional_coerceTrue_truncates() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 3.5}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.LONG,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 1);
            assertEquals(3L, vals[0]);
        }
    }

    public void testDoubleToLong_fractional_coerceFalse_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 3.5}")) {
            EscfColumn src = column(batch, "f");
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.LONG, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
            assertTrue(ex.getMessage().contains("decimal part") || ex.getMessage().contains("3.5"));
        }
    }

    public void testDoubleToInteger_fractional_coerceFalse_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1.5}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.INTEGER, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
        }
    }

    public void testDoubleToInteger_outOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 2.0E10}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.INTEGER, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
        }
    }

    public void testDoubleToInteger_wholeValue() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 5.0}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.INTEGER,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] vals = readValues(out, 1);
            assertEquals(5L, vals[0]);
        }
    }

    public void testDoubleToByte_outOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 200.0}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.BYTE, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
        }
    }

    /**
     * For LONG-source columns, verifies that the transform's output long equals the production row-path
     * oracle {@code NumberType.toSortableLong(NumberType.parse(originalLong, false))} for each
     * combination of target type and value. This directly validates the float/double sortable-encoding
     * conversions (floatToSortableInt, doubleToSortableLong) as well as the integer no-op paths.
     */
    public void testOracleComparison_longSource() throws IOException {
        long[] values = { 0L, 1L, -1L, 127L, -128L, 32767L, -32768L, Integer.MAX_VALUE, Integer.MIN_VALUE, 1_000_000L, -1_000_000L };
        NumberType[] types = {
            NumberType.LONG,
            NumberType.BYTE,
            NumberType.SHORT,
            NumberType.INTEGER,
            NumberType.FLOAT,
            NumberType.DOUBLE,
            NumberType.HALF_FLOAT };

        for (NumberType type : types) {
            // Filter to values in range for integer types
            long[] inRange = java.util.Arrays.stream(values).filter(l -> isLongInRange(l, type)).toArray();

            String[] docs = java.util.Arrays.stream(inRange).mapToObj(l -> "{\"f\": " + l + "}").toArray(String[]::new);
            try (EscfBatch batch = encode(docs)) {
                EscfColumn src = column(batch, "f");
                EscfColumnData out = NumberColumnTransform.toSortableLongColumn(src, type, false, BytesRefRecycler.NON_RECYCLING_INSTANCE);
                long[] actual = readValues(out, inRange.length);

                for (int i = 0; i < inRange.length; i++) {
                    long l = inRange[i];
                    long expected = type.toSortableLong(type.parse(l, false));
                    assertEquals("LONG→" + type + " value=" + l + ": transform output differs from row-path oracle", expected, actual[i]);
                }
            }
        }
    }

    /**
     * For DOUBLE-source columns (decimal JSON tokens), verifies that the transform's output long equals
     * {@code NumberType.toSortableLong(NumberType.parse(originalDouble, coerce))} for each target type.
     * Covers both the no-decimal-part (coerce-independent) and the double→double bit-op cases.
     */
    public void testOracleComparison_doubleSource() throws IOException {
        double[] values = { 0.0, 1.5, -1.5, 2.25, -2.25, 1.0E10, -1.0E10, 1.0, -1.0, 127.0, -128.0 };
        NumberType[] intTypes = { NumberType.BYTE, NumberType.SHORT, NumberType.INTEGER, NumberType.LONG };

        // Integer targets: use only whole values, coerce=false
        double[] wholeValues = { 0.0, 1.0, -1.0, 127.0, -128.0 };
        for (NumberType type : intTypes) {
            double[] inRange = java.util.Arrays.stream(wholeValues).filter(d -> isDoubleInRange(d, type)).toArray();
            String[] docs = java.util.Arrays.stream(inRange).mapToObj(d -> "{\"f\": " + d + "}").toArray(String[]::new);
            try (EscfBatch batch = encode(docs)) {
                EscfColumn src = column(batch, "f");
                EscfColumnData out = NumberColumnTransform.toSortableLongColumn(src, type, false, BytesRefRecycler.NON_RECYCLING_INSTANCE);
                long[] actual = readValues(out, inRange.length);

                for (int i = 0; i < inRange.length; i++) {
                    double d = inRange[i];
                    long expected = type.toSortableLong(type.parse(d, false));
                    assertEquals("DOUBLE→" + type + " value=" + d + ": transform differs from oracle", expected, actual[i]);
                }
            }
        }

        // Float/double/half_float targets: filter to values in range for each type
        for (NumberType type : new NumberType[] { NumberType.FLOAT, NumberType.DOUBLE, NumberType.HALF_FLOAT }) {
            double[] inRange = java.util.Arrays.stream(values).filter(d -> isDoubleInRange(d, type)).toArray();
            String[] docs = java.util.Arrays.stream(inRange).mapToObj(d -> "{\"f\": " + d + "}").toArray(String[]::new);
            try (EscfBatch batch = encode(docs)) {
                EscfColumn src = column(batch, "f");
                EscfColumnData out = NumberColumnTransform.toSortableLongColumn(src, type, false, BytesRefRecycler.NON_RECYCLING_INSTANCE);
                long[] actual = readValues(out, inRange.length);

                for (int i = 0; i < inRange.length; i++) {
                    double d = inRange[i];
                    long expected = type.toSortableLong(type.parse(d, false));
                    assertEquals("DOUBLE→" + type + " value=" + d + ": transform differs from oracle", expected, actual[i]);
                }
            }
        }
    }

    /**
     * LONG-to-long is a zero-copy no-op: the returned {@link EscfColumnData} must share the source
     * column's backing {@link org.elasticsearch.common.bytes.BytesReference}.
     */
    public void testZeroCopy_longToLong() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": 2}", "{\"f\": 3}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.LONG,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            // toColumnData() wraps the same BytesReference each time; assert the backing buffer is shared.
            assertSame("LONG-to-long must reuse the source buffer (zero-copy)", src.toColumnData().data(), out.data());
        }
    }

    /**
     * LONG-to-byte/short/int with in-range values: after the range-validation scan, the result must
     * reuse the source buffer — no new column is written.
     */
    public void testZeroCopy_longToNarrowInt_inRange() throws IOException {
        for (NumberType type : new NumberType[] { NumberType.BYTE, NumberType.SHORT, NumberType.INTEGER }) {
            try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": -1}", "{\"f\": 0}")) {
                EscfColumn src = column(batch, "f");
                EscfColumnData out = NumberColumnTransform.toSortableLongColumn(src, type, false, BytesRefRecycler.NON_RECYCLING_INSTANCE);
                assertSame("LONG-to-" + type + " in-range must reuse the source buffer (zero-copy)", src.toColumnData().data(), out.data());
            }
        }
    }

    /** A double value beyond float range must throw when the field is mapped as float. */
    public void testDoubleToFloat_overflow_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1.0E300}")) {
            EscfColumn src = column(batch, "f");
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.FLOAT, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
            assertTrue("expected 'finite values' in message but got: " + ex.getMessage(), ex.getMessage().contains("finite values"));
        }
    }

    public void testDoubleToDouble_overflow_throws() throws IOException {
        for (String f : List.of("1e309", "-1e309", "[1e309]", "[1e309, 0.1]", "[0.1, -1e309]")) {
            try (EscfBatch batch = encode("{\"f\": " + f + "}")) {
                EscfColumn src = column(batch, "f");
                IllegalArgumentException ex = expectThrows(
                    IllegalArgumentException.class,
                    () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.DOUBLE, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
                );
                assertTrue(f + ": " + ex.getMessage(), ex.getMessage().contains("finite values"));
            }
        }
    }

    /**
     * For negative doubles, {@code sortableDoubleBits(rawBits)} must equal
     * {@code doubleToSortableLong(d)} (the branch-free bit-op must handle the sign-flip correctly).
     */
    public void testDoubleToDouble_negativeAndBoundaryValues() throws IOException {
        double[] values = { -0.0, -1.5, Double.MIN_VALUE, -Double.MIN_VALUE, Double.MAX_VALUE, -Double.MAX_VALUE, Math.PI, -Math.PI };
        String[] docs = java.util.Arrays.stream(values).mapToObj(d -> "{\"f\": " + d + "}").toArray(String[]::new);
        try (EscfBatch batch = encode(docs)) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.DOUBLE,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] actual = readValues(out, values.length);
            for (int i = 0; i < values.length; i++) {
                long expected = NumericUtils.doubleToSortableLong(values[i]);
                assertEquals("sortableDoubleBits for " + values[i], expected, actual[i]);
            }
        }
    }

    public void testLongToHalfFloat_conversion() throws IOException {
        // Values well within half-float range (max finite half-float is 65504)
        try (EscfBatch batch = encode("{\"f\": 0}", "{\"f\": 1}", "{\"f\": -1}", "{\"f\": 100}", "{\"f\": -32768}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.HALF_FLOAT,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] actual = readValues(out, 5);
            long[] expected = {
                HalfFloatPoint.halfFloatToSortableShort(0f),
                HalfFloatPoint.halfFloatToSortableShort(1f),
                HalfFloatPoint.halfFloatToSortableShort(-1f),
                HalfFloatPoint.halfFloatToSortableShort(100f),
                HalfFloatPoint.halfFloatToSortableShort(-32768f) };
            assertArrayEquals(expected, actual);
        }
    }

    public void testLongToHalfFloat_outOfRange_throws() throws IOException {
        // 100000 > 65504 (max representable half-float), so (float) 100000 round-trips through half-float as Infinity
        try (EscfBatch batch = encode("{\"f\": 100000}")) {
            EscfColumn src = column(batch, "f");
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.HALF_FLOAT, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
            assertTrue("expected 'finite values' in message but got: " + ex.getMessage(), ex.getMessage().contains("finite values"));
        }
    }

    public void testDoubleToHalfFloat_conversion() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 0.0}", "{\"f\": 1.5}", "{\"f\": -2.25}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.HALF_FLOAT,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[] actual = readValues(out, 3);
            long[] expected = {
                HalfFloatPoint.halfFloatToSortableShort(0f),
                HalfFloatPoint.halfFloatToSortableShort(1.5f),
                HalfFloatPoint.halfFloatToSortableShort(-2.25f) };
            assertArrayEquals(expected, actual);
        }
    }

    public void testDoubleToHalfFloat_outOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1.0E300}")) {
            EscfColumn src = column(batch, "f");
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.HALF_FLOAT, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
            assertTrue("expected 'finite values' in message but got: " + ex.getMessage(), ex.getMessage().contains("finite values"));
        }
    }

    /**
     * Reads per-doc element arrays from a LONG or ARRAY kind {@link EscfColumnData}. Elements are
     * returned in source order. Absent docs appear as {@code null}.
     */
    private static long[][] readArrayValues(EscfColumnData data, int docCount) {
        LuceneLongColumn col = LuceneLongColumn.of(data, "_test", SortedNumericDocValuesField.TYPE, LongColumn.NumericKind.LONG);
        int[] counts = new int[docCount];
        LongTupleCursor c1 = col.tuples();
        for (int doc = c1.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = c1.nextDoc()) {
            counts[doc]++;
        }
        long[][] result = new long[docCount][];
        for (int doc = 0; doc < docCount; doc++) {
            if (counts[doc] > 0) result[doc] = new long[counts[doc]];
        }
        int[] idx = new int[docCount];
        LongTupleCursor c2 = col.tuples();
        for (int doc = c2.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = c2.nextDoc()) {
            result[doc][idx[doc]++] = c2.longValue();
        }
        return result;
    }

    /** Integer-token arrays: LONG child, long target type — no-op transform per element. */
    public void testLongArray_longType() throws IOException {
        try (EscfBatch batch = encode("{\"f\":[1,2,3]}", "{}", "{\"f\":[-9223372036854775808,9223372036854775807]}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.LONG,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[][] vals = readArrayValues(out, 3);
            assertArrayEquals(new long[] { 1L, 2L, 3L }, vals[0]);
            assertNull(vals[1]);
            assertArrayEquals(new long[] { Long.MIN_VALUE, Long.MAX_VALUE }, vals[2]);
        }
    }

    /** Integer-token array with float target: each element goes through {@code floatToSortableInt}. */
    public void testLongArray_floatType() throws IOException {
        try (EscfBatch batch = encode("{\"f\":[5,10,-3]}", "{}", "{\"f\":[0]}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.FLOAT,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[][] vals = readArrayValues(out, 3);
            assertArrayEquals(
                new long[] {
                    NumericUtils.floatToSortableInt(5f),
                    NumericUtils.floatToSortableInt(10f),
                    NumericUtils.floatToSortableInt(-3f) },
                vals[0]
            );
            assertNull(vals[1]);
            assertArrayEquals(new long[] { NumericUtils.floatToSortableInt(0f) }, vals[2]);
        }
    }

    /** Decimal-token arrays: DOUBLE child, double target type — sortableDoubleBits per element. */
    public void testDoubleArray_doubleType() throws IOException {
        try (EscfBatch batch = encode("{\"f\":[1.5,2.25,-3.5]}", "{}", "{\"f\":[0.75]}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.DOUBLE,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[][] vals = readArrayValues(out, 3);
            assertArrayEquals(
                new long[] {
                    NumericUtils.doubleToSortableLong(1.5),
                    NumericUtils.doubleToSortableLong(2.25),
                    NumericUtils.doubleToSortableLong(-3.5) },
                vals[0]
            );
            assertNull(vals[1]);
            assertArrayEquals(new long[] { NumericUtils.doubleToSortableLong(0.75) }, vals[2]);
        }
    }

    /** Decimal-token array with float target: double cast to float, then {@code floatToSortableInt}. */
    public void testDoubleArray_floatType() throws IOException {
        try (EscfBatch batch = encode("{\"f\":[1.5,-2.25]}", "{\"f\":[0.5,2.5]}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
                src,
                NumberType.FLOAT,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            );
            long[][] vals = readArrayValues(out, 2);
            assertArrayEquals(new long[] { NumericUtils.floatToSortableInt(1.5f), NumericUtils.floatToSortableInt(-2.25f) }, vals[0]);
            assertArrayEquals(new long[] { NumericUtils.floatToSortableInt(0.5f), NumericUtils.floatToSortableInt(2.5f) }, vals[1]);
        }
    }

    /** An out-of-range element inside an array throws the same as the scalar path. */
    public void testLongArray_outOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\":[-128,0,128]}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.BYTE, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
        }
    }

    // =================== STRING column tests ===================

    /**
     * Builds a scalar STRING {@link EscfColumnData} where each non-null entry in {@code values}
     * becomes a present row and each null entry becomes an absent row. The string bytes are stored
     * verbatim as UTF-8.
     */
    private static EscfColumnData stringColumnData(String... values) {
        EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, BytesRefRecycler.NON_RECYCLING_INSTANCE);
        b.lockScalar(EscfColumnKind.STRING);
        for (int i = 0; i < values.length; i++) {
            if (values[i] != null) {
                b.setString(i, new BytesRef(values[i]));
            }
        }
        return b.finish(values.length);
    }

    /**
     * Builds an ARRAY-of-STRING {@link EscfColumnData}. Each non-null entry in {@code rows} is an
     * array of strings (possibly empty); null entries are absent rows.
     */
    private static EscfColumnData stringArrayColumnData(String[]... rows) {
        EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, BytesRefRecycler.NON_RECYCLING_INSTANCE);
        for (int doc = 0; doc < rows.length; doc++) {
            if (rows[doc] != null) {
                b.beginArray(doc);
                for (String s : rows[doc]) {
                    b.appendString(new BytesRef(s));
                }
                b.endArray();
            }
        }
        return b.finish(rows.length);
    }

    /** Happy path: integer strings parse to the expected sortable-long for each integer type. */
    public void testStringToLong_integerTypes_happyPath() {
        NumberType[] intTypes = { NumberType.LONG, NumberType.INTEGER, NumberType.SHORT, NumberType.BYTE };
        long[] values = { 0L, 1L, -1L, 42L, 127L, -128L };
        for (NumberType type : intTypes) {
            long[] inRange = java.util.Arrays.stream(values).filter(v -> isLongInRange(v, type)).toArray();
            String[] strs = java.util.Arrays.stream(inRange).mapToObj(Long::toString).toArray(String[]::new);
            EscfColumnData src = stringColumnData(strs);
            EscfColumn col = EscfColumn.from(src);
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(col, type, true, BytesRefRecycler.NON_RECYCLING_INSTANCE);
            long[] actual = readValues(out, inRange.length);
            for (int i = 0; i < inRange.length; i++) {
                assertEquals(type + " string \"" + strs[i] + "\"", inRange[i], actual[i]);
            }
        }
    }

    /** Absent rows in a STRING column propagate to the output as absent rows. */
    public void testStringToLong_absentRows() {
        EscfColumnData src = stringColumnData("10", null, "30");
        EscfColumn col = EscfColumn.from(src);
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            col,
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[] vals = readValues(out, 3);
        assertEquals(10L, vals[0]);
        assertEquals(Long.MIN_VALUE, vals[1]); // absent sentinel
        assertEquals(30L, vals[2]);
    }

    /**
     * ASCII fast-path equivalence: strings that look like plain integers (fast path) and strings
     * that require the fallback (scientific notation, decimal) must produce the same result for LONG.
     */
    public void testStringToLong_fastPathAndFallbackEquivalent() {
        // "1000" → fast path; "1e3" → fallback; both should equal 1000L
        EscfColumnData fast = stringColumnData("1000");
        EscfColumnData slow = stringColumnData("1e3");
        long fastVal = readValues(
            NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(fast),
                NumberType.LONG,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            ),
            1
        )[0];
        long slowVal = readValues(
            NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(slow),
                NumberType.LONG,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            ),
            1
        )[0];
        assertEquals("fast-path and fallback must agree for \"1000\" vs \"1e3\"", fastVal, slowVal);
    }

    /** LONG string: decimal with coerce=true truncates (matches AbstractXContentParser.toLong). */
    public void testStringToLong_decimal_coerceTrue_truncates() {
        EscfColumnData src = stringColumnData("1.9");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        assertEquals(1L, readValues(out, 1)[0]);
    }

    /** LONG string: large BigDecimal values truncate toward zero when coerce=true. */
    public void testStringToLong_bigDecimal_coerceTrue_truncates() {
        EscfColumnData src = stringColumnData("1234567890123456789.9", "-1234567890123456789.9");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[] vals = readValues(out, 2);
        assertEquals(1234567890123456789L, vals[0]);
        assertEquals(-1234567890123456789L, vals[1]);
    }

    /** INTEGER string: BigDecimal values truncate when coerce=true, matching parser.intValue. */
    public void testStringToInteger_bigDecimal_coerceTrue_truncates() {
        EscfColumnData src = stringColumnData("123.9", "-123.9");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.INTEGER,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[] vals = readValues(out, 2);
        assertEquals(123L, vals[0]);
        assertEquals(-123L, vals[1]);
    }

    public void testStringToLong_bigIntegerOutOfRange_throws() {
        EscfColumnData src = stringColumnData("9223372036854775808");
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.LONG,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            )
        );
        assertTrue("expected out-of-range message but got: " + ex.getMessage(), ex.getMessage().contains("out of range for a long"));
    }

    public void testStringToInteger_bigIntegerOutOfRange_throws() {
        EscfColumnData src = stringColumnData("2147483648");
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.INTEGER,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            )
        );
        assertTrue("expected out-of-range message but got: " + ex.getMessage(), ex.getMessage().contains("out of range for an integer"));
    }

    /** Empty strings with coerce=true and no null_value become absent values. */
    public void testStringToLong_emptyString_coerceTrue_becomesAbsent() {
        EscfColumnData src = stringColumnData("10", "", "30");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[] vals = readValues(out, 3);
        assertEquals(10L, vals[0]);
        assertEquals(Long.MIN_VALUE, vals[1]);
        assertEquals(30L, vals[2]);
    }

    /**
     * Empty strings with coerce=true use the mapper null_value when one is configured, whether or not the caller
     * records an offsets sidecar: the null value is an ordinary output value, so there is no dropped slot to reject.
     */
    public void testStringToLong_emptyString_coerceTrue_usesNullValue() {
        EscfColumnData src = stringColumnData("10", "", "30");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE,
            99L,
            randomBoolean()
        );
        long[] vals = readValues(out, 3);
        assertEquals(10L, vals[0]);
        assertEquals(99L, vals[1]);
        assertEquals(30L, vals[2]);
    }

    /**
     * A scalar empty string with coerce=true and no null_value becomes absent even when the caller records an offsets sidecar: it is a
     * bare null, for which the row path records no offsets slot. An empty array element still throws; see
     * {@link #testStringArray_emptyString_rejectDroppedValues_throws}.
     */
    public void testStringToLongEmptyStringWithOffsetsBecomesAbsent() {
        long first = randomLongBetween(Long.MIN_VALUE + 1, Long.MAX_VALUE);
        long last = randomLongBetween(Long.MIN_VALUE + 1, Long.MAX_VALUE);
        EscfColumnData src = stringColumnData(Long.toString(first), "", Long.toString(last));
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE,
            null,
            true
        );
        long[] vals = readValues(out, 3);
        assertEquals(first, vals[0]);
        assertEquals(Long.MIN_VALUE, vals[1]);
        assertEquals(last, vals[2]);
    }

    public void testStringToLong_emptyString_coerceFalse_throws() {
        EscfColumnData src = stringColumnData("");
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.LONG,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            )
        );
        assertTrue("expected coerce message but got: " + ex.getMessage(), ex.getMessage().contains("Long value passed as String"));
    }

    /** LONG string: decimal with coerce=false throws "has a decimal part". */
    public void testStringToLong_decimal_coerceFalse_throws() {
        EscfColumnData src = stringColumnData("1.9");
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.LONG,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            )
        );
        assertTrue("expected coerce message but got: " + ex.getMessage(), ex.getMessage().contains("Long value passed as String"));
    }

    /** Any string with coerce=false throws "X value passed as String" (where X is the type name). */
    public void testStringToAny_coerceFalse_throws() {
        NumberType[] types = NumberType.values();
        for (NumberType type : types) {
            EscfColumnData src = stringColumnData("42");
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(EscfColumn.from(src), type, false, BytesRefRecycler.NON_RECYCLING_INSTANCE)
            );
            assertTrue(
                type + ": expected 'value passed as String' in message but got: " + ex.getMessage(),
                ex.getMessage().contains("value passed as String")
            );
        }
    }

    /**
     * BYTE uses Integer as the coerce-check class (mirrors {@code parser.intValue} in the row path),
     * so the rejection message must say "Integer value passed as String".
     */
    public void testStringToByte_coerceFalse_throwsIntegerMessage() {
        EscfColumnData src = stringColumnData("5");
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.BYTE,
                false,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            )
        );
        assertTrue("expected 'Integer value passed as String' but got: " + ex.getMessage(), ex.getMessage().contains("Integer"));
    }

    /** Out-of-range string for BYTE throws. */
    public void testStringToByte_outOfRange_throws() {
        EscfColumnData src = stringColumnData("128");
        expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.BYTE,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            )
        );
    }

    /** Out-of-range string for SHORT throws. */
    public void testStringToShort_outOfRange_throws() {
        EscfColumnData src = stringColumnData("70000");
        expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.SHORT,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE
            )
        );
    }

    /** Float string produces the sortable-int encoding matching the row-path oracle. */
    public void testStringToFloat_happyPath() {
        EscfColumnData src = stringColumnData("1.5", "-2.25");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.FLOAT,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[] vals = readValues(out, 2);
        assertEquals((long) NumericUtils.floatToSortableInt(1.5f), vals[0]);
        assertEquals((long) NumericUtils.floatToSortableInt(-2.25f), vals[1]);
    }

    /** Double string produces the sortable-long encoding. */
    public void testStringToDouble_happyPath() {
        EscfColumnData src = stringColumnData("1.5", "-2.25", "0.0");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.DOUBLE,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[] vals = readValues(out, 3);
        assertEquals(NumericUtils.doubleToSortableLong(1.5), vals[0]);
        assertEquals(NumericUtils.doubleToSortableLong(-2.25), vals[1]);
        assertEquals(NumericUtils.doubleToSortableLong(0.0), vals[2]);
    }

    /** Non-finite float strings throw for FLOAT. */
    public void testStringToFloat_nonFinite_throws() {
        for (String nonFinite : new String[] { "Infinity", "-Infinity", "NaN" }) {
            EscfColumnData src = stringColumnData(nonFinite);
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(
                    EscfColumn.from(src),
                    NumberType.FLOAT,
                    true,
                    BytesRefRecycler.NON_RECYCLING_INSTANCE
                )
            );
            assertTrue("expected 'finite values' in message but got: " + ex.getMessage(), ex.getMessage().contains("finite values"));
        }
    }

    /** Non-finite double strings throw for DOUBLE. */
    public void testStringToDouble_nonFinite_throws() {
        for (String nonFinite : new String[] { "Infinity", "-Infinity", "NaN" }) {
            EscfColumnData src = stringColumnData(nonFinite);
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(
                    EscfColumn.from(src),
                    NumberType.DOUBLE,
                    true,
                    BytesRefRecycler.NON_RECYCLING_INSTANCE
                )
            );
            assertTrue(
                "DOUBLE \"" + nonFinite + "\": expected 'finite values' in message but got: " + ex.getMessage(),
                ex.getMessage().contains("finite values")
            );
        }
    }

    /** Non-finite half_float strings throw for HALF_FLOAT. */
    public void testStringToHalfFloat_nonFinite_throws() {
        for (String nonFinite : new String[] { "Infinity", "-Infinity", "NaN" }) {
            EscfColumnData src = stringColumnData(nonFinite);
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(
                    EscfColumn.from(src),
                    NumberType.HALF_FLOAT,
                    true,
                    BytesRefRecycler.NON_RECYCLING_INSTANCE
                )
            );
            assertTrue(
                "HALF_FLOAT \"" + nonFinite + "\": expected 'finite values' in message but got: " + ex.getMessage(),
                ex.getMessage().contains("finite values")
            );
        }
    }

    /**
     * ARRAY-of-STRING: elements are parsed to the correct sortable-long per-element. Absent docs
     * produce null in the output. Element-order and row offsets are preserved.
     */
    public void testStringArray_longType() {
        EscfColumnData src = stringArrayColumnData(new String[] { "1", "2", "3" }, null, new String[] { "-100", "42" });
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[][] vals = readArrayValues(out, 3);
        assertArrayEquals(new long[] { 1L, 2L, 3L }, vals[0]);
        assertNull(vals[1]);
        assertArrayEquals(new long[] { -100L, 42L }, vals[2]);
    }

    /** ARRAY-of-STRING for a float type: each element is parsed and encoded via floatToSortableInt. */
    public void testStringArray_floatType() {
        EscfColumnData src = stringArrayColumnData(new String[] { "1.5", "-2.25" }, new String[] { "0.5" });
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.FLOAT,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[][] vals = readArrayValues(out, 2);
        assertArrayEquals(new long[] { NumericUtils.floatToSortableInt(1.5f), NumericUtils.floatToSortableInt(-2.25f) }, vals[0]);
        assertArrayEquals(new long[] { NumericUtils.floatToSortableInt(0.5f) }, vals[1]);
    }

    /** ARRAY-of-STRING: empty elements are dropped when coerce=true and no null_value is configured. */
    public void testStringArray_emptyString_coerceTrue_compactsOffsets() {
        EscfColumnData src = stringArrayColumnData(new String[] { "1", "", "3" }, new String[] { "", "" }, new String[] { "4" });
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[][] vals = readArrayValues(out, 3);
        assertArrayEquals(new long[] { 1L, 3L }, vals[0]);
        assertNull(vals[1]);
        assertArrayEquals(new long[] { 4L }, vals[2]);
    }

    /**
     * ARRAY-of-STRING: empty elements use null_value when configured, whether or not the caller records an offsets
     * sidecar, since each empty element still produces an output value.
     */
    public void testStringArray_emptyString_coerceTrue_usesNullValue() {
        EscfColumnData src = stringArrayColumnData(new String[] { "1", "", "3" }, new String[] { "" });
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE,
            99L,
            randomBoolean()
        );
        long[][] vals = readArrayValues(out, 2);
        assertArrayEquals(new long[] { 1L, 99L, 3L }, vals[0]);
        assertArrayEquals(new long[] { 99L }, vals[1]);
    }

    /** ARRAY-of-STRING: an empty element with no null_value throws when the caller records an offsets sidecar. */
    public void testStringArray_emptyString_rejectDroppedValues_throws() {
        EscfColumnData src = stringArrayColumnData(new String[] { "1", "2" }, new String[] { "", "3" });
        UnsupportedOperationException ex = expectThrows(
            UnsupportedOperationException.class,
            () -> NumberColumnTransform.toSortableLongColumn(
                EscfColumn.from(src),
                NumberType.LONG,
                true,
                BytesRefRecycler.NON_RECYCLING_INSTANCE,
                null,
                true
            )
        );
        assertTrue("expected offsets message but got: " + ex.getMessage(), ex.getMessage().contains("records a null offsets slot"));
    }

    /** ARRAY-of-STRING: BigDecimal elements truncate per element when coerce=true. */
    public void testStringArray_bigDecimal_coerceTrue_truncates() {
        EscfColumnData src = stringArrayColumnData(new String[] { "1.9", "-2.9" });
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(
            EscfColumn.from(src),
            NumberType.LONG,
            true,
            BytesRefRecycler.NON_RECYCLING_INSTANCE
        );
        long[][] vals = readArrayValues(out, 1);
        assertArrayEquals(new long[] { 1L, -2L }, vals[0]);
    }

    private static boolean isLongInRange(long l, NumberType type) {
        return switch (type) {
            case BYTE -> l >= Byte.MIN_VALUE && l <= Byte.MAX_VALUE;
            case SHORT -> l >= Short.MIN_VALUE && l <= Short.MAX_VALUE;
            case INTEGER -> l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE;
            case LONG, FLOAT, DOUBLE -> true;
            // Half-float max finite value is 65504; use round-trip check for exactness
            case HALF_FLOAT -> Float.isFinite(HalfFloatPoint.sortableShortToHalfFloat(HalfFloatPoint.halfFloatToSortableShort((float) l)));
        };
    }

    private static boolean isDoubleInRange(double d, NumberType type) {
        return switch (type) {
            case BYTE -> d >= Byte.MIN_VALUE && d <= Byte.MAX_VALUE;
            case SHORT -> d >= Short.MIN_VALUE && d <= Short.MAX_VALUE;
            case INTEGER -> d >= Integer.MIN_VALUE && d <= Integer.MAX_VALUE;
            case LONG -> d >= Long.MIN_VALUE && d <= Long.MAX_VALUE;
            case FLOAT, DOUBLE -> true;
            case HALF_FLOAT -> Float.isFinite(HalfFloatPoint.sortableShortToHalfFloat(HalfFloatPoint.halfFloatToSortableShort((float) d)));
        };
    }

    public void testLeakFree_longToFloat() throws Exception {
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfBatch batch = encode("{\"f\": 5}", "{\"f\": -100}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(src, NumberType.FLOAT, false, recycler);
            out.close();
        }
        MockPageCacheRecycler.ensureAllPagesAreReleased();
    }

    public void testLeakFree_doubleToDouble() throws Exception {
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfBatch batch = encode("{\"f\": 1.5}", "{\"f\": -2.25}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(src, NumberType.DOUBLE, false, recycler);
            out.close();
        }
        MockPageCacheRecycler.ensureAllPagesAreReleased();
    }

    public void testLeakFree_longToHalfFloat() throws Exception {
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfBatch batch = encode("{\"f\": 0}", "{\"f\": 1}", "{\"f\": -1}")) {
            EscfColumn src = column(batch, "f");
            EscfColumnData out = NumberColumnTransform.toSortableLongColumn(src, NumberType.HALF_FLOAT, false, recycler);
            out.close();
        }
        MockPageCacheRecycler.ensureAllPagesAreReleased();
    }

    public void testLeakFree_exceptionPath_midBatch() throws Exception {
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfBatch batch = encode("{\"f\": 1.0}", "{\"f\": 1.0E300}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.FLOAT, false, recycler)
            );
        }
        MockPageCacheRecycler.ensureAllPagesAreReleased();
    }

    public void testLeakFree_stringToLong() throws Exception {
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        EscfColumnData src = stringColumnData("10", "20", "30");
        EscfColumnData out = NumberColumnTransform.toSortableLongColumn(EscfColumn.from(src), NumberType.LONG, true, recycler);
        out.close();
        MockPageCacheRecycler.ensureAllPagesAreReleased();
    }

    public void testLeakFree_stringExceptionPath_midBatch() throws Exception {
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        // "100" is valid; Long.MAX_VALUE + 1 overflows and throws mid-processing.
        EscfColumnData src = stringColumnData("100", "9223372036854775808");
        expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(EscfColumn.from(src), NumberType.LONG, true, recycler)
        );
        MockPageCacheRecycler.ensureAllPagesAreReleased();
    }

    private static EscfColumnData fromUnion(EscfBatch batch, NumberType type, boolean coerce, Long nullValue) {
        EscfColumn src = column(batch, "f");
        assertEquals(EscfColumnKind.UNION, src.kind());
        return NumberColumnTransform.toSortableLongColumn(src, type, coerce, BytesRefRecycler.NON_RECYCLING_INSTANCE, nullValue, false);
    }

    public void testUnion_longAndDouble_toFloat() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 0}", "{\"f\": 2.5}", "{}", "{\"f\": -3}", "{\"f\": 0.15600073}")) {
            long[] vals = readValues(fromUnion(batch, NumberType.FLOAT, false, null), 5);
            assertEquals(NumericUtils.floatToSortableInt(0f), vals[0]);
            assertEquals(NumericUtils.floatToSortableInt(2.5f), vals[1]);
            assertEquals(Long.MIN_VALUE, vals[2]);
            assertEquals(NumericUtils.floatToSortableInt(-3f), vals[3]);
            assertEquals(NumericUtils.floatToSortableInt(0.15600073f), vals[4]);
        }
    }

    public void testUnion_longAndDouble_toDouble() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 7}", "{\"f\": 2.5}")) {
            long[] vals = readValues(fromUnion(batch, NumberType.DOUBLE, false, null), 2);
            assertEquals(NumericUtils.doubleToSortableLong(7d), vals[0]);
            assertEquals(NumericUtils.doubleToSortableLong(2.5d), vals[1]);
        }
    }

    public void testUnion_longAndDouble_toHalfFloat() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 7}", "{\"f\": 2.5}")) {
            long[] vals = readValues(fromUnion(batch, NumberType.HALF_FLOAT, false, null), 2);
            assertEquals(HalfFloatPoint.halfFloatToSortableShort(7f), vals[0]);
            assertEquals(HalfFloatPoint.halfFloatToSortableShort(2.5f), vals[1]);
        }
    }

    public void testUnion_longAndDouble_toLong() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 7}", "{\"f\": 2.0}", "{\"f\": 2.9}")) {
            long[] vals = readValues(fromUnion(batch, NumberType.LONG, true, null), 3);
            assertEquals(7L, vals[0]);
            assertEquals(2L, vals[1]);
            assertEquals(2L, vals[2]);
        }
    }

    public void testUnion_fractionalDouble_coerceFalse_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 7}", "{\"f\": 2.5}")) {
            expectThrows(IllegalArgumentException.class, () -> fromUnion(batch, NumberType.INTEGER, false, null));
        }
    }

    public void testUnion_longOutOfRange_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1.5}", "{\"f\": 300}")) {
            expectThrows(IllegalArgumentException.class, () -> fromUnion(batch, NumberType.BYTE, true, null));
        }
    }

    public void testUnion_null_withoutNullValue_isAbsent() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": null}", "{\"f\": 2.5}")) {
            long[] vals = readValues(fromUnion(batch, NumberType.DOUBLE, false, null), 3);
            assertEquals(NumericUtils.doubleToSortableLong(1d), vals[0]);
            assertEquals(Long.MIN_VALUE, vals[1]);
            assertEquals(NumericUtils.doubleToSortableLong(2.5d), vals[2]);
        }
    }

    public void testUnion_null_withNullValue_usesNullValue() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": null}", "{\"f\": 2.5}")) {
            long nullValue = NumericUtils.doubleToSortableLong(-1d);
            long[] vals = readValues(fromUnion(batch, NumberType.DOUBLE, false, nullValue), 3);
            assertEquals(nullValue, vals[1]);
        }
    }

    public void testUnion_stringAndLong_coerceTrue() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": \"20\"}", "{\"f\": \"\"}", "{\"f\": \"3.5\"}")) {
            long[] vals = readValues(fromUnion(batch, NumberType.LONG, true, null), 4);
            assertEquals(1L, vals[0]);
            assertEquals(20L, vals[1]);
            assertEquals(Long.MIN_VALUE, vals[2]);
            assertEquals(3L, vals[3]);
        }
    }

    public void testUnion_string_coerceFalse_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": \"20\"}")) {
            expectThrows(IllegalArgumentException.class, () -> fromUnion(batch, NumberType.LONG, false, null));
        }
    }

    public void testUnion_unsupportedRowTypes_throw() throws IOException {
        // An empty object is the only object that stays in "f"; a non-empty one is flattened into separate "f.a" columns.
        for (String other : new String[] { "true", "false", "{}", "[1, 2]", "[1, \"x\"]" }) {
            try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": " + other + "}")) {
                // fromUnion asserts that the column is a UNION, so that no case is skipped silently.
                expectThrows(UnsupportedOperationException.class, () -> fromUnion(batch, NumberType.LONG, true, null));
            }
        }
    }

    public void testUnion_emptyString_withNullValue_usesNullValue() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": \"\"}", "{\"f\": 2.5}")) {
            long[] vals = readValues(fromUnion(batch, NumberType.DOUBLE, true, NumericUtils.doubleToSortableLong(-1d)), 3);
            assertEquals(NumericUtils.doubleToSortableLong(-1d), vals[1]);
        }
    }

    /** A union column with raw FLOAT rows, which the encoders do not produce for scalars, next to LONG rows. */
    private static EscfColumn longAndFloatUnion(float floatValue) {
        try (EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE)) {
            builder.hintUnion();
            builder.addLong(3);
            byte[] payload = new byte[Float.BYTES];
            ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN).putFloat(floatValue);
            builder.addRawUnionRow(SourceValueType.FLOAT, new BytesRef(payload));
            return EscfColumn.from(builder.finish(2));
        }
    }

    public void testUnion_floatRows() {
        final float value = 0.1f;
        final EscfColumn source = longAndFloatUnion(value);
        assertEquals(SourceValueType.FLOAT, at(source, 1).typeByte());
        final BytesRefRecycler recycler = BytesRefRecycler.NON_RECYCLING_INSTANCE;

        long[] floats = readValues(NumberColumnTransform.toSortableLongColumn(source, NumberType.FLOAT, false, recycler), 2);
        assertEquals(NumericUtils.floatToSortableInt(3f), floats[0]);
        assertEquals(NumericUtils.floatToSortableInt(value), floats[1]);

        long[] halfFloats = readValues(NumberColumnTransform.toSortableLongColumn(source, NumberType.HALF_FLOAT, false, recycler), 2);
        assertEquals(HalfFloatPoint.halfFloatToSortableShort(value), halfFloats[1]);

        // A double field gets the widened float, as the row path parses it, not the decimal literal.
        long[] doubles = readValues(NumberColumnTransform.toSortableLongColumn(source, NumberType.DOUBLE, false, recycler), 2);
        assertEquals(NumericUtils.doubleToSortableLong((double) value), doubles[1]);

        long[] longs = readValues(NumberColumnTransform.toSortableLongColumn(longAndFloatUnion(2.5f), NumberType.LONG, true, recycler), 2);
        assertEquals(2L, longs[1]);
        expectThrows(
            IllegalArgumentException.class,
            () -> NumberColumnTransform.toSortableLongColumn(longAndFloatUnion(2.5f), NumberType.INTEGER, false, recycler)
        );
    }

    public void testUnion_nonFiniteFloatRows_throw() {
        final BytesRefRecycler recycler = BytesRefRecycler.NON_RECYCLING_INSTANCE;
        for (float nonFinite : new float[] { Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY }) {
            for (NumberType type : NumberType.values()) {
                final boolean integral = type != NumberType.FLOAT && type != NumberType.DOUBLE && type != NumberType.HALF_FLOAT;
                if (integral && Float.isNaN(nonFinite)) {
                    // The row path reads a numeric NaN as 0 for an integral type when coercing, so it is not rejected here either.
                    try (
                        EscfColumnData data = NumberColumnTransform.toSortableLongColumn(longAndFloatUnion(nonFinite), type, true, recycler)
                    ) {
                        assertNotNull(nonFinite + " into " + type, data);
                    }
                    continue;
                }
                expectThrows(
                    IllegalArgumentException.class,
                    nonFinite + " into " + type,
                    () -> NumberColumnTransform.toSortableLongColumn(longAndFloatUnion(nonFinite), type, true, recycler)
                );
            }
        }
    }

    public void testUnion_doubleMidpoint_throws() throws IOException {
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": 1.0000001788139343}")) {
            expectThrows(UnsupportedOperationException.class, () -> fromUnion(batch, NumberType.FLOAT, false, null));
            // double and long are exact, so the midpoint only matters for the float types.
            long[] vals = readValues(fromUnion(batch, NumberType.DOUBLE, false, null), 2);
            assertEquals(NumericUtils.doubleToSortableLong(1.0000001788139343d), vals[1]);
        }
    }

    public void testLeakFree_unionException_midBatch() throws Exception {
        BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (EscfBatch batch = encode("{\"f\": 1}", "{\"f\": 2.5}", "{\"f\": true}")) {
            EscfColumn src = column(batch, "f");
            expectThrows(
                UnsupportedOperationException.class,
                () -> NumberColumnTransform.toSortableLongColumn(src, NumberType.DOUBLE, false, recycler)
            );
        }
        MockPageCacheRecycler.ensureAllPagesAreReleased();
    }

    /** What the conversion made of column {@code f}: its values, {@code Long.MIN_VALUE} where absent, and the malformed documents. */
    private record Converted(long[] values, int[] malformed) {}

    private static Converted convert(NumberType type, boolean coerce, String... docs) throws IOException {
        try (EscfBatch batch = encode(docs)) {
            return convert(column(batch, "f"), type, coerce, new MalformedSink());
        }
    }

    private static Converted convert(EscfColumn source, NumberType type, boolean coerce, MalformedSink sink) {
        List<EscfColumnData> owned = new ArrayList<>();
        try {
            EscfColumnData data = NumberColumnTransform.toSortableLongColumn(
                source,
                type,
                coerce,
                BytesRefRecycler.NON_RECYCLING_INSTANCE,
                null,
                false,
                owned::add,
                sink
            );
            return new Converted(readValues(data, source.docCount()), sink.docs().toArray());
        } finally {
            Releasables.close(owned);
        }
    }

    private static String[] docs(String... values) {
        return Arrays.stream(values).map(v -> v == null ? "{}" : "{\"f\":" + v + "}").toArray(String[]::new);
    }

    private static final long ABSENT = Long.MIN_VALUE;

    public void testSkipping_long() throws IOException {
        Converted byteColumn = convert(NumberType.BYTE, true, docs("1", "300", "-129", "5", null));
        assertArrayEquals(new int[] { 1, 2 }, byteColumn.malformed());
        assertArrayEquals(new long[] { 1, ABSENT, ABSENT, 5, ABSENT }, byteColumn.values());

        assertArrayEquals(new int[] {}, convert(NumberType.LONG, true, docs("1", "300")).malformed());

        Converted halfFloat = convert(NumberType.HALF_FLOAT, true, docs("1", "70000"));
        assertArrayEquals(new int[] { 1 }, halfFloat.malformed());
        assertEquals(HalfFloatPoint.halfFloatToSortableShort(1f), halfFloat.values()[0]);
        assertEquals(ABSENT, halfFloat.values()[1]);
    }

    public void testSkipping_double() throws IOException {
        Converted strict = convert(NumberType.INTEGER, false, docs("1.0", "1.5", "1e30"));
        assertArrayEquals(new int[] { 1, 2 }, strict.malformed());
        assertArrayEquals(new long[] { 1, ABSENT, ABSENT }, strict.values());

        Converted coerced = convert(NumberType.INTEGER, true, docs("1.0", "1.5", "1e30"));
        assertArrayEquals(new int[] { 2 }, coerced.malformed());
        assertArrayEquals(new long[] { 1, 1, ABSENT }, coerced.values());

        assertArrayEquals(new int[] { 1 }, convert(NumberType.FLOAT, true, docs("1.5", "1e50")).malformed());
        assertArrayEquals(new int[] { 1 }, convert(NumberType.HALF_FLOAT, true, docs("1.5", "70000.5")).malformed());
        assertArrayEquals(new int[] {}, convert(NumberType.DOUBLE, true, docs("1.5", "1e300")).malformed());
    }

    /** The row path reads a byte or a short through an int, so it cuts the fraction before it checks the range. */
    public void testSkipping_doubleTruncatesBeforeByteAndShortRange() throws IOException {
        Converted bytes = convert(NumberType.BYTE, true, docs("127.5", "-128.9", "128.0", "-129.0"));
        assertArrayEquals(new int[] { 2, 3 }, bytes.malformed());
        assertEquals(127, bytes.values()[0]);
        assertEquals(-128, bytes.values()[1]);

        Converted shorts = convert(NumberType.SHORT, true, docs("32767.5", "-32768.5", "32768.0"));
        assertArrayEquals(new int[] { 2 }, shorts.malformed());
        assertEquals(32767, shorts.values()[0]);
        assertEquals(-32768, shorts.values()[1]);

        // an integer is judged as the double it is, as the row path does
        assertArrayEquals(new int[] { 1 }, convert(NumberType.INTEGER, true, docs("2147483647.0", "2147483647.5")).malformed());
        assertArrayEquals(new int[] { 0 }, convert(NumberType.BYTE, false, docs("127.5", "127.0")).malformed());
    }

    /** A float midpoint is converted from the spelling the client wrote, so it is not malformed. */
    public void testSkipping_floatMidpoint() throws IOException {
        String[] texts = { "1.0000001788139343261718749", "1.0000001788139343261718751" };
        Converted converted = convert(NumberType.FLOAT, true, docs(texts));
        assertArrayEquals(new int[] {}, converted.malformed());
        for (int i = 0; i < texts.length; i++) {
            assertEquals(texts[i], (long) NumericUtils.floatToSortableInt(Float.parseFloat(texts[i])), converted.values()[i]);
        }
    }

    public void testSkipping_string() throws IOException {
        Converted converted = convert(NumberType.LONG, true, docs("\"1\"", "\"abc\"", "\"\"", "\"3\""));
        assertArrayEquals(new int[] { 1 }, converted.malformed());
        assertArrayEquals(new long[] { 1, ABSENT, ABSENT, 3 }, converted.values());

        // the row path reads "NaN" for a byte as 0
        Converted nan = convert(NumberType.BYTE, true, docs("\"1\"", "\"NaN\"", "\"300\""));
        assertArrayEquals(new int[] { 2 }, nan.malformed());
        assertArrayEquals(new long[] { 1, 0, ABSENT }, nan.values());

        assertArrayEquals(new int[] { 1 }, convert(NumberType.FLOAT, true, docs("\"1.5\"", "\"NaN\"")).malformed());

        // checkCoerceString rejects each string, the empty one included
        Converted strict = convert(NumberType.LONG, false, docs("\"1\"", "\"x\"", "\"\""));
        assertArrayEquals(new int[] { 0, 1, 2 }, strict.malformed());
        assertArrayEquals(new long[] { ABSENT, ABSENT, ABSENT }, strict.values());
    }

    /**
     * An oversized number token is a string in the column, as on the fallback row path, so it is malformed where a quoted string
     * that does not parse is: for an integer type, and for any type with {@code coerce=false}.
     */
    public void testSkipping_oversizedNumberToken() throws IOException {
        for (NumberType type : new NumberType[] { NumberType.BYTE, NumberType.LONG }) {
            assertArrayEquals(new int[] { 0 }, convert(type, true, docs("9223372036854775808", "\"1\"")).malformed());
        }
        assertArrayEquals(new int[] { 0, 1 }, convert(NumberType.DOUBLE, false, docs("9223372036854775808", "\"1\"")).malformed());
        assertArrayEquals(new int[] { 1 }, convert(NumberType.BYTE, true, docs("\"1\"", "\"300\"")).malformed());
    }

    /** A UNION column is converted row by row, and each row that the row path rejects is reported and left out. */
    public void testSkipping_union() throws IOException {
        Converted longs = convert(NumberType.LONG, true, docs("1", "\"x\"", "2.5", "\"7\"", "1e30", null));
        assertArrayEquals(new int[] { 1, 4 }, longs.malformed());
        assertArrayEquals(new long[] { 1, ABSENT, 2, 7, ABSENT, ABSENT }, longs.values());

        Converted bytes = convert(NumberType.BYTE, true, docs("1", "300", "\"300\"", "\"y\"", "1.5"));
        assertArrayEquals(new int[] { 1, 2, 3 }, bytes.malformed());
        assertArrayEquals(new long[] { 1, ABSENT, ABSENT, ABSENT, 1 }, bytes.values());

        Converted halfFloats = convert(NumberType.HALF_FLOAT, true, docs("1.5", "70000.5", "\"N/A\"", "3"));
        assertArrayEquals(new int[] { 1, 2 }, halfFloats.malformed());
    }

    /** With {@code coerce=false} every string of a UNION is malformed, not only the first one. */
    public void testSkipping_unionCoerceFalse() throws IOException {
        Converted converted = convert(NumberType.LONG, false, docs("1", "\"7\"", "\"x\"", "2.5"));
        assertArrayEquals(new int[] { 1, 2, 3 }, converted.malformed());
        assertArrayEquals(new long[] { 1, ABSENT, ABSENT, ABSENT }, converted.values());
    }

    /** A known malformed document of a UNION is left out by a {@code skipping} sink, as for the other kinds. */
    public void testSkipping_unionKnownDocs() throws IOException {
        try (EscfBatch batch = encode(docs("1.5", "\"x\"", "70000.5"))) {
            EscfColumn source = column(batch, "f");
            assertEquals(EscfColumnKind.UNION, source.kind());
            Converted half = convert(source, NumberType.HALF_FLOAT, true, new MalformedSink());
            assertArrayEquals(new int[] { 1, 2 }, half.malformed());

            MalformedSink known = MalformedSink.skipping(IntArrayList.from(1, 2));
            Converted floats = convert(source, NumberType.FLOAT, true, known);
            assertArrayEquals(new long[] { NumericUtils.floatToSortableInt(1.5f), ABSENT, ABSENT }, floats.values());
        }
    }

    /** A UNION row that the row path records differently is not malformed: it sends the batch to the row path. */
    public void testSkipping_unionUnsupportedRowFallsBack() throws IOException {
        expectThrows(UnsupportedOperationException.class, () -> convert(NumberType.LONG, true, docs("1", "true", "\"x\"")));
    }

    /** A column left without values converts, even under {@code coerce=false}, which rejects every string it holds. */
    public void testSkipping_allMalformed() throws IOException {
        for (boolean coerce : new boolean[] { true, false }) {
            Converted converted = convert(NumberType.LONG, coerce, docs("\"a\"", "\"b\""));
            assertArrayEquals(new int[] { 0, 1 }, converted.malformed());
            assertArrayEquals(new long[] { ABSENT, ABSENT }, converted.values());
        }
        try (EscfBatch batch = encode(docs("\"1\""))) {
            expectThrows(
                IllegalArgumentException.class,
                () -> NumberColumnTransform.toSortableLongColumn(
                    column(batch, "f"),
                    NumberType.LONG,
                    false,
                    BytesRefRecycler.NON_RECYCLING_INSTANCE
                )
            );
        }
    }

    /** A second conversion of the same field, for another type, leaves out the documents the first one found, and no others. */
    public void testSkipping_knownDocs() throws IOException {
        try (EscfBatch batch = encode(docs("1.5", "70000.5", "2.5"))) {
            EscfColumn source = column(batch, "f");
            Converted half = convert(source, NumberType.HALF_FLOAT, true, new MalformedSink());
            assertArrayEquals(new int[] { 1 }, half.malformed());

            // a float accepts 70000.5, but the half_float conversion left it out
            MalformedSink known = MalformedSink.skipping(IntArrayList.from(1));
            Converted floats = convert(source, NumberType.FLOAT, true, known);
            assertArrayEquals(
                new long[] { NumericUtils.floatToSortableInt(1.5f), ABSENT, NumericUtils.floatToSortableInt(2.5f) },
                floats.values()
            );
            assertArrayEquals(new int[] { 1 }, known.docs().toArray());
        }
        try (EscfBatch batch = encode(docs("\"1\"", "\"abc\""))) {
            expectThrows(
                IllegalArgumentException.class,
                () -> convert(column(batch, "f"), NumberType.LONG, true, MalformedSink.skipping(new IntArrayList()))
            );
        }
    }

    /**
     * JSON cannot say NaN, but other formats, and {@code 1e400}, can; the converters reject a non-finite double. The exception is a NaN
     * for an integral type, which the row path reads as 0 when coercing, as Jackson's int and long casts do.
     */
    public void testSkipping_nonFinite() {
        for (double bad : new double[] { Double.NaN, Double.POSITIVE_INFINITY }) {
            for (NumberType type : new NumberType[] { NumberType.DOUBLE, NumberType.INTEGER, NumberType.LONG }) {
                final boolean readAsZero = Double.isNaN(bad) && type != NumberType.DOUBLE;
                try (
                    EscfColumnBuilder builder = new EscfColumnBuilder(
                        EscfColumnBuilder.CollisionPolicy.MERGE,
                        BytesRefRecycler.NON_RECYCLING_INSTANCE
                    )
                ) {
                    builder.lockScalar(EscfColumnKind.DOUBLE);
                    builder.setDouble(0, bad);
                    try (EscfColumnData data = builder.finish(1)) {
                        EscfColumn column = EscfColumn.from(data);
                        if (readAsZero) {
                            Converted coerced = convert(column, type, true, new MalformedSink());
                            assertArrayEquals(bad + " " + type, new int[0], coerced.malformed());
                            assertArrayEquals(bad + " " + type, new long[] { 0L }, coerced.values());
                            assertArrayEquals(
                                bad + " " + type + " without coerce",
                                new int[] { 0 },
                                convert(column, type, false, new MalformedSink()).malformed()
                            );
                            continue;
                        }
                        expectThrows(
                            IllegalArgumentException.class,
                            bad + " " + type,
                            () -> NumberColumnTransform.toSortableLongColumn(column, type, true, BytesRefRecycler.NON_RECYCLING_INSTANCE)
                        );
                        assertArrayEquals(bad + " " + type, new int[] { 0 }, convert(column, type, true, new MalformedSink()).malformed());
                    }
                }
            }
        }
    }

    /**
     * Skipping is the bulk conversion applied to each document alone: a document is left out exactly when converting it alone throws,
     * and every other document gets the value it would get alone.
     */
    public void testSkipping_matchesBulkConversionOfEachDocument() throws IOException {
        final String[] longs = { "0", "1", "-1", "127", "128", "-129", "32767", "32768", "2147483648", "9223372036854775807" };
        final String[] doubles = { "1.5", "2.0", "127.5", "-128.9", "32767.5", "1e30", "1e50", "1e-50", "70000.5", "65504.0", "0.1" };
        final String[] strings = { "\"1\"", "\"-5\"", "\"300\"", "\"abc\"", "\"\"", "\"1.5\"", "\"NaN\"", "\"1e5\"", "\"12345678901\"" };
        for (int iteration = 0; iteration < 30; iteration++) {
            final NumberType type = randomFrom(NumberType.values());
            final boolean coerce = randomBoolean();
            final String[] pool = randomFrom(longs, doubles, strings);
            final String[] values = new String[between(1, 12)];
            for (int i = 0; i < values.length; i++) {
                values[i] = rarely() ? null : randomFrom(pool);
            }
            values[between(0, values.length - 1)] = randomFrom(pool);
            final String description = type + " coerce=" + coerce + " " + Arrays.toString(values);
            final Converted converted = convert(type, coerce, docs(values));
            final Set<Integer> malformed = new HashSet<>();
            for (int doc : converted.malformed()) {
                malformed.add(doc);
            }
            for (int doc = 0; doc < values.length; doc++) {
                if (values[doc] == null) {
                    assertEquals(description, ABSENT, converted.values()[doc]);
                    continue;
                }
                try (EscfBatch alone = encode(docs(values[doc]))) {
                    final EscfColumn column = column(alone, "f");
                    List<EscfColumnData> owned = new ArrayList<>();
                    try {
                        long[] value = readValues(
                            NumberColumnTransform.toSortableLongColumn(
                                column,
                                type,
                                coerce,
                                BytesRefRecycler.NON_RECYCLING_INSTANCE,
                                null,
                                false,
                                owned::add
                            ),
                            1
                        );
                        assertFalse(description + " doc " + doc, malformed.contains(doc));
                        assertEquals(description + " doc " + doc, value[0], converted.values()[doc]);
                    } catch (IllegalArgumentException e) {
                        assertTrue(description + " doc " + doc, malformed.contains(doc));
                        assertEquals(description + " doc " + doc, ABSENT, converted.values()[doc]);
                    } finally {
                        Releasables.close(owned);
                    }
                }
            }
        }
    }
}
