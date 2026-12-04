/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.compute.data.BasicBlockTests.assertFilter;
import static org.elasticsearch.compute.data.BasicBlockTests.assertKeepMask;
import static org.elasticsearch.compute.data.BasicBlockTests.assertLookup;
import static org.elasticsearch.compute.data.BasicBlockTests.assertSlice;
import static org.elasticsearch.compute.data.BasicBlockTests.positions;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;

/**
 * Tests for the vectors that keep {@code int} and {@code long} elements in a narrower {@code byte[]}, {@code short[]}
 * or {@code int[]}. Each one is checked against the same values held by the plain {@link IntArrayVector} or
 * {@link LongArrayVector}, since the contract is that only the storage class differs. The breaker checks come from
 * {@link SerializationTestCase}, which asserts that no memory is left accounted after every test.
 */
public class NarrowArrayVectorTests extends SerializationTestCase {

    private static final byte[] BYTE_BOUNDS = { Byte.MIN_VALUE, -1, 0, 1, Byte.MAX_VALUE };
    private static final short[] SHORT_BOUNDS = { Short.MIN_VALUE, Byte.MIN_VALUE - 1, -1, 0, 1, Byte.MAX_VALUE + 1, Short.MAX_VALUE };
    private static final int[] INT_BOUNDS = { Integer.MIN_VALUE, Short.MIN_VALUE - 1, -1, 0, 1, Short.MAX_VALUE + 1, Integer.MAX_VALUE };

    public void testIntByte() throws IOException {
        byte[] values = randomBytes();
        assertIntVector(widenToInt(values), blockFactory.newIntArrayVector(values, values.length), IntByteArrayVector.class);
    }

    public void testIntByteBounds() throws IOException {
        assertIntVector(widenToInt(BYTE_BOUNDS), blockFactory.newIntArrayVector(BYTE_BOUNDS, BYTE_BOUNDS.length), IntByteArrayVector.class);
    }

    public void testIntShort() throws IOException {
        short[] values = randomShorts();
        assertIntVector(widenToInt(values), blockFactory.newIntArrayVector(values, values.length), IntShortArrayVector.class);
    }

    public void testIntShortBounds() throws IOException {
        assertIntVector(
            widenToInt(SHORT_BOUNDS),
            blockFactory.newIntArrayVector(SHORT_BOUNDS, SHORT_BOUNDS.length),
            IntShortArrayVector.class
        );
    }

    public void testLongByte() throws IOException {
        byte[] values = randomBytes();
        assertLongVector(widenToLong(values), blockFactory.newLongArrayVector(values, values.length), LongByteArrayVector.class);
    }

    public void testLongByteBounds() throws IOException {
        assertLongVector(
            widenToLong(BYTE_BOUNDS),
            blockFactory.newLongArrayVector(BYTE_BOUNDS, BYTE_BOUNDS.length),
            LongByteArrayVector.class
        );
    }

    public void testLongShort() throws IOException {
        short[] values = randomShorts();
        assertLongVector(widenToLong(values), blockFactory.newLongArrayVector(values, values.length), LongShortArrayVector.class);
    }

    public void testLongShortBounds() throws IOException {
        assertLongVector(
            widenToLong(SHORT_BOUNDS),
            blockFactory.newLongArrayVector(SHORT_BOUNDS, SHORT_BOUNDS.length),
            LongShortArrayVector.class
        );
    }

    public void testLongInt() throws IOException {
        int[] values = randomIntValues();
        assertLongVector(widenToLong(values), blockFactory.newLongArrayVector(values, values.length), LongIntArrayVector.class);
    }

    public void testLongIntBounds() throws IOException {
        assertLongVector(widenToLong(INT_BOUNDS), blockFactory.newLongArrayVector(INT_BOUNDS, INT_BOUNDS.length), LongIntArrayVector.class);
    }

    /**
     * The sum of the largest possible values must not overflow, which is why {@code sum()} needs no overflow check.
     */
    public void testSumOfExtremes() {
        int positions = 10_000;
        int[] ints = new int[positions];
        Arrays.fill(ints, Integer.MIN_VALUE);
        try (LongIntArrayVector vector = (LongIntArrayVector) blockFactory.newLongArrayVector(ints, positions)) {
            assertThat(vector.sum(), equalTo((long) Integer.MIN_VALUE * positions));
        }
        Arrays.fill(ints, Integer.MAX_VALUE);
        try (LongIntArrayVector vector = (LongIntArrayVector) blockFactory.newLongArrayVector(ints, positions)) {
            assertThat(vector.sum(), equalTo((long) Integer.MAX_VALUE * positions));
        }
    }

    /**
     * Only the first {@code positionCount} entries are visible, even when the backing array is longer.
     */
    public void testBackingArrayLongerThanPositionCount() {
        byte[] values = { 1, 2, 3, 100, 100 };
        try (IntByteArrayVector vector = (IntByteArrayVector) blockFactory.newIntArrayVector(values, 3)) {
            assertThat(vector.getPositionCount(), equalTo(3));
            assertThat(vector.sum(), equalTo(6L));
            assertThat(vector.min(), equalTo(1));
            assertThat(vector.max(), equalTo(3));
            try (IntVector plain = blockFactory.newIntArrayVector(new int[] { 1, 2, 3 }, 3)) {
                assertThat(vector, equalTo(plain));
                // The copies only hold the visible values, and account for an array of exactly that length.
                try (IntVector copy = vector.deepCopy(blockFactory)) {
                    assertThat(copy, instanceOf(IntByteArrayVector.class));
                    assertThat(copy, equalTo(plain));
                    assertThat(copy.ramBytesUsed(), equalTo(IntByteArrayVector.ramBytesEstimated(new byte[3])));
                }
                try (IntVector sliced = vector.slice(1, 3)) {
                    assertThat(sliced, instanceOf(IntByteArrayVector.class));
                    assertThat(valuesOf(sliced), equalTo(new int[] { 2, 3 }));
                    assertThat(sliced.ramBytesUsed(), equalTo(IntByteArrayVector.ramBytesEstimated(new byte[2])));
                }
                try (IntVector filtered = vector.filter(false, new int[] { 2, 0 })) {
                    assertThat(filtered, instanceOf(IntByteArrayVector.class));
                    assertThat(valuesOf(filtered), equalTo(new int[] { 3, 1 }));
                }
            }
        }
    }

    /**
     * When the breaker trips while {@code filter}, a partial {@code slice} or {@code deepCopy} reserve or account for the
     * narrow array, nothing stays accounted. The two limits trip it at the reservation and, with room for the
     * reservation, when the finished vector is accounted for.
     */
    public void testCopiesGiveBackTheBreakerWhenItTrips() {
        int positions = 1024;
        long sourceBytes = IntByteArrayVector.ramBytesEstimated(new byte[positions]);
        for (long extra : new long[] { positions / 2, positions + 1 }) {
            BigArrays limitedArrays = new MockBigArrays(
                PageCacheRecycler.NON_RECYCLING_INSTANCE,
                ByteSizeValue.ofBytes(sourceBytes + extra)
            ).withCircuitBreaking();
            BlockFactory limited = BlockFactory.builder(limitedArrays).build();
            try (IntVector vector = limited.newIntArrayVector(new byte[positions], positions)) {
                long before = limited.breaker().getUsed();
                expectThrows(CircuitBreakingException.class, () -> vector.deepCopy(limited));
                assertThat(limited.breaker().getUsed(), equalTo(before));
                expectThrows(CircuitBreakingException.class, () -> vector.slice(1, positions));
                assertThat(limited.breaker().getUsed(), equalTo(before));
                expectThrows(CircuitBreakingException.class, () -> vector.filter(false, new int[positions]));
                assertThat(limited.breaker().getUsed(), equalTo(before));
            }
            assertThat(limited.breaker().getUsed(), equalTo(0L));
        }
    }

    /**
     * Narrow vectors travel between nodes inside pages, so check them through {@link Page} and typed blocks and not
     * only through {@code Vector#writeTo}. The reader gets plain blocks with the same values.
     */
    public void testPageRoundTrip() throws IOException {
        int positions = randomIntBetween(1, 1000);
        byte[] bytes = new byte[positions];
        random().nextBytes(bytes);
        short[] shorts = new short[positions];
        int[] ints = new int[positions];
        for (int i = 0; i < positions; i++) {
            shorts[i] = (short) randomIntBetween(Short.MIN_VALUE, Short.MAX_VALUE);
            ints[i] = randomInt();
        }
        Page page = new Page(
            blockFactory.newIntArrayVector(bytes, positions).asBlock(),
            blockFactory.newIntArrayVector(shorts, positions).asBlock(),
            blockFactory.newLongArrayVector(bytes, positions).asBlock(),
            blockFactory.newLongArrayVector(shorts, positions).asBlock(),
            blockFactory.newLongArrayVector(ints, positions).asBlock()
        );
        Page copy = null;
        try {
            copy = serializeDeserializePage(page);
            assertThat(copy.getBlockCount(), equalTo(page.getBlockCount()));
            for (int b = 0; b < page.getBlockCount(); b++) {
                assertThat(copy.getBlock(b), equalTo(page.getBlock(b)));
            }
            assertThat(copy.getBlock(0), instanceOf(IntBlock.class));
            assertThat(copy.getBlock(4), instanceOf(LongBlock.class));
        } finally {
            page.releaseBlocks();
            if (copy != null) {
                copy.releaseBlocks();
            }
        }
    }

    /**
     * A single position is the case where the reader returns a constant vector, so run it deterministically for every
     * narrow class and not only when the random length happens to be one.
     */
    public void testSinglePosition() throws IOException {
        assertIntVector(new int[] { -7 }, blockFactory.newIntArrayVector(new byte[] { -7 }, 1), IntByteArrayVector.class);
        assertIntVector(new int[] { 300 }, blockFactory.newIntArrayVector(new short[] { 300 }, 1), IntShortArrayVector.class);
        assertLongVector(new long[] { -7 }, blockFactory.newLongArrayVector(new byte[] { -7 }, 1), LongByteArrayVector.class);
        assertLongVector(new long[] { 300 }, blockFactory.newLongArrayVector(new short[] { 300 }, 1), LongShortArrayVector.class);
        assertLongVector(new long[] { 70_000 }, blockFactory.newLongArrayVector(new int[] { 70_000 }, 1), LongIntArrayVector.class);
    }

    /**
     * {@code filter} and a partial {@code slice} copy into an array of the same width, so the result is the same narrow
     * class and not a plain full-width vector. They also keep the breaker balanced, which {@link SerializationTestCase}
     * asserts once the test is over.
     */
    public void testFilterAndSliceKeepNarrowWidth() {
        assertKeepsWidth(blockFactory.newIntArrayVector(new byte[] { -128, -1, 0, 1, 127 }, 5), IntByteArrayVector.class);
        assertKeepsWidth(blockFactory.newIntArrayVector(new short[] { -32768, -129, 0, 128, 32767 }, 5), IntShortArrayVector.class);
        assertKeepsWidth(blockFactory.newLongArrayVector(new byte[] { -128, -1, 0, 1, 127 }, 5), LongByteArrayVector.class);
        assertKeepsWidth(blockFactory.newLongArrayVector(new short[] { -32768, -129, 0, 128, 32767 }, 5), LongShortArrayVector.class);
        assertKeepsWidth(
            blockFactory.newLongArrayVector(new int[] { Integer.MIN_VALUE, -70_000, 0, 70_000, Integer.MAX_VALUE }, 5),
            LongIntArrayVector.class
        );
    }

    /**
     * The filtered or sliced vector must account for the narrow array and not for a wide one.
     */
    public void testFilterAndSliceBreakerAccounting() {
        int positions = 1024;
        try (IntVector vector = blockFactory.newIntArrayVector(new byte[positions], positions)) {
            long before = blockFactory.breaker().getUsed();
            try (IntVector filtered = vector.filter(false, new int[] { 3, 5, 7 })) {
                assertThat(filtered, instanceOf(IntByteArrayVector.class));
                assertThat(blockFactory.breaker().getUsed() - before, equalTo(filtered.ramBytesUsed()));
                assertThat(filtered.ramBytesUsed(), equalTo(IntByteArrayVector.ramBytesEstimated(new byte[3])));
            }
            try (IntVector sliced = vector.slice(10, 20)) {
                assertThat(sliced, instanceOf(IntByteArrayVector.class));
                assertThat(blockFactory.breaker().getUsed() - before, equalTo(sliced.ramBytesUsed()));
                assertThat(sliced.ramBytesUsed(), equalTo(IntByteArrayVector.ramBytesEstimated(new byte[10])));
            }
            assertThat(blockFactory.breaker().getUsed(), equalTo(before));
        }
    }

    /**
     * {@code deepCopy} keeps the narrow class, does not share the backing array with the source, and charges the breaker
     * for the narrow array only.
     */
    public void testDeepCopyKeepsWidthAndIsIndependent() {
        int positions = 64;
        byte[] source = new byte[positions];
        for (int i = 0; i < positions; i++) {
            source[i] = (byte) i;
        }
        try (IntVector vector = blockFactory.newIntArrayVector(source, positions)) {
            long before = blockFactory.breaker().getUsed();
            try (IntVector copy = vector.deepCopy(blockFactory)) {
                assertThat(copy, instanceOf(IntByteArrayVector.class));
                assertThat(blockFactory.breaker().getUsed() - before, equalTo(copy.ramBytesUsed()));
                assertThat(copy.ramBytesUsed(), equalTo(vector.ramBytesUsed()));
                // Changing the source array behind the vector's back must not show in the copy.
                Arrays.fill(source, (byte) -1);
                for (int i = 0; i < positions; i++) {
                    assertThat(copy.getInt(i), equalTo(i));
                }
            }
            assertThat(blockFactory.breaker().getUsed(), equalTo(before));
        }
        int[] longSource = { Integer.MIN_VALUE, 0, Integer.MAX_VALUE };
        try (LongVector vector = blockFactory.newLongArrayVector(longSource, longSource.length)) {
            try (LongVector copy = vector.deepCopy(blockFactory)) {
                assertThat(copy, instanceOf(LongIntArrayVector.class));
                Arrays.fill(longSource, 7);
                assertThat(copy.getLong(0), equalTo((long) Integer.MIN_VALUE));
                assertThat(copy.getLong(2), equalTo((long) Integer.MAX_VALUE));
            }
        }
    }

    private void assertKeepsWidth(IntVector vector, Class<? extends IntVector> expectedClass) {
        try (vector) {
            int[] expected = valuesOf(vector);
            try (IntVector filtered = vector.filter(true, new int[] { 4, 4, 1, 0 })) {
                assertThat(filtered, instanceOf(expectedClass));
                assertThat(valuesOf(filtered), equalTo(new int[] { expected[4], expected[4], expected[1], expected[0] }));
            }
            try (IntVector filtered = vector.filter(false, new int[] { 2 })) {
                assertThat(filtered, instanceOf(expectedClass));
                assertThat(valuesOf(filtered), equalTo(new int[] { expected[2] }));
            }
            try (IntVector filtered = vector.filter(false, new int[0])) {
                assertThat(filtered, instanceOf(expectedClass));
                assertThat(filtered.getPositionCount(), equalTo(0));
            }
            try (IntVector sliced = vector.slice(1, 4)) {
                assertThat(sliced, instanceOf(expectedClass));
                assertThat(valuesOf(sliced), equalTo(Arrays.copyOfRange(expected, 1, 4)));
            }
            try (IntVector sliced = vector.slice(2, 3)) {
                assertThat(sliced, instanceOf(expectedClass));
                assertThat(valuesOf(sliced), equalTo(new int[] { expected[2] }));
            }
            // A slice of the whole vector is the vector itself.
            try (IntVector sliced = vector.slice(0, vector.getPositionCount())) {
                assertThat(sliced, instanceOf(expectedClass));
            }
        }
    }

    private void assertKeepsWidth(LongVector vector, Class<? extends LongVector> expectedClass) {
        try (vector) {
            long[] expected = valuesOf(vector);
            try (LongVector filtered = vector.filter(true, new int[] { 4, 4, 1, 0 })) {
                assertThat(filtered, instanceOf(expectedClass));
                assertThat(valuesOf(filtered), equalTo(new long[] { expected[4], expected[4], expected[1], expected[0] }));
            }
            try (LongVector filtered = vector.filter(false, new int[] { 2 })) {
                assertThat(filtered, instanceOf(expectedClass));
                assertThat(valuesOf(filtered), equalTo(new long[] { expected[2] }));
            }
            try (LongVector filtered = vector.filter(false, new int[0])) {
                assertThat(filtered, instanceOf(expectedClass));
                assertThat(filtered.getPositionCount(), equalTo(0));
            }
            try (LongVector sliced = vector.slice(1, 4)) {
                assertThat(sliced, instanceOf(expectedClass));
                assertThat(valuesOf(sliced), equalTo(Arrays.copyOfRange(expected, 1, 4)));
            }
            try (LongVector sliced = vector.slice(2, 3)) {
                assertThat(sliced, instanceOf(expectedClass));
                assertThat(valuesOf(sliced), equalTo(new long[] { expected[2] }));
            }
            // A slice of the whole vector is the vector itself.
            try (LongVector sliced = vector.slice(0, vector.getPositionCount())) {
                assertThat(sliced, instanceOf(expectedClass));
            }
        }
    }

    public void testEmpty() {
        try (IntVector vector = blockFactory.newIntArrayVector(new byte[0], 0)) {
            assertThat(vector.getPositionCount(), equalTo(0));
            assertThat(vector.min(), equalTo(Integer.MAX_VALUE));
            assertThat(vector.max(), equalTo(Integer.MIN_VALUE));
            assertThat(((IntByteArrayVector) vector).sum(), equalTo(0L));
        }
        try (LongVector vector = blockFactory.newLongArrayVector(new int[0], 0)) {
            assertThat(vector.getPositionCount(), equalTo(0));
            assertThat(((LongIntArrayVector) vector).sum(), equalTo(0L));
        }
    }

    /**
     * The vector accounts for its object overhead and for the narrow array, and gives all of it back when closed.
     */
    public void testBreakerAccounting() {
        long before = blockFactory.breaker().getUsed();
        int positions = 1024;
        IntVector narrow = blockFactory.newIntArrayVector(new byte[positions], positions);
        long narrowBytes = blockFactory.breaker().getUsed() - before;
        assertThat(narrowBytes, equalTo(narrow.ramBytesUsed()));
        narrow.close();
        assertThat(blockFactory.breaker().getUsed(), equalTo(before));

        IntVector wide = blockFactory.newIntArrayVector(new int[positions], positions);
        long wideBytes = blockFactory.breaker().getUsed() - before;
        wide.close();
        // The point of the narrow vectors: a byte per value instead of four.
        assertThat(wideBytes - narrowBytes, equalTo(3L * positions));
        assertThat(blockFactory.breaker().getUsed(), equalTo(before));
    }

    public void testPreAdjustedBytes() {
        long before = blockFactory.breaker().getUsed();
        int positions = 16;
        long preAdjusted = blockFactory.preAdjustBreakerForInt(positions);
        try (IntVector vector = blockFactory.newIntArrayVector(new short[positions], positions, preAdjusted)) {
            assertThat(blockFactory.breaker().getUsed() - before, equalTo(vector.ramBytesUsed()));
        }
        assertThat(blockFactory.breaker().getUsed(), equalTo(before));
    }

    private void assertIntVector(int[] expected, IntVector vector, Class<? extends IntVector> expectedClass) throws IOException {
        try (vector) {
            assertThat(vector, instanceOf(expectedClass));
            assertThat(vector.elementType(), is(ElementType.INT));
            assertThat(vector.getPositionCount(), equalTo(expected.length));
            assertThat(vector.isConstant(), is(false));
            assertThat(vector.valueMaxByteSize(), equalTo(Integer.BYTES));
            assertThat(vector.ramBytesUsed(), greaterThan(0L));
            long expectedSum = 0;
            int expectedMin = Integer.MAX_VALUE;
            int expectedMax = Integer.MIN_VALUE;
            for (int i = 0; i < expected.length; i++) {
                assertThat(vector.getInt(i), equalTo(expected[i]));
                expectedSum += expected[i];
                expectedMin = Math.min(expectedMin, expected[i]);
                expectedMax = Math.max(expectedMax, expected[i]);
            }
            assertThat(vector.min(), equalTo(expectedMin));
            assertThat(vector.max(), equalTo(expectedMax));
            assertThat(sumOf(vector), equalTo(expectedSum));

            int[] copy = new int[expected.length];
            vector.copyTo(0, copy, 0, expected.length);
            assertThat(copy, equalTo(expected));

            try (IntVector plain = blockFactory.newIntArrayVector(expected.clone(), expected.length)) {
                assertThat(vector, equalTo(plain));
                assertThat(plain, equalTo(vector));
                assertThat(vector.hashCode(), equalTo(plain.hashCode()));
            }

            IntBlock block = vector.asBlock();
            for (int i = 0; i < expected.length; i++) {
                assertThat(block.isNull(i), is(false));
                assertThat(block.getInt(block.getFirstValueIndex(i)), equalTo(expected[i]));
            }

            assertFilter(vector);
            assertSlice(vector);
            assertKeepMask(vector);
            if (expected.length > 1) {
                assertLookup(
                    vector.asBlock(),
                    positions(blockFactory, 0, 1, new int[] { 0, 1 }),
                    List.of(List.of(expected[0]), List.of(expected[1]), List.of(expected[0], expected[1]))
                );
            }
            try (IntVector deepCopy = vector.deepCopy(blockFactory)) {
                assertThat(deepCopy, instanceOf(expectedClass));
                assertThat(deepCopy, equalTo(vector));
            }
            try (IntVector roundTripped = roundTripInt(vector)) {
                assertThat(roundTripped, equalTo(vector));
                // Nothing narrow travels over the wire, so the reader gets a plain vector. The reader's fixed builder
                // turns a single value into a constant vector.
                assertThat(roundTripped, instanceOf(expected.length == 1 ? ConstantIntVector.class : IntArrayVector.class));
            }
        }
    }

    private void assertLongVector(long[] expected, LongVector vector, Class<? extends LongVector> expectedClass) throws IOException {
        try (vector) {
            assertThat(vector, instanceOf(expectedClass));
            assertThat(vector.elementType(), is(ElementType.LONG));
            assertThat(vector.getPositionCount(), equalTo(expected.length));
            assertThat(vector.isConstant(), is(false));
            assertThat(vector.valueMaxByteSize(), equalTo(Long.BYTES));
            assertThat(vector.ramBytesUsed(), greaterThan(0L));
            long expectedSum = 0;
            for (int i = 0; i < expected.length; i++) {
                assertThat(vector.getLong(i), equalTo(expected[i]));
                expectedSum += expected[i];
            }
            assertThat(sumOf(vector), equalTo(expectedSum));

            long[] copy = new long[expected.length];
            vector.copyTo(0, copy, 0, expected.length);
            assertThat(copy, equalTo(expected));

            try (LongVector plain = blockFactory.newLongArrayVector(expected.clone(), expected.length)) {
                assertThat(vector, equalTo(plain));
                assertThat(plain, equalTo(vector));
                assertThat(vector.hashCode(), equalTo(plain.hashCode()));
            }

            LongBlock block = vector.asBlock();
            for (int i = 0; i < expected.length; i++) {
                assertThat(block.isNull(i), is(false));
                assertThat(block.getLong(block.getFirstValueIndex(i)), equalTo(expected[i]));
            }

            assertFilter(vector);
            assertSlice(vector);
            assertKeepMask(vector);
            if (expected.length > 1) {
                assertLookup(
                    vector.asBlock(),
                    positions(blockFactory, 0, 1, new int[] { 0, 1 }),
                    List.of(List.of(expected[0]), List.of(expected[1]), List.of(expected[0], expected[1]))
                );
            }
            try (LongVector deepCopy = vector.deepCopy(blockFactory)) {
                assertThat(deepCopy, instanceOf(expectedClass));
                assertThat(deepCopy, equalTo(vector));
            }
            try (LongVector roundTripped = roundTripLong(vector)) {
                assertThat(roundTripped, equalTo(vector));
                // The reader's fixed builder turns a single value into a constant vector.
                assertThat(roundTripped, instanceOf(expected.length == 1 ? ConstantLongVector.class : LongArrayVector.class));
            }
        }
    }

    private IntVector roundTripInt(IntVector vector) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            vector.writeTo(out);
            try (StreamInput in = blockStreamInput(out)) {
                return IntVector.readFrom(blockFactory, in);
            }
        }
    }

    private LongVector roundTripLong(LongVector vector) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            vector.writeTo(out);
            try (StreamInput in = blockStreamInput(out)) {
                return LongVector.readFrom(blockFactory, in);
            }
        }
    }

    private static long sumOf(Vector vector) {
        return switch (vector) {
            case IntByteArrayVector v -> v.sum();
            case IntShortArrayVector v -> v.sum();
            case LongByteArrayVector v -> v.sum();
            case LongShortArrayVector v -> v.sum();
            case LongIntArrayVector v -> v.sum();
            default -> throw new AssertionError("not a narrow vector: " + vector);
        };
    }

    private byte[] randomBytes() {
        byte[] values = new byte[randomIntBetween(1, 1000)];
        random().nextBytes(values);
        return values;
    }

    private short[] randomShorts() {
        short[] values = new short[randomIntBetween(1, 1000)];
        for (int i = 0; i < values.length; i++) {
            values[i] = (short) randomIntBetween(Short.MIN_VALUE, Short.MAX_VALUE);
        }
        return values;
    }

    private int[] randomIntValues() {
        int[] values = new int[randomIntBetween(1, 1000)];
        for (int i = 0; i < values.length; i++) {
            values[i] = randomInt();
        }
        return values;
    }

    private static int[] valuesOf(IntVector vector) {
        int[] values = new int[vector.getPositionCount()];
        for (int i = 0; i < values.length; i++) {
            values[i] = vector.getInt(i);
        }
        return values;
    }

    private static long[] valuesOf(LongVector vector) {
        long[] values = new long[vector.getPositionCount()];
        for (int i = 0; i < values.length; i++) {
            values[i] = vector.getLong(i);
        }
        return values;
    }

    private static int[] widenToInt(byte[] values) {
        int[] widened = new int[values.length];
        for (int i = 0; i < values.length; i++) {
            widened[i] = values[i];
        }
        return widened;
    }

    private static int[] widenToInt(short[] values) {
        int[] widened = new int[values.length];
        for (int i = 0; i < values.length; i++) {
            widened[i] = values[i];
        }
        return widened;
    }

    private static long[] widenToLong(byte[] values) {
        long[] widened = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            widened[i] = values[i];
        }
        return widened;
    }

    private static long[] widenToLong(short[] values) {
        long[] widened = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            widened[i] = values[i];
        }
        return widened;
    }

    private static long[] widenToLong(int[] values) {
        long[] widened = new long[values.length];
        for (int i = 0; i < values.length; i++) {
            widened[i] = values[i];
        }
        return widened;
    }
}
