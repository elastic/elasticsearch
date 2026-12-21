/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.apache.lucene.tests.util.RamUsageTester;
import org.elasticsearch.test.ESTestCase;
import org.roaringbitmap.ContainerPointer;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SortedSet;
import java.util.TreeSet;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;

public class LongBitmapTests extends ESTestCase {

    /**
     * Produces the wire bytes with the library's own portable writer rather than a hand-rolled
     * encoder, so every test here doubles as an interop check against the reference implementation
     * of the format that CRoaring, GoRoaring and pyroaring also speak.
     */
    static byte[] serializePortable(long... values) throws IOException {
        Roaring64NavigableMap bitmap = new Roaring64NavigableMap();
        bitmap.add(values);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            bitmap.serializePortable(out);
        }
        return bytes.toByteArray();
    }

    /**
     * Writes the portable envelope by hand so a test can supply empty, out-of-order, or repeated buckets.
     */
    private static byte[] portableBytes(int[] highKeys, RoaringBitmap[] lowBitmaps) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeLong(Long.reverseBytes(highKeys.length));
            for (int i = 0; i < highKeys.length; i++) {
                out.writeInt(Integer.reverseBytes(highKeys[i]));
                lowBitmaps[i].serialize(out);
            }
        }
        return bytes.toByteArray();
    }

    private static List<Long> drain(LongBitmap.PeekableIterator iterator) {
        List<Long> values = new ArrayList<>();
        while (iterator.hasNext()) {
            values.add(iterator.next());
        }
        return values;
    }

    public void testDeserializeRoundTrip() throws IOException {
        // Spans several high-32-bit buckets, including values well beyond the 32-bit range
        long[] values = { 0L, 1L, 42L, Integer.MAX_VALUE, 1L << 32, (1L << 32) + 7, 1L << 33, Long.MAX_VALUE };
        LongBitmap bitmap = LongBitmap.deserializePortable(serializePortable(values));

        assertThat(bitmap.isEmpty(), equalTo(false));
        assertThat(bitmap.cardinality(), equalTo((long) values.length));
        assertThat(bitmap.first(), equalTo(0L));
        assertThat(bitmap.last(), equalTo(Long.MAX_VALUE));
        assertThat(bitmap.hasNegativeValues(), equalTo(false));
        assertThat(drain(bitmap.iterator()), equalTo(Arrays.stream(values).boxed().toList()));
    }

    public void testDeserializeEmpty() throws IOException {
        LongBitmap bitmap = LongBitmap.deserializePortable(serializePortable());
        assertThat(bitmap.isEmpty(), equalTo(true));
        assertThat(bitmap.cardinality(), equalTo(0L));
        assertThat(bitmap.hasNegativeValues(), equalTo(false));
        assertThat(bitmap.iterator().hasNext(), equalTo(false));
    }

    public void testDeserializeRandomValues() throws IOException {
        long[] values = randomLongsOfLength(randomIntBetween(1, 500));
        LongBitmap bitmap = LongBitmap.deserializePortable(serializePortable(values));
        long[] expected = Arrays.stream(values).distinct().sorted().toArray();
        assertThat(bitmap.cardinality(), equalTo((long) expected.length));
        assertThat(drain(bitmap.iterator()), equalTo(Arrays.stream(expected).boxed().toList()));
    }

    private static long[] randomLongsOfLength(int length) {
        long[] values = new long[length];
        for (int i = 0; i < length; i++) {
            // Non-negative, but deliberately spread across many high-32-bit buckets
            values[i] = randomLongBetween(0, Long.MAX_VALUE);
        }
        return values;
    }

    /** Bytes arrive from a search request, so a valid bitmap followed by junk must be rejected. */
    public void testTrailingBytesRejected() throws IOException {
        byte[] valid = serializePortable(1L, 2L, 3L);
        byte[] withJunk = Arrays.copyOf(valid, valid.length + 3);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> LongBitmap.deserializePortable(withJunk));
        assertThat(e.getMessage(), containsString("trailing byte"));
    }

    /** Random buckets around a few high halves, mixing sparse, dense, run-optimized and empty bitmaps. */
    private static byte[] randomBuckets(int[] highs) throws IOException {
        RoaringBitmap[] lows = new RoaringBitmap[highs.length];
        for (int i = 0; i < highs.length; i++) {
            RoaringBitmap bucket = new RoaringBitmap();
            switch (randomIntBetween(0, 3)) {
                case 0 -> {
                    int count = randomIntBetween(1, 100);
                    for (int v = 0; v < count; v++) {
                        bucket.add(randomInt());
                    }
                }
                case 1 -> {
                    long start = randomLongBetween(0, 0xFFFFFFFFL - 70_000);
                    bucket.add(start, start + randomIntBetween(5_000, 70_000));
                    for (int v = 0; v < 1000; v++) {
                        bucket.remove((int) (start + randomIntBetween(0, 5_000)));
                    }
                    // Adding a range makes run containers; dense buckets should hold array and bitmap containers.
                    bucket.removeRunCompression();
                    assertNoRunContainers(bucket);
                }
                case 2 -> {
                    long start = randomLongBetween(0, 0xFFFFFFFFL - 200_000);
                    bucket.add(start, start + randomIntBetween(1, 200_000));
                    bucket.runOptimize();
                }
                default -> {
                    // empty bucket, which the format permits
                }
            }
            lows[i] = bucket;
        }
        return portableBytes(highs, lows);
    }

    private static int[] randomSortedHighs() {
        SortedSet<Integer> highs = new TreeSet<>(Integer::compareUnsigned);
        int count = randomIntBetween(0, 20);
        while (highs.size() < count) {
            highs.add(randomFrom(randomIntBetween(0, 50), randomIntBetween(0, Integer.MAX_VALUE), randomInt(), -1, Integer.MAX_VALUE, 0));
        }
        return highs.stream().mapToInt(Integer::intValue).toArray();
    }

    private static boolean inUnsignedRange(int high, int minHigh, int maxHigh) {
        return Integer.compareUnsigned(high, minHigh) >= 0 && Integer.compareUnsigned(high, maxHigh) <= 0;
    }

    /**
     * Decoding only a range of buckets must equal decoding everything and dropping the values outside
     * that range, except that buckets with the sign bit set are always kept.
     */
    public void testRangedDecodeEqualsFilteredFullDecode() throws IOException {
        for (int iter = 0; iter < 200; iter++) {
            int[] highs = randomSortedHighs();
            byte[] bytes = randomBuckets(highs);
            int minHigh = randomFrom(0, randomIntBetween(0, 60), randomInt(), Integer.MAX_VALUE, -1);
            int maxHigh = randomFrom(0, randomIntBetween(0, 60), randomInt(), Integer.MAX_VALUE, -1, minHigh);

            LongBitmap full = LongBitmap.deserializePortable(bytes);
            LongBitmap ranged = LongBitmap.deserializePortable(bytes, minHigh, maxHigh);

            List<Long> expected = drain(full.iterator()).stream().filter(value -> {
                int high = (int) (value >>> 32);
                return high < 0 || inUnsignedRange(high, minHigh, maxHigh);
            }).toList();
            String context = "highs=" + Arrays.toString(highs) + " range=[" + minHigh + "," + maxHigh + "]";
            assertThat(context, drain(ranged.iterator()), equalTo(expected));
            assertThat(context, ranged.cardinality(), equalTo((long) expected.size()));
            assertThat(context, ranged.hasNegativeValues(), equalTo(full.hasNegativeValues()));
            assertThat(context, ranged, equalTo(LongBitmap.bitmapOf(expected.stream().mapToLong(Long::longValue).toArray())));
        }
    }

    /**
     * The library's reader is the reference for the format: buckets of every container layout,
     * including empty ones, must decode to the values it reads.
     */
    public void testDecodeAgreesWithLibraryReader() throws IOException {
        for (int iter = 0; iter < 50; iter++) {
            byte[] bytes = randomBuckets(randomSortedHighs());
            Roaring64NavigableMap reference = new Roaring64NavigableMap();
            reference.deserializePortable(new DataInputStream(new ByteArrayInputStream(bytes)));
            List<Long> expected = new ArrayList<>();
            reference.forEach(expected::add);
            assertThat(drain(LongBitmap.deserializePortable(bytes).iterator()), equalTo(expected));
        }
    }

    /** Skipped buckets are walked, not trusted, so a cut anywhere is caught whether or not the cut bucket is kept. */
    public void testRangedDecodeRejectsTruncation() throws IOException {
        int[] highs = new int[] { 0, 1, 2, 3 };
        byte[] valid = randomBuckets(highs);
        int[][] ranges = new int[][] { { 0, -1 }, { 1, 0 }, { 2, 2 }, { 5, 9 } };
        for (int cut = 0; cut < 300; cut++) {
            int length = cut < 40 ? Math.max(0, valid.length - 1 - cut) : randomIntBetween(0, valid.length - 1);
            byte[] truncated = Arrays.copyOf(valid, length);
            for (int[] range : ranges) {
                expectThrows(IOException.class, () -> LongBitmap.deserializePortable(truncated, range[0], range[1]));
            }
        }
    }

    /**
     * Pins the container layouts whose skipped size depends on a header detail: the offset table that run-format
     * bitmaps carry only from four containers up, and the 4096-value line between array and bitmap containers.
     */
    public void testRangedDecodeSkipsEveryContainerLayout() throws IOException {
        List<RoaringBitmap> layouts = new ArrayList<>();
        layouts.add(runBitmap(3));
        layouts.add(runBitmap(4));
        layouts.add(runBitmap(9));
        layouts.add(containerOfCardinality(4096, false));
        layouts.add(containerOfCardinality(4097, true));
        RoaringBitmap scattered = new RoaringBitmap();
        for (int key = 0; key < 6; key++) {
            scattered.add(((long) key << 16) + 1, ((long) key << 16) + 3);
        }
        layouts.add(scattered);
        RoaringBitmap kept = RoaringBitmap.bitmapOf(1, 70_000);
        for (RoaringBitmap skipped : layouts) {
            byte[] bytes = portableBytes(new int[] { 0, 1 }, new RoaringBitmap[] { skipped, kept });
            LongBitmap ranged = LongBitmap.deserializePortable(bytes, 1, 1);
            assertThat(drain(ranged.iterator()), equalTo(List.of((1L << 32) | 1, (1L << 32) | 70_000)));
        }
    }

    /**
     * One container of {@code cardinality} values, added one at a time: {@code bitmapOfRange} would
     * build a run container whatever the cardinality.
     */
    private static RoaringBitmap containerOfCardinality(int cardinality, boolean expectBitmapContainer) {
        RoaringBitmap bitmap = new RoaringBitmap();
        for (int value = 0; value < cardinality; value++) {
            bitmap.add(value);
        }
        ContainerPointer pointer = bitmap.getContainerPointer();
        assertThat(pointer.isBitmapContainer(), equalTo(expectBitmapContainer));
        assertFalse(pointer.isRunContainer());
        pointer.advance();
        assertNull(pointer.getContainer());
        return bitmap;
    }

    private static void assertNoRunContainers(RoaringBitmap bitmap) {
        for (ContainerPointer pointer = bitmap.getContainerPointer(); pointer.getContainer() != null; pointer.advance()) {
            assertFalse(pointer.isRunContainer());
        }
    }

    private static RoaringBitmap runBitmap(int containers) {
        RoaringBitmap bitmap = new RoaringBitmap();
        for (int key = 0; key < containers; key++) {
            bitmap.add((long) key << 16, ((long) key << 16) + 5000);
        }
        assertTrue(bitmap.runOptimize());
        return bitmap;
    }

    /** A negative bucket count would otherwise skip the loop and decode as an empty bitmap. */
    public void testNegativeBucketCountRejected() {
        byte[] bytes = ByteBuffer.allocate(Long.BYTES)
            .order(ByteOrder.LITTLE_ENDIAN)
            .putLong(randomLongBetween(Long.MIN_VALUE, -1))
            .array();
        IOException full = expectThrows(IOException.class, () -> LongBitmap.deserializePortable(bytes));
        assertThat(full.getMessage(), containsString("invalid bucket count"));
        expectThrows(IOException.class, () -> LongBitmap.deserializePortable(bytes, 1, 1));
    }

    public void testRangedDecodeRejectsBadCookieInSkippedBucket() throws IOException {
        byte[] bytes = portableBytes(new int[] { 0, 1 }, new RoaringBitmap[] { RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2) });
        // The first bucket's 32-bit bitmap starts after the 8-byte count and the 4-byte high key.
        bytes[12] ^= 0x7F;
        byte[] corrupt = bytes;
        expectThrows(IOException.class, () -> LongBitmap.deserializePortable(corrupt, 1, 1));
        expectThrows(IOException.class, () -> LongBitmap.deserializePortable(corrupt));
    }

    /** Wraps one hand-written 32-bit serialization as bucket 0, followed by bucket 1 holding the value 9. */
    private static byte[] craftedFirstBucket(ByteBuffer bucket) throws IOException {
        byte[] second = portableBytes(new int[] { 1 }, new RoaringBitmap[] { RoaringBitmap.bitmapOf(9) });
        ByteBuffer bytes = ByteBuffer.allocate(second.length + 4 + bucket.remaining()).order(ByteOrder.LITTLE_ENDIAN);
        bytes.putLong(2).putInt(0).put(bucket).put(second, 8, second.length - 8);
        return bytes.array();
    }

    private static ByteBuffer littleEndian(int capacity) {
        return ByteBuffer.allocate(capacity).order(ByteOrder.LITTLE_ENDIAN);
    }

    /**
     * A container count the format cannot hold fails with the same exception whether the bucket is
     * kept or skipped, so the error a client sees does not depend on which shard reports it.
     */
    public void testInvalidContainerCountFailsAlikeWhenKeptOrSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(8).putInt(12346).putInt(randomFrom(-1, Integer.MIN_VALUE, (1 << 16) + 1)).flip();
        byte[] bytes = craftedFirstBucket(bucket);
        IOException kept = expectThrows(IOException.class, () -> LongBitmap.deserializePortable(bytes, 0, 0));
        IOException skipped = expectThrows(IOException.class, () -> LongBitmap.deserializePortable(bytes, 1, 1));
        assertThat(kept.getMessage(), equalTo(skipped.getMessage()));
        assertThat(kept.getClass(), equalTo(skipped.getClass()));
    }

    /**
     * A run container needs at least one run: the library reads one without, but its first and last
     * values then fail, so it must be rejected the same way whether its bucket is kept or skipped.
     */
    public void testRunContainerWithoutRunsFailsAlikeWhenKeptOrSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(11).putInt(12347).put((byte) 1).putChar((char) 0).putChar((char) 0).putChar((char) 0).flip();
        assertInvalidContainer(bucket, "run container without runs");
    }

    /** A kept bitmap used to fail on first() while a skipped bitmap with the same empty payload passed. */
    public void testInvalidBitmapCardinalityFailsAlikeWhenKeptOrSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(16 + 8192).putInt(12346).putInt(1).putChar((char) 0).putChar((char) 4096).putInt(16);
        // The header declares 4097 values. Leave all bits clear, then try a nonempty payload with the wrong count.
        assertInvalidContainer(bucket, "bitmap container cardinality mismatch");
        bucket.putLong(16, 1L);
        assertInvalidContainer(bucket, "bitmap container cardinality mismatch");
    }

    /** Each array must encode a sorted set, even if the shard skips it. */
    public void testInvalidArrayFailsAlikeWhenKeptOrSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(20).putInt(12346).putInt(1).putChar((char) 0).putChar((char) 1).putInt(16);
        bucket.putChar((char) 5);
        for (int second : new int[] { 5, 4 }) {
            bucket.putChar(bucket.position(), (char) second);
            assertInvalidContainer(bucket, "array container values must be strictly increasing");
        }
    }

    /** Two containers with the same key break the ordering the iterator relies on. */
    public void testDuplicateContainerKeysFailAlikeWhenKeptOrSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(28).putInt(12346).putInt(2);
        // Two single-value arrays with key zero.
        bucket.putInt(0).putInt(0).putInt(24).putInt(26).putChar((char) 1).putChar((char) 2).flip();
        assertInvalidContainer(bucket, "container keys must be strictly increasing");
    }

    /** Runs must fit in 16 bits, be disjoint and account for the declared cardinality. */
    public void testInvalidRunsFailAlikeWhenKeptOrSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(19).putInt(12347).put((byte) 1).putChar((char) 0).putChar((char) 3).putChar((char) 2);
        // Two runs of length two, both containing 2.
        bucket.putChar((char) 1).putChar((char) 1);
        int secondRun = bucket.position();
        bucket.putChar((char) 2).putChar((char) 1);
        assertInvalidContainer(bucket, "invalid run bounds");
        bucket.putChar(secondRun, Character.MAX_VALUE);
        assertInvalidContainer(bucket, "invalid run bounds");
        bucket.position(secondRun).putChar((char) 5).putChar((char) 2);
        assertInvalidContainer(bucket, "run container cardinality mismatch");
    }

    private static void assertInvalidContainer(ByteBuffer bucket, String message) throws IOException {
        byte[] bytes = craftedFirstBucket(bucket.duplicate().rewind());
        IOException skipped = expectThrows(IOException.class, () -> LongBitmap.deserializePortable(bytes, 1, 1));
        IOException kept = expectThrows(IOException.class, () -> LongBitmap.deserializePortable(bytes, 0, 0));
        assertThat(skipped.getClass(), equalTo(kept.getClass()));
        assertThat(skipped.getMessage(), equalTo(message));
        assertThat(kept.getMessage(), equalTo(message));
    }

    /**
     * A run-format header whose run flags are all clear is valid: the library reads it, but would
     * write the same bitmap back with the shorter no-run header, so its size cannot be taken from a
     * re-serialization.
     */
    public void testRunCookieWithoutRunsIsDecodedAndSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(15).putInt(12347).put((byte) 0).putChar((char) 0).putChar((char) 2);
        bucket.putChar((char) 3).putChar((char) 5).putChar((char) 7).flip();
        byte[] bytes = craftedFirstBucket(bucket);
        assertThat(drain(LongBitmap.deserializePortable(bytes).iterator()), equalTo(List.of(3L, 5L, 7L, (1L << 32) | 9)));
        assertThat(drain(LongBitmap.deserializePortable(bytes, 1, 1).iterator()), equalTo(List.of((1L << 32) | 9)));
    }

    /**
     * The offset table is redundant with the container headers, and the library's deserializer
     * ignores it. A skipped bucket must ignore it too, or bytes with a wrong table would be read one
     * way where the bucket is decoded and another where it is skipped.
     */
    public void testWrongOffsetTableIsIgnoredWhenKeptOrSkipped() throws IOException {
        ByteBuffer bucket = littleEndian(20).putInt(12346).putInt(1).putChar((char) 0).putChar((char) 1);
        bucket.putInt(randomValueOtherThan(16, ESTestCase::randomInt)).putChar((char) 4).putChar((char) 6).flip();
        byte[] bytes = craftedFirstBucket(bucket);
        assertThat(drain(LongBitmap.deserializePortable(bytes).iterator()), equalTo(List.of(4L, 6L, (1L << 32) | 9)));
        assertThat(drain(LongBitmap.deserializePortable(bytes, 1, 1).iterator()), equalTo(List.of((1L << 32) | 9)));
    }

    /** A repeated key replaces the bucket read before it, also when the copies are kept and skipped alternately. */
    public void testRepeatedKeyAcrossTheRangeKeepsTheLastCopy() throws IOException {
        RoaringBitmap[] lows = { RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2), RoaringBitmap.bitmapOf(3) };
        byte[] bytes = portableBytes(new int[] { 5, 1, 5 }, lows);
        assertThat(drain(LongBitmap.deserializePortable(bytes, 5, 5).iterator()), equalTo(List.of((5L << 32) | 3)));
        assertThat(drain(LongBitmap.deserializePortable(bytes, 1, 1).iterator()), equalTo(List.of((1L << 32) | 2)));
    }

    /**
     * The portable format orders values as unsigned, so a value with its sign bit set sorts last
     * even though it is a negative signed long. The merge-scan queries compare against signed
     * values from the index, so they must be able to detect this and refuse.
     */
    public void testHasNegativeValues() throws IOException {
        LongBitmap negative = LongBitmap.deserializePortable(serializePortable(5L, -1L));
        assertThat(negative.hasNegativeValues(), equalTo(true));
        assertThat(negative.last(), equalTo(-1L));

        LongBitmap nonNegative = LongBitmap.deserializePortable(serializePortable(5L, Long.MAX_VALUE));
        assertThat(nonNegative.hasNegativeValues(), equalTo(false));
    }

    public void testIteratorPeekDoesNotConsume() {
        LongBitmap.PeekableIterator iterator = LongBitmap.bitmapOf(7L, 9L).iterator();
        assertThat(iterator.peek(), equalTo(7L));
        assertThat(iterator.peek(), equalTo(7L));
        assertThat(iterator.next(), equalTo(7L));
        assertThat(iterator.peek(), equalTo(9L));
        assertThat(iterator.next(), equalTo(9L));
        assertThat(iterator.hasNext(), equalTo(false));
    }

    public void testIteratorAdvanceTo() {
        // Deliberately straddles bucket boundaries so advanceTo has to cross them
        LongBitmap bitmap = LongBitmap.bitmapOf(1L, 5L, 1L << 32, (1L << 32) + 10, 1L << 34);

        LongBitmap.PeekableIterator iterator = bitmap.iterator();
        iterator.advanceTo(5L);
        assertThat(iterator.next(), equalTo(5L));

        iterator = bitmap.iterator();
        iterator.advanceTo(1L << 32);
        assertThat(iterator.next(), equalTo(1L << 32));

        // Target between two values lands on the next one up
        iterator = bitmap.iterator();
        iterator.advanceTo((1L << 32) + 1);
        assertThat(iterator.next(), equalTo((1L << 32) + 10));

        // Target past the last value exhausts the iterator
        iterator = bitmap.iterator();
        iterator.advanceTo((1L << 34) + 1);
        assertThat(iterator.hasNext(), equalTo(false));
    }

    /** advanceTo must never rewind, and must be a no-op for a target at or below the current value. */
    public void testIteratorAdvanceToIsMonotonic() {
        LongBitmap.PeekableIterator iterator = LongBitmap.bitmapOf(10L, 20L, 30L).iterator();
        iterator.advanceTo(20L);
        assertThat(iterator.peek(), equalTo(20L));
        iterator.advanceTo(5L);
        assertThat(iterator.peek(), equalTo(20L));
        iterator.advanceTo(Long.MIN_VALUE);
        assertThat(iterator.peek(), equalTo(20L));
        assertThat(iterator.next(), equalTo(20L));
    }

    public void testIteratorAdvanceToBetweenBuckets() {
        LongBitmap bitmap = LongBitmap.bitmapOf(1L, 3L << 32, (3L << 32) + 7, 9L << 32);

        // No bucket holds the target, so the first value of the next bucket up is pending
        LongBitmap.PeekableIterator iterator = bitmap.iterator();
        iterator.advanceTo((2L << 32) + 5);
        assertThat(iterator.next(), equalTo(3L << 32));

        // The target's bucket exists but holds nothing that high
        iterator.advanceTo((3L << 32) + 8);
        assertThat(iterator.next(), equalTo(9L << 32));
        assertThat(iterator.hasNext(), equalTo(false));
    }

    public void testIteratorAdvanceToMatchesLinearScan() {
        long[] values = new long[randomIntBetween(1, 2000)];
        for (int i = 0; i < values.length; i++) {
            // Few buckets with clustered low halves, so seeks land inside, between and past buckets
            values[i] = ((long) randomIntBetween(0, 20) << 32) | randomClusteredLow();
        }
        long[] sorted = Arrays.stream(values).distinct().sorted().toArray();
        LongBitmap.PeekableIterator iterator = LongBitmap.bitmapOf(values).iterator();
        int position = 0;
        while (position < sorted.length) {
            assertThat(iterator.hasNext(), equalTo(true));
            assertThat(iterator.peek(), equalTo(sorted[position]));
            if (randomBoolean()) {
                iterator.next();
                position++;
            } else {
                long target = ((long) randomIntBetween(0, 22) << 32) | randomClusteredLow();
                iterator.advanceTo(target);
                while (position < sorted.length && sorted[position] < target) {
                    position++;
                }
            }
        }
        assertThat(iterator.hasNext(), equalTo(false));
    }

    /** A low half clustered near 0, around 2^31 or just below 2^32, so seeks cross the unsigned midpoint. */
    private static long randomClusteredLow() {
        return randomFrom(0L, 0x7FFF_0000L, 0xFFFC_0000L) + randomIntBetween(0, 200_000);
    }

    public void testAdvanceToAssertsNoNegativeValues() {
        LongBitmap.PeekableIterator iterator = LongBitmap.bitmapOf(5L, -1L).iterator();
        assertThat(iterator.next(), equalTo(5L));
        expectThrows(AssertionError.class, () -> iterator.advanceTo(7L));
    }

    /** Low halves are unsigned even though the seek API accepts an int. */
    public void testIteratorAdvanceToUnsignedLowBoundaries() throws IOException {
        long[] values = { 0, 0x7FFFFFFFL, 0x80000000L, 0xFFFFFFFEL, 0xFFFFFFFFL, 1L << 32, Long.MAX_VALUE };
        for (LongBitmap bitmap : List.of(LongBitmap.bitmapOf(values), LongBitmap.deserializePortable(serializePortable(values)))) {
            for (long target : new long[] { 0, 1, 0x7FFFFFFFL, 0x80000000L, 0x80000001L, 0xFFFFFFFFL, 1L << 32, Long.MAX_VALUE }) {
                LongBitmap.PeekableIterator iterator = bitmap.iterator();
                iterator.advanceTo(target);
                assertThat(drain(iterator), equalTo(Arrays.stream(values).filter(value -> value >= target).boxed().toList()));
                iterator.advanceTo(Long.MAX_VALUE);
                assertFalse(iterator.hasNext());
            }
        }
    }

    /** Exercise the library's bitmap and run container seek implementations using portable input. */
    public void testIteratorAdvanceToDenseAndRunContainers() throws IOException {
        RoaringBitmap lows = new RoaringBitmap();
        for (int i = 0; i < 10_000; i++) {
            lows.add(i);
            lows.add(0x80000000 + i);
        }
        for (long value = 0xFFFF0000L; value < 1L << 32; value++) {
            lows.add((int) value);
        }
        for (boolean optimize : new boolean[] { false, true }) {
            if (optimize) {
                assertTrue(lows.runOptimize());
            }
            for (ContainerPointer pointer = lows.getContainerPointer(); pointer.getContainer() != null; pointer.advance()) {
                assertTrue(optimize ? pointer.isRunContainer() : pointer.isBitmapContainer());
            }
            LongBitmap bitmap = LongBitmap.deserializePortable(
                portableBytes(new int[] { 0, 2 }, new RoaringBitmap[] { lows, RoaringBitmap.bitmapOf(7) })
            );
            List<Long> expected = drain(bitmap.iterator());
            for (long target : new long[] { 5000, 10_000, 0x80000000L, 0x80000000L + 5000, 0xFFFF8000L, 0xFFFFFFFFL, 1L << 32 }) {
                LongBitmap.PeekableIterator iterator = bitmap.iterator();
                iterator.advanceTo(target);
                assertThat(drain(iterator), equalTo(expected.stream().filter(value -> value >= target).toList()));
            }
        }
    }

    public void testOutOfOrderAndRepeatedBucketKeys() throws IOException {
        byte[] bytes = portableBytes(
            new int[] { 2, 0, 2 },
            new RoaringBitmap[] { RoaringBitmap.bitmapOf(3, 4), RoaringBitmap.bitmapOf(5), RoaringBitmap.bitmapOf(7) }
        );
        LongBitmap bitmap = LongBitmap.deserializePortable(bytes);
        long last = (2L << 32) + 7;
        assertThat(drain(bitmap.iterator()), equalTo(List.of(5L, last)));
        assertThat(bitmap, equalTo(LongBitmap.bitmapOf(5L, last)));
    }

    public void testIteratorsAreIndependent() {
        LongBitmap bitmap = LongBitmap.bitmapOf(1L, 2L, 3L);
        LongBitmap.PeekableIterator first = bitmap.iterator();
        LongBitmap.PeekableIterator second = bitmap.iterator();
        assertThat(first.next(), equalTo(1L));
        assertThat(second.next(), equalTo(1L));
        first.advanceTo(3L);
        assertThat(second.peek(), equalTo(2L));
    }

    /** Repeated reads of the derived values must stay stable, and iterators taken after them must still see every value. */
    public void testDerivedValuesAreStable() throws IOException {
        LongBitmap bitmap = LongBitmap.deserializePortable(serializePortable(3L, 1L << 32, Long.MAX_VALUE));
        for (int i = 0; i < 3; i++) {
            assertThat(bitmap.cardinality(), equalTo(3L));
            assertThat(bitmap.first(), equalTo(3L));
            assertThat(bitmap.last(), equalTo(Long.MAX_VALUE));
            assertThat(bitmap.ramBytesUsed(), greaterThan(0L));
        }
        assertThat(drain(bitmap.iterator()), equalTo(List.of(3L, 1L << 32, Long.MAX_VALUE)));
    }

    /**
     * The portable format permits a bucket holding an empty 32-bit bitmap, which has no first or last
     * value and must not surface in {@code first()}/{@code last()} or stall iteration.
     */
    public void testEmptyBucketAheadOfNonEmptyBucket() throws IOException {
        byte[] bytes = portableBytes(new int[] { 0, 1 }, new RoaringBitmap[] { new RoaringBitmap(), RoaringBitmap.bitmapOf(5) });

        LongBitmap bitmap = LongBitmap.deserializePortable(bytes);
        long expected = (1L << 32) + 5;
        assertThat(bitmap.cardinality(), equalTo(1L));
        assertThat(bitmap.isEmpty(), equalTo(false));
        assertThat(bitmap.first(), equalTo(expected));
        assertThat(bitmap.last(), equalTo(expected));
        assertThat(drain(bitmap.iterator()), equalTo(List.of(expected)));
    }

    /** Empty buckets in the middle and at the end must be skipped by iteration and by seeks alike. */
    public void testEmptyBucketsInTheMiddleAndAtTheEnd() throws IOException {
        long low = 5L;
        long high = (2L << 32) + 7;
        byte[] bytes = portableBytes(
            new int[] { 0, 1, 2, 3 },
            new RoaringBitmap[] { RoaringBitmap.bitmapOf(5), new RoaringBitmap(), RoaringBitmap.bitmapOf(7), new RoaringBitmap() }
        );

        LongBitmap bitmap = LongBitmap.deserializePortable(bytes);
        assertThat(bitmap.cardinality(), equalTo(2L));
        assertThat(bitmap.first(), equalTo(low));
        assertThat(bitmap.last(), equalTo(high));
        assertThat(drain(bitmap.iterator()), equalTo(List.of(low, high)));
        assertThat(bitmap, equalTo(LongBitmap.bitmapOf(low, high)));

        LongBitmap.PeekableIterator iterator = bitmap.iterator();
        iterator.advanceTo(1L << 32);
        assertThat(iterator.next(), equalTo(high));

        iterator = bitmap.iterator();
        iterator.advanceTo(3L << 32);
        assertThat(iterator.hasNext(), equalTo(false));
    }

    public void testEqualsAndHashCode() {
        LongBitmap a = LongBitmap.bitmapOf(1L, 1L << 32);
        LongBitmap b = LongBitmap.bitmapOf(1L, 1L << 32);
        LongBitmap c = LongBitmap.bitmapOf(1L);
        assertThat(a, equalTo(b));
        assertThat(a.hashCode(), equalTo(b.hashCode()));
        assertThat(a, not(equalTo(c)));
    }

    /**
     * Clients may send the same values with array, bitmap or run containers depending on whether
     * they called runOptimize. Those decode to equal bitmaps, so they must hash alike or the query
     * cache keeps them as separate entries.
     */
    public void testEqualBitmapsHashAlikeAcrossEncodings() throws IOException {
        List<long[]> ranges = List.of(
            new long[] { 1, 17 },
            new long[] { 1, 18 },
            new long[] { 1L << 32, (1L << 32) + 10_000 },
            new long[] { 5, 70_000 }
        );
        for (long[] range : ranges) {
            // Added one value at a time, the library keeps array and bitmap containers until runOptimize.
            Roaring64NavigableMap plain = new Roaring64NavigableMap();
            Roaring64NavigableMap optimized = new Roaring64NavigableMap();
            for (long value = range[0]; value < range[1]; value++) {
                plain.addLong(value);
                optimized.addLong(value);
            }
            assertTrue(optimized.runOptimize());
            LongBitmap a = LongBitmap.deserializePortable(serializePortable(plain));
            LongBitmap b = LongBitmap.deserializePortable(serializePortable(optimized));
            assertThat(a, equalTo(b));
            assertThat(a.hashCode(), equalTo(b.hashCode()));
        }
    }

    public void testDistinctSingletonsHashDifferently() {
        assertNotEquals(LongBitmap.bitmapOf(1L).hashCode(), LongBitmap.bitmapOf(2L).hashCode());
    }

    public void testSmallContainersHashInteriorValues() {
        LongBitmap first = LongBitmap.bitmapOf(0, 1, 1000);
        LongBitmap second = LongBitmap.bitmapOf(0, 2, 1000);
        assertNotEquals(first.hashCode(), second.hashCode());
    }

    private static byte[] serializePortable(Roaring64NavigableMap bitmap) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bitmap.serializePortable(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    public void testRamBytesUsedGrowsWithBitmap() {
        long[] many = new long[100_000];
        for (int i = 0; i < many.length; i++) {
            many[i] = i;
        }
        long smallBytes = LongBitmap.bitmapOf(1L, 2L, 3L).ramBytesUsed();
        long largeBytes = LongBitmap.bitmapOf(many).ramBytesUsed();
        assertThat(smallBytes, greaterThan(0L));
        assertThat(largeBytes, greaterThan(smallBytes));
    }

    /**
     * The query cache evicts by this estimate, so it must track the heap the bitmap really retains,
     * including the per-bucket and per-container objects that dominate sparse bitmaps.
     */
    public void testRamBytesUsedMatchesRetainedHeap() throws IOException {
        Roaring64NavigableMap sparse = new Roaring64NavigableMap();
        Roaring64NavigableMap dense = new Roaring64NavigableMap();
        Roaring64NavigableMap runs = new Roaring64NavigableMap();
        for (long high = 0; high < 200; high++) {
            sparse.addLong((high << 32) | randomIntBetween(0, Integer.MAX_VALUE));
            for (int container = 0; container < 3; container++) {
                long start = (high << 32) | ((long) container << 16);
                for (int low = 0; low < 6000; low++) {
                    dense.addLong(start + randomIntBetween(0, 0xFFFF));
                }
                runs.addRange(start + 10, start + randomIntBetween(100, 0xFFFF));
            }
        }
        runs.runOptimize();
        for (Roaring64NavigableMap reference : List.of(sparse, dense, runs)) {
            LongBitmap decoded = LongBitmap.deserializePortable(serializePortable(reference));
            LongBitmap built = LongBitmap.bitmapOf(reference.toArray());
            for (LongBitmap bitmap : List.of(decoded, built)) {
                long retained = RamUsageTester.ramUsed(bitmap);
                assertThat(bitmap.toString(), (double) bitmap.ramBytesUsed(), closeTo(retained, retained * 0.05));
            }
        }
    }

    public void testToString() {
        assertThat(LongBitmap.bitmapOf().toString(), containsString("cardinality=0"));
        String description = LongBitmap.bitmapOf(1L, 1L << 33).toString();
        assertThat(description, containsString("cardinality=2"));
        assertThat(description, containsString("first=1"));
        assertThat(description, containsString("last=" + (1L << 33)));
    }

}
