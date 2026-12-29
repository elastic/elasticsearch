/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.apache.lucene.util.NumericUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.roaringbitmap.ArrayContainer;
import org.roaringbitmap.BitmapContainer;
import org.roaringbitmap.CharIterator;
import org.roaringbitmap.Container;
import org.roaringbitmap.ContainerPointer;
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.RoaringArray;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.RunContainer;

import java.io.EOFException;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A 64-bit roaring bitmap that is safe to hand to a {@link org.apache.lucene.search.Query}, which
 * must be immutable because it is shared across concurrent per-segment search threads and cached.
 * <p>
 * Values are held as the portable wire format groups them: one 32-bit {@link RoaringBitmap} of low
 * halves per distinct high half, with the high halves in a sorted array. Holding the buckets
 * directly, rather than behind {@code Roaring64NavigableMap}, is what lets the iterator seek: that
 * class exposes neither a positioned iterator nor its buckets.
 * <p>
 * Values are ordered as unsigned longs, matching the wire format read by
 * {@link #deserializePortable}. Callers comparing them against signed longs from the index must
 * therefore reject bitmaps containing negative values; see {@link #hasNegativeValues()}.
 */
// TODO: back this with RoaringBitmap's Roaring64Bitmap once the library can seek past the last container
// (https://github.com/RoaringBitmap/RoaringBitmap/pull/932), report the heap a sparse bitmap retains
// (https://github.com/RoaringBitmap/RoaringBitmap/issues/258), and decode it without allocating more than Roaring64NavigableMap.
public final class LongBitmap implements BitmapValues {

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(LongBitmap.class);
    private static final long BUCKET_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(RoaringBitmap.class) + RamUsageEstimator
        .shallowSizeOfInstance(RoaringArray.class);
    private static final long ARRAY_CONTAINER_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(ArrayContainer.class);
    private static final long BITMAP_CONTAINER_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(BitmapContainer.class);
    private static final long RUN_CONTAINER_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(RunContainer.class);
    private static final int FULL_HASH_MAX_CARDINALITY = 16;

    // From the RoaringBitmap format spec; the library keeps these private.
    private static final int SERIAL_COOKIE_NO_RUNCONTAINER = 12346;
    private static final int SERIAL_COOKIE = 12347;
    private static final int NO_OFFSET_THRESHOLD = 4;
    private static final int ARRAY_CONTAINER_MAX_SIZE = 4096;
    private static final int BITMAP_CONTAINER_BYTES = 8192;

    /** High 32 bits of each bucket, ascending in unsigned order. */
    private final int[] highs;
    /** Low 32 bits of the values sharing {@code highs[i]}; never empty. */
    private final RoaringBitmap[] buckets;

    /*
     * Derived values are frozen at construction: they are O(buckets) or worse per call on a
     * structure the query cache probes repeatedly.
     */
    private final long cardinality;
    private final long first;
    private final long last;
    private final long ramBytesUsed;
    private final int hashCode;

    private LongBitmap(SortedMap<Integer, RoaringBitmap> bucketsByHigh) {
        // The portable bytes may legally contain a bucket whose 32-bit bitmap is empty.
        bucketsByHigh.values().removeIf(RoaringBitmap::isEmpty);
        this.highs = new int[bucketsByHigh.size()];
        this.buckets = new RoaringBitmap[highs.length];
        long cardinality = 0;
        long bucketBytes = 0;
        int hashCode = 0;
        int i = 0;
        for (Map.Entry<Integer, RoaringBitmap> entry : bucketsByHigh.entrySet()) {
            int high = entry.getKey();
            RoaringBitmap bucket = entry.getValue();
            highs[i] = high;
            buckets[i++] = bucket;
            int containers = bucket.getContainerCount();
            bucketBytes += BUCKET_SHALLOW_SIZE + arrayBytes((long) Character.BYTES * containers) + arrayBytes(
                (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * containers
            );
            int bucketHash = high;
            for (ContainerPointer pointer = bucket.getContainerPointer(); pointer.getContainer() != null; pointer.advance()) {
                Container container = pointer.getContainer();
                int containerCardinality = container.getCardinality();
                cardinality += containerCardinality;
                bucketBytes += ramBytesUsed(container, containerCardinality);
                bucketHash = hashContainer(31 * bucketHash + pointer.key(), container, containerCardinality);
            }
            hashCode = 31 * hashCode + bucketHash;
        }
        this.cardinality = cardinality;
        if (cardinality == 0) {
            this.first = 0;
            this.last = 0;
        } else {
            this.first = longFromHalves(highs[0], buckets[0].first());
            this.last = longFromHalves(highs[highs.length - 1], buckets[highs.length - 1].last());
        }
        this.ramBytesUsed = SHALLOW_SIZE + RamUsageEstimator.sizeOf(highs) + RamUsageEstimator.shallowSizeOf(buckets) + bucketBytes;
        // The query cache hashes its keys on every probe, so pay this once rather than per lookup.
        this.hashCode = hashCode;
    }

    /**
     * Counts the container and its backing array. {@link RoaringBitmap#getLongSizeInBytes()} counts only the payload, which in a
     * sparse bucket of a few values per container is a small part of the total. Assumes arrays sized
     * to their contents, as deserialization and {@link RoaringBitmap#trim()} leave them.
     */
    // TODO: use the library's figure once RoaringBitmap#getLongSizeInBytes() counts containers and their arrays
    // (https://github.com/RoaringBitmap/RoaringBitmap/issues/258).
    private static long ramBytesUsed(Container container, int cardinality) {
        if (container instanceof BitmapContainer) {
            return BITMAP_CONTAINER_SHALLOW_SIZE + arrayBytes(BitmapContainer.MAX_CAPACITY / Byte.SIZE);
        }
        if (container instanceof RunContainer) {
            // getArraySizeInBytes includes the run count, which the array does not hold.
            return RUN_CONTAINER_SHALLOW_SIZE + arrayBytes(container.getArraySizeInBytes() - Character.BYTES);
        }
        return ARRAY_CONTAINER_SHALLOW_SIZE + arrayBytes((long) Character.BYTES * cardinality);
    }

    private static long arrayBytes(long payload) {
        return RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + payload);
    }

    /**
     * Equal containers must hash alike across array, bitmap, and run encodings.
     */
    // TODO: use RoaringBitmap#hashCode() once it agrees across the array, bitmap and run encodings
    // (https://github.com/RoaringBitmap/RoaringBitmap/pull/878).
    private static int hashContainer(int hash, Container container, int cardinality) {
        hash = 31 * hash + cardinality;
        if (cardinality <= FULL_HASH_MAX_CARDINALITY) {
            for (CharIterator values = container.getCharIterator(); values.hasNext();) {
                hash = 31 * hash + values.next();
            }
            return hash;
        }
        hash = 31 * hash + container.first();
        return 31 * hash + container.last();
    }

    private static SortedMap<Integer, RoaringBitmap> newBuckets() {
        return new TreeMap<>(Integer::compareUnsigned);
    }

    private static long longFromHalves(int high, int low) {
        return ((long) high << 32) | (low & 0xFFFFFFFFL);
    }

    /**
     * Decodes the cross-language "portable" 64-bit format
     * (<a href="https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations">spec</a>):
     * an 8-byte little-endian bucket count, then per bucket a 4-byte little-endian key holding the
     * high 32 bits followed by a standard 32-bit RoaringBitmap serialization of the low 32 bits.
     * <p>
     * {@code Roaring64NavigableMap#serializePortable}, CRoaring's
     * {@code roaring64_bitmap_portable_serialize}, Go's {@code roaring64.Bitmap#WriteTo} and
     * pyroaring's {@code BitMap64#serialize} all emit these bytes. Java's plain
     * {@code Roaring64NavigableMap#serialize} does <em>not</em>: it writes a legacy layout unless the
     * class-wide static {@code SERIALIZATION_MODE} has been flipped, so Java clients must call
     * {@code serializePortable}.
     *
     * @throws IOException if the bytes are truncated or are not a valid serialized bitmap
     * @throws IllegalArgumentException if a valid bitmap is followed by trailing bytes
     */
    public static LongBitmap deserializePortable(byte[] bytes) throws IOException {
        return deserializePortable(bytes, 0, -1);
    }

    /**
     * Like {@link #deserializePortable(byte[])}, but only builds the buckets whose high 32 bits lie in
     * {@code [minHigh, maxHigh]}, compared as unsigned. Buckets holding negative values are always kept, so
     * {@link #hasNegativeValues()} reports them whatever the range.
     * <p>
     * Every bucket is validated in place, including container ordering and cardinalities. A malformed
     * request must fail independently of the shard range, which may reflect documents hidden by
     * document-level security.
     *
     * @throws IOException if the bytes are truncated or are not a valid serialized bitmap
     * @throws IllegalArgumentException if a valid bitmap is followed by trailing bytes
     */
    public static LongBitmap deserializePortable(byte[] bytes, int minHigh, int maxHigh) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        SortedMap<Integer, RoaringBitmap> bucketsByHigh = newBuckets();
        try {
            long bucketCount = buffer.getLong();
            if (bucketCount < 0) {
                throw new IOException("invalid bucket count " + bucketCount);
            }
            // As lenient as Roaring64NavigableMap: keys may arrive in any order, and a repeated key replaces
            // the bucket read before it.
            for (long i = 0; i < bucketCount; i++) {
                int high = buffer.getInt();
                int start = buffer.position();
                validateSerializedBitmap(buffer);
                if (keepsBucket(high, minHigh, maxHigh)) {
                    RoaringBitmap lows = new RoaringBitmap();
                    lows.deserialize(buffer.slice(start, buffer.position() - start));
                    bucketsByHigh.put(high, lows);
                }
            }
        } catch (BufferUnderflowException | IndexOutOfBoundsException | IllegalArgumentException e) {
            // ByteBuffer reports reading past the end as any of these; the library's own reader surfaces several.
            EOFException eof = new EOFException("truncated or malformed 64-bit RoaringBitmap");
            eof.initCause(e);
            throw eof;
        }
        // The reader stops at the end of the bitmap and ignores anything after it. These bytes come
        // from a search request, so reject leftovers instead of silently accepting bitmap + garbage.
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException(
                "found " + buffer.remaining() + " trailing byte(s) after a valid 64-bit RoaringBitmap; the value is malformed"
            );
        }
        return new LongBitmap(bucketsByHigh);
    }

    /**
     * Whether a bucket is decoded: its high half lies in {@code [minHigh, maxHigh]} compared as
     * unsigned, a range that is empty when {@code minHigh} is the greater, or it holds negative values,
     * which are kept so that {@link #hasNegativeValues()} reports them whatever the range.
     */
    private static boolean keepsBucket(int high, int minHigh, int maxHigh) {
        return high < 0 || (Integer.compareUnsigned(high, minHigh) >= 0 && Integer.compareUnsigned(high, maxHigh) <= 0);
    }

    /**
     * Validates and advances past one standard 32-bit RoaringBitmap without allocating containers.
     * Like the library's deserializer, reads the containers sequentially and ignores the optional offset table.
     * <p>
     * The library has no equivalent: {@link RoaringBitmap#deserialize(ByteBuffer)} leaves the buffer's
     * position unchanged, and {@code ImmutableRoaringBitmap} finds the end through the offset table,
     * which the deserializer ignores, so crafted bytes could be read differently by the two.
     */
    // TODO: use the library once it can validate and skip a serialized bitmap (https://github.com/RoaringBitmap/RoaringBitmap/pull/933)
    // and read portable bitmaps from a ByteBuffer (https://github.com/RoaringBitmap/RoaringBitmap/pull/934),
    // or decode only a range of high 32 bits (proposed in https://github.com/RoaringBitmap/RoaringBitmap/pull/934).
    private static void validateSerializedBitmap(ByteBuffer buffer) throws IOException {
        int cookie = buffer.getInt();
        boolean hasRuns = (cookie & 0xFFFF) == SERIAL_COOKIE;
        if (hasRuns == false && cookie != SERIAL_COOKIE_NO_RUNCONTAINER) {
            throw new IOException("I failed to find one of the right cookies. " + cookie);
        }
        int containers = hasRuns ? (cookie >>> 16) + 1 : buffer.getInt();
        if (containers < 0 || containers > (1 << 16)) {
            throw new IOException("invalid container count " + containers);
        }
        int runFlags = buffer.position();
        if (hasRuns) {
            skip(buffer, (containers + 7) / 8);
        }
        int descriptors = buffer.position();
        skip(buffer, 4 * containers);
        if (hasRuns == false || containers >= NO_OFFSET_THRESHOLD) {
            skip(buffer, 4 * containers);
        }
        int previousKey = -1;
        for (int k = 0; k < containers; k++) {
            int key = buffer.getChar(descriptors + 4 * k);
            if (key <= previousKey) {
                throw new IOException("container keys must be strictly increasing");
            }
            previousKey = key;
            int cardinality = 1 + buffer.getChar(descriptors + 4 * k + 2);
            if (hasRuns && (buffer.get(runFlags + k / 8) & (1 << (k % 8))) != 0) {
                validateRunContainer(buffer, cardinality);
            } else if (cardinality > ARRAY_CONTAINER_MAX_SIZE) {
                validateBitmapContainer(buffer, cardinality);
            } else {
                validateArrayContainer(buffer, cardinality);
            }
        }
    }

    private static void validateRunContainer(ByteBuffer buffer, int cardinality) throws IOException {
        int runs = buffer.getChar();
        if (runs == 0) {
            throw new IOException("run container without runs");
        }
        int previousEnd = -1;
        int count = 0;
        for (int i = 0; i < runs; i++) {
            int start = buffer.getChar();
            int end = start + buffer.getChar(); // The wire length excludes the first value.
            if (start <= previousEnd || end > Character.MAX_VALUE) {
                throw new IOException("invalid run bounds");
            }
            count += end - start + 1;
            previousEnd = end;
        }
        if (count != cardinality) {
            throw new IOException("run container cardinality mismatch");
        }
    }

    private static void validateBitmapContainer(ByteBuffer buffer, int cardinality) throws IOException {
        int count = 0;
        for (int i = 0; i < BITMAP_CONTAINER_BYTES / Long.BYTES; i++) {
            count += Long.bitCount(buffer.getLong());
        }
        if (count != cardinality) {
            throw new IOException("bitmap container cardinality mismatch");
        }
    }

    private static void validateArrayContainer(ByteBuffer buffer, int cardinality) throws IOException {
        int previous = -1;
        for (int i = 0; i < cardinality; i++) {
            int value = buffer.getChar();
            if (value <= previous) {
                throw new IOException("array container values must be strictly increasing");
            }
            previous = value;
        }
    }

    private static void skip(ByteBuffer buffer, int bytes) {
        if (bytes > buffer.remaining()) {
            throw new BufferUnderflowException();
        }
        buffer.position(buffer.position() + bytes);
    }

    /** Builds a bitmap holding {@code values}. */
    public static LongBitmap bitmapOf(long... values) {
        SortedMap<Integer, RoaringBitmap> bucketsByHigh = newBuckets();
        for (long value : values) {
            bucketsByHigh.computeIfAbsent((int) (value >>> 32), high -> new RoaringBitmap()).add((int) value);
        }
        // Growth leaves spare capacity that the size estimate does not count.
        bucketsByHigh.values().forEach(RoaringBitmap::trim);
        return new LongBitmap(bucketsByHigh);
    }

    @Override
    public boolean isEmpty() {
        return cardinality == 0;
    }

    @Override
    public long cardinality() {
        return cardinality;
    }

    /** The smallest value, in unsigned order. Undefined when the bitmap is empty. */
    @Override
    public long first() {
        return first;
    }

    /** The largest value, in unsigned order. Undefined when the bitmap is empty. */
    @Override
    public long last() {
        return last;
    }

    @Override
    public int bytesPerValue() {
        return Long.BYTES;
    }

    @Override
    public long decode(byte[] src, int offset) {
        return NumericUtils.sortableBytesToLong(src, offset);
    }

    @Override
    public void encodeFirst(byte[] dest) {
        NumericUtils.longToSortableBytes(first, dest, 0);
    }

    @Override
    public void encodeLast(byte[] dest) {
        NumericUtils.longToSortableBytes(last, dest, 0);
    }

    /**
     * Whether any value has its sign bit set. Since the bitmap orders values as unsigned,
     * {@link #last()} is the unsigned maximum, so a negative result there means at least one value
     * would sort differently as a signed long than the bitmap iterates it.
     */
    boolean hasNegativeValues() {
        return isEmpty() == false && last < 0;
    }

    /**
     * Always declines, which {@link BitmapValues#coversRange} permits.
     */
    @Override
    public boolean coversRange(long min, long max) {
        return false;
    }

    /** @return an iterator over the values, in ascending unsigned order */
    @Override
    public PeekableIterator iterator() {
        return new LongValuesIterator();
    }

    /** A forward-only iterator over the values in ascending unsigned order. */
    private final class LongValuesIterator implements PeekableIterator {

        private int bucket = -1;
        private PeekableIntIterator lows;
        private long next;
        private boolean hasNext;

        LongValuesIterator() {
            fetch();
        }

        @Override
        public boolean hasNext() {
            return hasNext;
        }

        @Override
        public long peek() {
            return next;
        }

        @Override
        public void encodePeek(byte[] dest) {
            NumericUtils.longToSortableBytes(next, dest, 0);
        }

        @Override
        public long next() {
            long value = next;
            fetch();
            return value;
        }

        /**
         * Compares as signed, which is only equivalent to the bitmap's unsigned order when every
         * value is non-negative — callers must have rejected bitmaps failing
         * {@link LongBitmap#hasNegativeValues()}. Under that precondition a negative {@code target}
         * is below every remaining value and correctly advances nothing.
         * <p>
         * Costs a binary search over the buckets plus a seek within one, however many values lie in
         * between; the seek within a bucket still passes over that bucket's intervening 16-bit
         * containers one by one. That matters when a large bitmap is matched against a segment holding
         * a narrow, high slice of the value space — the shape monotonically increasing ids produce.
         */
        @Override
        public void advanceTo(long target) {
            assert hasNegativeValues() == false : "seeking compares signed, so a bitmap with negative values must be rejected first";
            if (hasNext == false || next >= target) {
                return;
            }
            int targetHigh = (int) (target >>> 32);
            if (highs[bucket] != targetHigh) {
                // The non-negative-value precondition makes signed and unsigned high-half ordering identical.
                int found = Arrays.binarySearch(highs, bucket + 1, highs.length, targetHigh);
                if (found < 0) {
                    // No bucket for the target: resume at the start of the first one above it.
                    bucket = -found - 2;
                    lows = null;
                    fetch();
                    return;
                }
                bucket = found;
                lows = buckets[bucket].getIntIterator();
            }
            lows.advanceIfNeeded((int) target);
            fetch();
        }

        private void fetch() {
            while (lows == null || lows.hasNext() == false) {
                if (++bucket >= highs.length) {
                    hasNext = false;
                    return;
                }
                lows = buckets[bucket].getIntIterator();
            }
            hasNext = true;
            next = longFromHalves(highs[bucket], lows.next());
        }
    }

    /**
     * The bitmap dominates this object's footprint and can reach tens of megabytes. Reporting it lets
     * the query cache account for a cached entry's true size instead of treating it as negligible.
     */
    @Override
    public long ramBytesUsed() {
        return ramBytesUsed;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o instanceof LongBitmap other) {
            // Comparing the bitmaps walks every bucket, so rule out the common unequal case first
            // using the values already computed at construction.
            if (cardinality != other.cardinality || first != other.first || last != other.last) {
                return false;
            }
            return Arrays.equals(highs, other.highs) && Arrays.equals(buckets, other.buckets);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return hashCode;
    }

    @Override
    public String toString() {
        if (isEmpty()) {
            return "LongBitmap(cardinality=0)";
        }
        return "LongBitmap(cardinality=" + cardinality + ", first=" + first + ", last=" + last + ")";
    }
}
