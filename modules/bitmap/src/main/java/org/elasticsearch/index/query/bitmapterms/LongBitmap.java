/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.NumericUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.roaringbitmap.longlong.PeekableLongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.DataInput;
import java.io.EOFException;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * This wraps {@link Roaring64Bitmap} to make a 64-bit roaring bitmap safe to hand to a
 * {@link org.apache.lucene.search.Query}, which must be immutable because it is shared across
 * concurrent per-segment search threads and cached. Only read methods are exposed.
 * <p>
 * Values are ordered as unsigned longs, matching the wire format read by
 * {@link #deserializePortable}. Callers comparing them against signed longs from the index must
 * therefore reject bitmaps containing negative values; see {@link #hasNegativeValues()}.
 */
public final class LongBitmap implements BitmapValues {

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(LongBitmap.class);

    // From the RoaringBitmap format spec; the library keeps these private.
    private static final int SERIAL_COOKIE_NO_RUNCONTAINER = 12346;
    private static final int SERIAL_COOKIE = 12347;
    private static final int NO_OFFSET_THRESHOLD = 4;
    private static final int ARRAY_CONTAINER_MAX_SIZE = 4096;
    private static final int BITMAP_CONTAINER_BYTES = 8192;

    private final Roaring64Bitmap bitmap;

    /*
     * Derived values are frozen at construction: they are O(containers) per call on a structure the
     * query cache probes repeatedly.
     */
    private final long cardinality;
    private final long first;
    private final long last;
    private final long ramBytesUsed;
    private final int hashCode;

    private LongBitmap(Roaring64Bitmap bitmap) {
        this.bitmap = bitmap;
        this.cardinality = bitmap.getLongCardinality();
        if (cardinality == 0) {
            this.first = 0;
            this.last = 0;
        } else {
            this.first = bitmap.first();
            this.last = bitmap.last();
        }
        this.ramBytesUsed = SHALLOW_SIZE + bitmap.getLongSizeInBytes();
        // Hashes every container. The query cache hashes its keys on every probe, so pay this once
        // rather than per lookup.
        this.hashCode = bitmap.hashCode();
    }

    /**
     * Decodes the cross-language "portable" 64-bit format
     * (<a href="https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations">spec</a>):
     * an 8-byte little-endian bucket count, then per bucket a 4-byte little-endian key holding the
     * high 32 bits followed by a standard 32-bit RoaringBitmap serialization of the low 32 bits.
     * <p>
     * {@code Roaring64NavigableMap#serializePortable}, {@code Roaring64Bitmap#serializePortable},
     * CRoaring's {@code roaring64_bitmap_portable_serialize}, Go's {@code roaring64.Bitmap#WriteTo}
     * and pyroaring's {@code BitMap64#serialize} all emit these bytes, with bucket keys in ascending
     * order, which is the only order accepted here. Java's plain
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
     * {@code [minHigh, maxHigh]}, compared as unsigned. Every other bucket is stepped over using only
     * its container headers, so a caller that knows which values it can possibly match avoids
     * materialising the rest. Buckets holding negative values are always kept, so
     * {@link #hasNegativeValues()} reports them whatever the range.
     * <p>
     * Whatever the range, every bucket is checked for: a key above the previous one, a known cookie,
     * a container count from 0 to 65,536, container keys in ascending order, a run count of at least
     * one in every run container, and bytes for every container its headers declare, with nothing
     * left over. Like the library's own reader, it does not check container contents: that values are
     * sorted and unique, that a bitmap container's bits match its declared cardinality, or that runs
     * do not overlap. Such contents can match differently, or fail, on shards that keep the bucket.
     *
     * @throws IOException if the bytes are truncated or are not a valid serialized bitmap
     * @throws IllegalArgumentException if a valid bitmap is followed by trailing bytes
     */
    public static LongBitmap deserializePortable(byte[] bytes, int minHigh, int maxHigh) throws IOException {
        ByteBuffer kept = keptBuckets(bytes, minHigh, maxHigh);
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        try {
            // deserializePortable, never deserialize: the latter reads Roaring64Bitmap's own layout, not
            // the cross-language format clients send.
            bitmap.deserializePortable(new ByteBufferDataInput(kept));
        } catch (BufferUnderflowException e) {
            EOFException eof = new EOFException("truncated or malformed 64-bit RoaringBitmap");
            eof.initCause(e);
            throw eof;
        }
        return new LongBitmap(bitmap);
    }

    /**
     * Validates the whole of {@code bytes} and returns them in the same portable format, holding only
     * the buckets {@link #keepsBucket} keeps. The library's reader then builds just those, and has no
     * means of its own to step over a bucket without decoding it.
     */
    private static ByteBuffer keptBuckets(byte[] bytes, int minHigh, int maxHigh) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        // Start and end offsets of each kept bucket, key included, so the copy can be sized exactly.
        int[] keptRanges = new int[16];
        int keptBytes = 0;
        long keptCount = 0;
        long bucketCount;
        try {
            bucketCount = buffer.getLong();
            if (bucketCount < 0 || bucketCount > 0xFFFFFFFFL) {
                throw new IOException("invalid bucket count " + bucketCount);
            }
            long previousHigh = -1;
            for (long i = 0; i < bucketCount; i++) {
                int start = buffer.position();
                int high = buffer.getInt();
                if (Integer.toUnsignedLong(high) <= previousHigh) {
                    throw new IOException("bucket keys must be strictly increasing");
                }
                previousHigh = Integer.toUnsignedLong(high);
                // Walked whether kept or not, so a kept bucket passes the same checks, and fails the same
                // way, as a skipped one.
                skipSerializedBitmap(buffer);
                if (keepsBucket(high, minHigh, maxHigh)) {
                    keptRanges = ArrayUtil.grow(keptRanges, 2 * (int) keptCount + 2);
                    keptRanges[2 * (int) keptCount] = start;
                    keptRanges[2 * (int) keptCount + 1] = buffer.position();
                    keptBytes += buffer.position() - start;
                    keptCount++;
                }
            }
        } catch (BufferUnderflowException | IndexOutOfBoundsException | IllegalArgumentException e) {
            // ByteBuffer reports reading past the end as any of these.
            EOFException eof = new EOFException("truncated or malformed 64-bit RoaringBitmap");
            eof.initCause(e);
            throw eof;
        }
        // The library's reader stops at the end of the bitmap and ignores anything after it. These bytes
        // come from a search request, so reject leftovers instead of silently accepting bitmap + garbage.
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException(
                "found " + buffer.remaining() + " trailing byte(s) after a valid 64-bit RoaringBitmap; the value is malformed"
            );
        }
        if (keptCount == bucketCount) {
            return ByteBuffer.wrap(bytes);
        }
        ByteBuffer kept = ByteBuffer.allocate(Long.BYTES + keptBytes).order(ByteOrder.LITTLE_ENDIAN).putLong(keptCount);
        for (int i = 0; i < keptCount; i++) {
            int start = keptRanges[2 * i];
            kept.put(bytes, start, keptRanges[2 * i + 1] - start);
        }
        return kept.flip();
    }

    /**
     * Feeds {@link Roaring64Bitmap#deserializePortable}, which only reads a {@link DataInput}, straight
     * from memory. Through a {@code DataInputStream} every 16-bit value costs a {@code readFully} call,
     * which made decoding several times slower. Reads big-endian, as {@link DataInput} specifies.
     */
    private static final class ByteBufferDataInput implements DataInput {
        private final ByteBuffer buffer;

        ByteBufferDataInput(ByteBuffer buffer) {
            this.buffer = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
        }

        @Override
        public void readFully(byte[] b) {
            buffer.get(b);
        }

        @Override
        public void readFully(byte[] b, int off, int len) {
            buffer.get(b, off, len);
        }

        @Override
        public int skipBytes(int n) {
            int skipped = Math.min(Math.max(n, 0), buffer.remaining());
            buffer.position(buffer.position() + skipped);
            return skipped;
        }

        @Override
        public boolean readBoolean() {
            return buffer.get() != 0;
        }

        @Override
        public byte readByte() {
            return buffer.get();
        }

        @Override
        public int readUnsignedByte() {
            return Byte.toUnsignedInt(buffer.get());
        }

        @Override
        public short readShort() {
            return buffer.getShort();
        }

        @Override
        public int readUnsignedShort() {
            return Short.toUnsignedInt(buffer.getShort());
        }

        @Override
        public char readChar() {
            return buffer.getChar();
        }

        @Override
        public int readInt() {
            return buffer.getInt();
        }

        @Override
        public long readLong() {
            return buffer.getLong();
        }

        @Override
        public float readFloat() {
            return buffer.getFloat();
        }

        @Override
        public double readDouble() {
            return buffer.getDouble();
        }

        @Override
        public String readLine() {
            throw new UnsupportedOperationException("the portable format holds no text");
        }

        @Override
        public String readUTF() {
            throw new UnsupportedOperationException("the portable format holds no text");
        }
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
     * Advances past one standard 32-bit RoaringBitmap serialization by reading its headers and run
     * counts. Walks the containers the way the library's deserializer does rather than trusting the
     * optional offset table, so a skipped bucket is held to the same structural checks as a decoded one.
     * <p>
     * The library has no equivalent: {@link org.roaringbitmap.RoaringBitmap#deserialize(ByteBuffer)}
     * leaves the buffer's position unchanged, and {@code ImmutableRoaringBitmap} finds the end through
     * the offset table, which the deserializer ignores, so crafted bytes could be read differently by
     * the two.
     */
    private static void skipSerializedBitmap(ByteBuffer buffer) throws IOException {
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
        int previousKey = -1;
        for (int k = 0; k < containers; k++) {
            int key = buffer.getChar(descriptors + 4 * k);
            // The library's 64-bit reader rejects these, but only in the buckets it is given.
            if (key <= previousKey) {
                throw new IOException("container keys must be strictly increasing");
            }
            previousKey = key;
        }
        if (hasRuns == false || containers >= NO_OFFSET_THRESHOLD) {
            skip(buffer, 4 * containers);
        }
        for (int k = 0; k < containers; k++) {
            if (hasRuns && (buffer.get(runFlags + k / 8) & (1 << (k % 8))) != 0) {
                int runs = buffer.getChar();
                // No client writes a run container without runs. The library would silently drop it, but
                // it signals corrupt bytes, so it is rejected, alike on every shard.
                if (runs == 0) {
                    throw new IOException("run container without runs");
                }
                skip(buffer, 4 * runs);
            } else {
                int cardinality = 1 + buffer.getChar(descriptors + 4 * k + 2);
                skip(buffer, cardinality > ARRAY_CONTAINER_MAX_SIZE ? BITMAP_CONTAINER_BYTES : 2 * cardinality);
            }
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
        Roaring64Bitmap bitmap = Roaring64Bitmap.bitmapOf(values);
        return new LongBitmap(bitmap);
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
     * Always declines, which {@link BitmapValues#coversRange} permits, because {@link Roaring64Bitmap}
     * exposes no range-containment method.
     */
    @Override
    public boolean coversRange(long min, long max) {
        return false;
    }

    /** @return a iterator over the values, in ascending unsigned order */
    @Override
    public PeekableIterator iterator() {
        return new LongValuesIterator(bitmap.getLongIterator(), hasNegativeValues());
    }

    /** A forward-only iterator over a {@link LongBitmap}'s values in ascending unsigned order. */
    private static final class LongValuesIterator implements PeekableIterator {

        private final PeekableLongIterator values;
        private final boolean hasNegativeValues;

        LongValuesIterator(PeekableLongIterator values, boolean hasNegativeValues) {
            this.values = values;
            this.hasNegativeValues = hasNegativeValues;
        }

        @Override
        public boolean hasNext() {
            return values.hasNext();
        }

        @Override
        public long peek() {
            return values.peekNext();
        }

        @Override
        public void encodePeek(byte[] dest) {
            NumericUtils.longToSortableBytes(values.peekNext(), dest, 0);
        }

        @Override
        public long next() {
            return values.next();
        }

        /**
         * The library seeks in unsigned order, which only agrees with the signed order of the index
         * when every value is non-negative &mdash; callers must have rejected bitmaps failing
         * {@link LongBitmap#hasNegativeValues()}. Under that precondition a negative {@code target}
         * is below every remaining value and must advance nothing, where the library would read it
         * as a huge unsigned value and exhaust the iterator.
         */
        @Override
        public void advanceTo(long target) {
            assert hasNegativeValues == false : "seeking requires a bitmap without negative values";
            if (target > 0) {
                values.advanceIfNeeded(target);
                // RoaringBitmap (up to at least 1.6.32) leaves the iterator in place when the target lies
                // past its last container. Only that container's values can remain below the target, so
                // stepping over them finishes the seek, and costs nothing when the library got it right.
                while (values.hasNext() && values.peekNext() < target) {
                    values.next();
                }
            }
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
            return bitmap.equals(other.bitmap);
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
