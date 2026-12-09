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
import org.roaringbitmap.longlong.PeekableLongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;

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
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        ByteArrayInputStream in = new ByteArrayInputStream(bytes);
        // deserializePortable, never deserialize: the latter reads Roaring64Bitmap's own layout, not
        // the cross-language format clients send.
        bitmap.deserializePortable(new DataInputStream(in));
        // The reader stops at the end of the bitmap and ignores anything after it. These bytes come
        // from a search request, so reject leftovers instead of silently accepting bitmap + garbage.
        if (in.available() != 0) {
            throw new IllegalArgumentException(
                "found " + in.available() + " trailing byte(s) after a valid 64-bit RoaringBitmap; the value is malformed"
            );
        }
        return new LongBitmap(bitmap);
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
