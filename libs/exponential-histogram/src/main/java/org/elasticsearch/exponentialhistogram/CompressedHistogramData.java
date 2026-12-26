/*
 * Copyright Elasticsearch B.V., and/or licensed to Elasticsearch B.V.
 * under one or more license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch B.V. licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 * This file is based on a modification of https://github.com/open-telemetry/opentelemetry-java which is licensed under the Apache 2.0 License.
 */

package org.elasticsearch.exponentialhistogram;

import org.apache.lucene.util.BitUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;

import static org.elasticsearch.exponentialhistogram.ExponentialHistogram.MAX_SCALE;
import static org.elasticsearch.exponentialhistogram.ExponentialHistogram.MIN_SCALE;
import static org.elasticsearch.exponentialhistogram.ExponentialScaleUtils.compareExponentiallyScaledValues;
import static org.elasticsearch.exponentialhistogram.ExponentialScaleUtils.reduceScale;

/**
 * Encodes the data of an exponential histogram in a compact format as byte array.
 * Note that some data of exponential histograms is stored outside of this array as separate doc values for better compression,
 * e.g. the zero threshold. This data is therefore not part of this encoding.
 **/
final class CompressedHistogramData {

    /*
     The encoding has the following format:
        - 1 byte: scale + flags
                  scale has a range of less than 64, so we can use the two remaining bits for flags
                  Currently the only flag is HAS_NEGATIVE_BUCKETS_FLAG, which indicates that there are negative buckets
                  If this flag is not set, we can skip encoding the length of the negative buckets and therefore save a
                  bit of space for this typical case.
        - VInt: (optional) length of encoded negative buckets in bytes, if HAS_NEGATIVE_BUCKETS_FLAG is set
        - byte[]: encoded negative buckets, details on the encoding below
        - byte[]: encoded positive buckets, details on the encoding below
     There is no end marker for the encoded buckets, therefore the total length of the encoded data needs to be known when decoding

     The following scheme is used to encode the negative and positive buckets:
        - if there are no buckets, the result is an empty array (byte[0])
        - write the index of the first bucket as ZigZag-VLong
        - write the count of the first bucket as ZigZag-VLong
        - for each remaining (non-empty) bucket:
           - if there was no empty bucket right before this bucket (the index of the bucket is exactly previousBucketIndex+1),
             write the count for the bucket as ZigZag-VLong
           - Otherwise there is at least one empty bucket between this one and the previous one.
             We compute the number of empty buckets as n=currentBucketIndex-previousIndex-1 and then write -n out as
             ZigZag-VLong followed by the count for the bucket as ZigZag-VLong. The negation is performed to allow to
             distinguish whether a value represents a bucket count (positive number) or the number of empty buckets (negative number)
             when decoding.

     While this encoding is designed for sparse histograms, it compresses well for dense histograms too.
     For fully dense histograms it effectively results in encoding the index of the first bucket, followed by just an array of counts.
     For sparse histograms it corresponds to an interleaved encoding of the bucket indices with delta compression and the bucket counts.
     Even mostly sparse histograms that have some dense regions profit from this encoding.
     */

    static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(CompressedHistogramData.class);

    private static final int SCALE_OFFSET = 11;
    private static final int HAS_NEGATIVE_BUCKETS_FLAG = 1 << 6; // = 64
    private static final int SCALE_MASK = 0x3F; // = 63
    static {
        // protection against changes to MIN_SCALE and MAX_SCALE messing with our encoding
        assert MIN_SCALE + SCALE_OFFSET >= 0;
        assert MAX_SCALE + SCALE_OFFSET <= SCALE_MASK;
    }

    private int scale;

    private byte[] encodedData;
    private int dataOffset;
    private int dataLength;
    private int negativeBucketsStart;
    private int negativeBucketsLength;
    private int positiveBucketsLength;

    void decode(BytesRef data) {
        this.encodedData = data.bytes;
        this.dataOffset = data.offset;
        this.dataLength = data.length;
        int pos = data.offset;
        int scaleWithFlags = data.bytes[pos++] & 0xFF;
        this.scale = (scaleWithFlags & SCALE_MASK) - SCALE_OFFSET;
        boolean hasNegativeBuckets = (scaleWithFlags & HAS_NEGATIVE_BUCKETS_FLAG) != 0;

        negativeBucketsLength = 0;
        if (hasNegativeBuckets) {
            byte b = data.bytes[pos++];
            long len = b & 0x7FL;
            if (b < 0) {
                int shift = 7;
                do {
                    b = data.bytes[pos++];
                    len |= (b & 0x7FL) << shift;
                    shift += 7;
                } while (b < 0);
            }
            negativeBucketsLength = (int) len;
        }

        negativeBucketsStart = pos;
        positiveBucketsLength = (data.offset + data.length) - (pos + negativeBucketsLength);
    }

    static void write(OutputStream output, int scale, BucketIterator negativeBuckets, BucketIterator positiveBuckets) throws IOException {
        assert scale >= MIN_SCALE && scale <= MAX_SCALE : "scale must be in range [" + MIN_SCALE + ", " + MAX_SCALE + "]";
        boolean hasNegativeBuckets = negativeBuckets.hasNext();
        int scaleWithFlags = (scale + SCALE_OFFSET);
        assert scaleWithFlags >= 0 && scaleWithFlags <= SCALE_MASK;
        if (hasNegativeBuckets) {
            scaleWithFlags |= HAS_NEGATIVE_BUCKETS_FLAG;
        }
        output.write((byte) scaleWithFlags);
        if (hasNegativeBuckets) {
            AccessibleByteArrayOutputStream temp = new AccessibleByteArrayOutputStream();
            BucketsDecoder.serializeBuckets(temp, negativeBuckets);
            writeVLong(temp.size(), output);
            output.write(temp.getBufferDirect(), 0, temp.size());
        }
        BucketsDecoder.serializeBuckets(output, positiveBuckets);
    }

    int scale() {
        return scale;
    }

    byte[] rawBytes() {
        return encodedData;
    }

    int rawOffset() {
        return dataOffset;
    }

    int rawLength() {
        return dataLength;
    }

    BucketsDecoder negativeBucketsDecoder() {
        return new BucketsDecoder(negativeBucketsStart, negativeBucketsLength);
    }

    BucketsDecoder positiveBucketsDecoder() {
        return new BucketsDecoder(negativeBucketsStart + negativeBucketsLength, positiveBucketsLength);
    }

    /**
     * Attempts to add all buckets of this compressed histogram into {@code target} in place without allocating iterators.
     *
     * @return the total bucket count added (&ge; 0) if all buckets existed in {@code target} and were added in place,
     *         or {@code -1} if a bucket could not be added in place and {@code merger.mergeRemaining} was invoked instead.
     */
    long tryAddInPlace(FixedCapacityExponentialHistogram target, CompressedExponentialHistogram toAdd, ExponentialHistogramMerger merger) {
        int targetScale = target.scale();
        int scaleReduction = this.scale - targetScale;
        assert scaleReduction >= 0;
        ZeroBucket targetZb = target.zeroBucket();
        boolean checkZeroOverlap = targetZb.isMinimalThreshold() == false;
        long addedValueCount = 0;

        if (negativeBucketsLength > 0) {
            long negAdded = tryAddRangeInPlace(
                target,
                toAdd,
                merger,
                negativeBucketsStart,
                negativeBucketsStart + negativeBucketsLength,
                false,
                targetScale,
                scaleReduction,
                targetZb,
                checkZeroOverlap
            );
            if (negAdded < 0) {
                return -1;
            }
            addedValueCount += negAdded;
        }

        if (positiveBucketsLength > 0) {
            int posStart = negativeBucketsStart + negativeBucketsLength;
            long posAdded = tryAddRangeInPlace(
                target,
                toAdd,
                merger,
                posStart,
                posStart + positiveBucketsLength,
                true,
                targetScale,
                scaleReduction,
                targetZb,
                checkZeroOverlap
            );
            if (posAdded < 0) {
                return -1;
            }
            addedValueCount += posAdded;
        }

        return addedValueCount;
    }

    private long tryAddRangeInPlace(
        FixedCapacityExponentialHistogram target,
        CompressedExponentialHistogram toAdd,
        ExponentialHistogramMerger merger,
        int startOffset,
        int limit,
        boolean isPositive,
        int targetScale,
        int scaleReduction,
        ZeroBucket targetZb,
        boolean checkZeroOverlap
    ) {
        AccessibleByteArrayStreamInput input = new AccessibleByteArrayStreamInput(encodedData, startOffset, limit - startOffset);
        long rawIndex = input.readZLong() - 1;
        int lo = target.rangeStartSlot(isPositive);
        int end = target.rangeEndSlot(isPositive);
        long addedCount = 0;
        boolean anyMutated = false;
        boolean checkFirst = checkZeroOverlap;

        while (input.available() > 0) {
            rawIndex++;
            long countOrSkip = input.readZLong();
            long count;
            if (countOrSkip < 0) {
                rawIndex += -countOrSkip;
                count = input.readZLong();
            } else {
                count = countOrSkip;
            }
            assert count > 0;

            long idx = reduceScale(rawIndex, scaleReduction);
            if (checkFirst) {
                checkFirst = false;
                if (compareExponentiallyScaledValues(idx, targetScale, targetZb.index(), targetZb.scale()) < 0) {
                    finishViaFallback(target, toAdd, merger, isPositive, anyMutated, rawIndex, count, input.getPosition(), limit);
                    return -1;
                }
            }

            int slot = target.findBucketSlot(idx, lo, end);
            if (slot < 0) {
                finishViaFallback(target, toAdd, merger, isPositive, anyMutated, rawIndex, count, input.getPosition(), limit);
                return -1;
            }

            target.addCountAtSlot(slot, count);
            anyMutated = true;
            addedCount += count;
            lo = scaleReduction == 0 ? slot + 1 : slot;
        }

        if (anyMutated) {
            target.invalidateCachedCountsSum(isPositive);
        }
        return addedCount;
    }

    private void finishViaFallback(
        FixedCapacityExponentialHistogram target,
        CompressedExponentialHistogram toAdd,
        ExponentialHistogramMerger merger,
        boolean isPositive,
        boolean anyMutated,
        long currentIndex,
        long currentCount,
        int nextPos,
        int limit
    ) {
        if (anyMutated) {
            target.invalidateCachedCountsSum(isPositive);
        }
        CopyableBucketIterator remaining = toAdd.wrapDecoder(new BucketsDecoder(currentIndex, currentCount, nextPos, limit));
        if (isPositive) {
            merger.mergeRemaining(target, toAdd, ExponentialHistogram.empty().negativeBuckets().iterator(), remaining);
        } else {
            merger.mergeRemaining(target, toAdd, remaining, toAdd.positiveBuckets().iterator());
        }
    }

    final class BucketsDecoder {

        private long currentIndex;
        /**
         * The count for the bucket this iterator is currently pointing at.
         * A value of {@code -1} is used to represent that the end has been reached.
         */
        private long currentCount;

        private final AccessibleByteArrayStreamInput bucketsStreamInput;

        private BucketsDecoder(int encodedBucketsStartOffset, int length) {
            if (length > 0) {
                bucketsStreamInput = new AccessibleByteArrayStreamInput(encodedData, encodedBucketsStartOffset, length);
                currentIndex = bucketsStreamInput.readZLong() - 1;
                currentCount = 0;
                advance();
            } else {
                bucketsStreamInput = null;
                // no data means we are iterating over an empty set of buckets
                markEndReached();
            }
        }

        private BucketsDecoder(long currentIndex, long currentCount, int nextPos, int limit) {
            this.currentIndex = currentIndex;
            this.currentCount = currentCount;
            this.bucketsStreamInput = new AccessibleByteArrayStreamInput(encodedData, nextPos, limit - nextPos);
        }

        private BucketsDecoder(BucketsDecoder toCopy) {
            if (toCopy.bucketsStreamInput != null) {
                int position = toCopy.bucketsStreamInput.getPosition();
                bucketsStreamInput = new AccessibleByteArrayStreamInput(
                    encodedData,
                    position,
                    toCopy.bucketsStreamInput.getLimit() - position
                );
            } else {
                bucketsStreamInput = null;
            }
            currentCount = toCopy.currentCount;
            currentIndex = toCopy.currentIndex;
        }

        BucketsDecoder copy() {
            return new BucketsDecoder(this);
        }

        private void markEndReached() {
            currentCount = -1;
        }

        boolean hasNext() {
            return currentCount != -1;
        }

        long peekCount() {
            assert currentCount != -1 : "End has already been reached";
            return currentCount;
        }

        long peekIndex() {
            assert currentCount != -1 : "End has already been reached";
            return currentIndex;
        }

        void advance() {
            assert currentCount != -1 : "End has already been reached";
            if (bucketsStreamInput.available() > 0) {
                currentIndex++;
                long countOrNumEmptyBuckets = bucketsStreamInput.readZLong();
                if (countOrNumEmptyBuckets < 0) {
                    // we have encountered a negative value, this means we "skip"
                    // the given amount of empty buckets
                    long numEmptyBuckets = -countOrNumEmptyBuckets;
                    currentIndex += numEmptyBuckets;
                    // after we have skipped empty buckets, we know that the next value is a non-empty bucket
                    currentCount = bucketsStreamInput.readZLong();
                } else {
                    currentCount = countOrNumEmptyBuckets;
                }
                assert currentCount > 0;
            } else {
                markEndReached();
            }
        }

        private static void serializeBuckets(OutputStream out, BucketIterator buckets) throws IOException {
            if (buckets.hasNext() == false) {
                return; // no buckets, therefore nothing to write
            }

            long firstIndex = buckets.peekIndex();
            writeZLong(firstIndex, out);
            writeZLong(buckets.peekCount(), out);
            buckets.advance();

            long prevIndex = firstIndex;

            while (buckets.hasNext()) {
                long index = buckets.peekIndex();
                long count = buckets.peekCount();

                long indexDelta = index - prevIndex;
                assert indexDelta > 0; // values must be sorted and unique
                assert count > 0;

                long numEmptyBucketsInBetween = indexDelta - 1;
                if (numEmptyBucketsInBetween > 0) {
                    writeZLong(-numEmptyBucketsInBetween, out);
                }
                writeZLong(count, out);

                buckets.advance();
                prevIndex = index;
            }
        }
    }

    private static class AccessibleByteArrayOutputStream extends ByteArrayOutputStream {

        byte[] getBufferDirect() {
            return buf;
        }

    }

    private static final class AccessibleByteArrayStreamInput {

        private final byte[] buf;
        private int pos;
        private final int limit;

        AccessibleByteArrayStreamInput(byte[] buf, int offset, int length) {
            this.buf = buf;
            this.pos = offset;
            this.limit = offset + length;
        }

        int getPosition() {
            return pos;
        }

        int getLimit() {
            return limit;
        }

        int available() {
            return limit - pos;
        }

        long readZLong() {
            return BitUtil.zigZagDecode(readVLong());
        }

        long readVLong() {
            byte b = buf[pos++];
            if (b >= 0) {
                return b;
            }
            long i = b & 0x7FL;
            b = buf[pos++];
            i |= (b & 0x7FL) << 7;
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            i |= (b & 0x7FL) << 14;
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            i |= (b & 0x7FL) << 21;
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            i |= (b & 0x7FL) << 28;
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            i |= (b & 0x7FL) << 35;
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            i |= (b & 0x7FL) << 42;
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            i |= (b & 0x7FL) << 49;
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            i |= ((b & 0x7FL) << 56);
            if (b >= 0) {
                return i;
            }
            b = buf[pos++];
            if (b != 0 && b != 1) {
                throw new IllegalStateException("Broken VLong detected");
            }
            i |= ((long) b) << 63;
            return i;
        }
    }

    private static void writeZLong(long i, OutputStream output) throws IOException {
        writeVLong(BitUtil.zigZagEncode(i), output);
    }

    private static void writeVLong(long i, OutputStream output) throws IOException {
        while ((i & ~0x7F) != 0) {
            output.write((byte) ((i & 0x7f) | 0x80));
            i >>>= 7;
        }
        output.write((byte) i);
    }
}
