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

import org.apache.lucene.util.RamUsageEstimator;

import java.util.OptionalLong;

/**
 * An implementation of a mutable {@link ExponentialHistogram} with a sparse, array-backed representation.
 * <br>
 * Consumers must ensure that if the histogram is mutated, all previously acquired {@link BucketIterator}
 * instances are no longer used.
 * <br>
 * This implementation is thread-safe for all operations provided via {@link ReleasableExponentialHistogram} and its superclasses,
 * as long as it is not mutated concurrently using any of the methods declared in addition in this class
 * (e.g. {@link #tryAddBucket(long, long, boolean)}).
 */
final class FixedCapacityExponentialHistogram extends AbstractExponentialHistogram implements ReleasableExponentialHistogram {

    static final long BASE_SIZE = RamUsageEstimator.shallowSizeOfInstance(FixedCapacityExponentialHistogram.class) + ZeroBucket.SHALLOW_SIZE
        + 2 * Buckets.SHALLOW_SIZE;

    // These arrays represent both the positive and the negative buckets.
    // To avoid confusion, we refer to positions within the array as "slots" instead of indices in this file
    // When we use term "index", we mean the exponential histogram bucket index.
    // They store all buckets for the negative range first, with the bucket indices in ascending order,
    // followed by all buckets for the positive range, also with their indices in ascending order.
    // This means we store all the negative buckets first, ordered by their boundaries in descending order (from 0 to -INF),
    // followed by all the positive buckets, ordered by their boundaries in ascending order (from 0 to +INF).
    private final long[] bucketIndices;
    private final long[] bucketCounts;

    private int bucketScale;

    private final Buckets negativeBuckets = new Buckets(false);

    private ZeroBucket zeroBucket;

    private final Buckets positiveBuckets = new Buckets(true);

    private double sum;
    private double min;
    private double max;

    private final ExponentialHistogramCircuitBreaker circuitBreaker;
    private boolean closed = false;

    static FixedCapacityExponentialHistogram create(int bucketCapacity, ExponentialHistogramCircuitBreaker circuitBreaker) {
        circuitBreaker.adjustBreaker(estimateSize(bucketCapacity));
        return new FixedCapacityExponentialHistogram(bucketCapacity, circuitBreaker);
    }

    /**
     * Creates an empty histogram with the given capacity and a {@link ZeroBucket#minimalEmpty()} zero bucket.
     * The scale is initialized to the maximum possible precision ({@link #MAX_SCALE}).
     *
     * @param bucketCapacity the maximum total number of positive and negative buckets this histogram can hold.
     */
    private FixedCapacityExponentialHistogram(int bucketCapacity, ExponentialHistogramCircuitBreaker circuitBreaker) {
        this.circuitBreaker = circuitBreaker;
        bucketIndices = new long[bucketCapacity];
        bucketCounts = new long[bucketCapacity];
        reset();
    }

    int getCapacity() {
        return bucketIndices.length;
    }

    /**
     * Resets this histogram to the same state as a newly constructed one with the same capacity.
     */
    void reset() {
        sum = 0;
        min = Double.NaN;
        max = Double.NaN;
        setZeroBucket(ZeroBucket.minimalEmpty());
        resetBuckets(MAX_SCALE);
    }

    /**
     * Removes all positive and negative buckets from this histogram and sets the scale to the given value.
     *
     * @param scale the scale to set for this histogram
     */
    void resetBuckets(int scale) {
        setScale(scale);
        negativeBuckets.reset();
        positiveBuckets.reset();
    }

    @Override
    public ZeroBucket zeroBucket() {
        return zeroBucket;
    }

    /**
     * Replaces the zero bucket of this histogram with the given one.
     * Callers must ensure that the given {@link ZeroBucket} does not
     * overlap with any of the positive or negative buckets of this histogram.
     *
     * @param zeroBucket the zero bucket to set
     */
    void setZeroBucket(ZeroBucket zeroBucket) {
        this.zeroBucket = zeroBucket;
    }

    @Override
    public double sum() {
        return sum;
    }

    void setSum(double sum) {
        this.sum = sum;
    }

    @Override
    public double min() {
        return min;
    }

    void setMin(double min) {
        this.min = min;
    }

    @Override
    public double max() {
        return max;
    }

    void setMax(double max) {
        this.max = max;
    }

    /**
     * Attempts to add a bucket to the positive or negative range of this histogram.
     * <br>
     * Callers must adhere to the following rules:
     * <ul>
     *     <li>All buckets for the negative values range must be provided before the first one from the positive values range.</li>
     *     <li>For both the negative and positive ranges, buckets must be provided with their indices in ascending order.</li>
     *     <li>It is not allowed to provide the same bucket more than once.</li>
     *     <li>It is not allowed to add empty buckets ({@code count <= 0}).</li>
     * </ul>
     *
     * If any of these rules are violated, this call will fail with an exception.
     * If the bucket cannot be added because the maximum capacity has been reached, the call will not modify the state
     * of this histogram and will return {@code false}.
     *
     * @param index      the index of the bucket to add
     * @param count      the count to associate with the given bucket
     * @param isPositive {@code true} if the bucket belongs to the positive range, {@code false} if it belongs to the negative range
     * @return {@code true} if the bucket was added, {@code false} if it could not be added due to insufficient capacity
     */
    boolean tryAddBucket(long index, long count, boolean isPositive) {
        assert index >= MIN_INDEX && index <= MAX_INDEX : "index must be in range [" + MIN_INDEX + ".." + MAX_INDEX + "]";
        assert isPositive || positiveBuckets.numBuckets == 0 : "Cannot add negative buckets after a positive bucket has been added";
        assert count > 0 : "Cannot add a bucket with empty or negative count";
        if (isPositive) {
            return positiveBuckets.tryAddBucket(index, count);
        } else {
            return negativeBuckets.tryAddBucket(index, count);
        }
    }

    int rangeStartSlot(boolean isPositive) {
        return isPositive ? negativeBuckets.numBuckets : 0;
    }

    int rangeEndSlot(boolean isPositive) {
        return isPositive ? negativeBuckets.numBuckets + positiveBuckets.numBuckets : negativeBuckets.numBuckets;
    }

    long bucketIndexAt(int slot) {
        return bucketIndices[slot];
    }

    long bucketCountAt(int slot) {
        return bucketCounts[slot];
    }

    void addCountAtSlot(int slot, long count) {
        bucketCounts[slot] += count;
    }

    void invalidateCachedCountsSum(boolean isPositive) {
        if (isPositive) {
            positiveBuckets.cachedCountsSum = null;
        } else {
            negativeBuckets.cachedCountsSum = null;
        }
    }

    CopyableBucketIterator iteratorFromSlot(int startSlot, int endSlot) {
        return BucketArrayIterator.create(bucketScale, bucketCounts, bucketIndices, startSlot, endSlot);
    }

    /**
     * Finds the slot of {@code index} in {@code bucketIndices[lo..end)}, or returns {@code -1} if absent.
     */
    int findBucketSlot(long index, int lo, int end) {
        if (lo >= end) {
            return -1;
        }
        long minIdx = bucketIndices[lo];
        if (index < minIdx) {
            return -1;
        }
        if (index == minIdx) {
            return lo;
        }
        long maxIdx = bucketIndices[end - 1];
        if (index > maxIdx) {
            return -1;
        }
        int len = end - lo;
        if (maxIdx - minIdx == len - 1) {
            return lo + (int) (index - minIdx);
        }
        // Galloping search from lo: O(log(gap)) when looking up sorted indices
        int step = 1;
        int prev = lo;
        int curr = lo + 1;
        while (curr < end && bucketIndices[curr] < index) {
            prev = curr;
            if (step >= end - lo) {
                curr = end;
                break;
            }
            step <<= 1;
            curr = lo + step;
        }
        int hi = curr < end ? curr : end - 1;
        if (bucketIndices[hi] == index) {
            return hi;
        }
        int left = prev + 1;
        int right = hi - 1;
        while (left <= right) {
            int mid = (left + right) >>> 1;
            long midVal = bucketIndices[mid];
            if (midVal < index) {
                left = mid + 1;
            } else if (midVal > index) {
                right = mid - 1;
            } else {
                return mid;
            }
        }
        return -1;
    }

    /**
     * Scales all bucket counts (negative, zero, positive) so that the total count equals the desired value.
     * <p>
     * Rounding is performed on cumulative counts rather than on individual buckets. This means that rounding
     * errors do not accumulate but are instead compensated by neighboring buckets: each bucket's scaled count
     * is derived as the difference between two rounded cumulative totals. As a result, individual bucket counts
     * may differ by up to 1 from the naively rounded value, but the overall total count is always exactly
     * {@code desiredTotalCount}.
     * <p>
     * Buckets whose count rounds to zero are pruned from the histogram.
     *
     * @param desiredTotalCount the exact total count the histogram should have after scaling
     */
    void scaleBucketCountsTo(long desiredTotalCount) {
        long currentCount = valueCount();
        if (currentCount == desiredTotalCount) {
            return;
        }
        negativeBuckets.cachedCountsSum = null;
        positiveBuckets.cachedCountsSum = null;

        double factor = 1.0 * desiredTotalCount / currentCount;
        assert Math.round(currentCount * factor) == desiredTotalCount
            : "factor is too imprecise to scale the counts to the desired total count";

        long unscaledCumulativeCount = 0;
        long scaledCumulativeCount = 0;

        boolean anyEmptyBuckets = false;

        // iterate from -Inf to 0
        for (int i = negativeBuckets.numBuckets - 1; i >= 0; i--) {
            unscaledCumulativeCount += bucketCounts[i];
            long targetCumulativeCount = Math.round(unscaledCumulativeCount * factor);
            bucketCounts[i] = targetCumulativeCount - scaledCumulativeCount;
            anyEmptyBuckets |= bucketCounts[i] == 0;
            assert bucketCounts[i] >= 0;
            scaledCumulativeCount = targetCumulativeCount;
        }

        unscaledCumulativeCount += zeroBucket.count();
        long targetCumulativeCount = Math.round(unscaledCumulativeCount * factor);
        long zbCount = targetCumulativeCount - scaledCumulativeCount;
        assert zbCount >= 0;
        zeroBucket = zeroBucket.withCount(zbCount);
        scaledCumulativeCount = targetCumulativeCount;

        // iterate from 0 to Inf
        for (int i = negativeBuckets.numBuckets; i < negativeBuckets.numBuckets + positiveBuckets.numBuckets; i++) {
            unscaledCumulativeCount += bucketCounts[i];
            targetCumulativeCount = Math.round(unscaledCumulativeCount * factor);
            bucketCounts[i] = targetCumulativeCount - scaledCumulativeCount;
            anyEmptyBuckets |= bucketCounts[i] == 0;
            assert bucketCounts[i] >= 0;
            scaledCumulativeCount = targetCumulativeCount;
        }

        if (anyEmptyBuckets) {
            pruneEmptyBuckets();
        }

        assert scaledCumulativeCount == desiredTotalCount;
    }

    private void pruneEmptyBuckets() {
        int writePos = 0;
        for (int i = 0; i < negativeBuckets.numBuckets; i++) {
            if (bucketCounts[i] > 0) {
                if (i != writePos) {
                    bucketCounts[writePos] = bucketCounts[i];
                    bucketIndices[writePos] = bucketIndices[i];
                }
                writePos++;
            }
        }
        int newNegativeBucketCount = writePos;
        for (int i = negativeBuckets.numBuckets; i < negativeBuckets.numBuckets + positiveBuckets.numBuckets; i++) {
            if (bucketCounts[i] > 0) {
                if (i != writePos) {
                    bucketCounts[writePos] = bucketCounts[i];
                    bucketIndices[writePos] = bucketIndices[i];
                }
                writePos++;
            }
        }
        int newPositiveBucketCount = writePos - newNegativeBucketCount;
        boolean negativeBucketsPruned = newNegativeBucketCount != negativeBuckets.numBuckets;
        if (negativeBucketsPruned) {
            negativeBuckets.numBuckets = newNegativeBucketCount;
            negativeBuckets.cachedCountsSum = null;
        }
        if (negativeBucketsPruned || newPositiveBucketCount != positiveBuckets.numBuckets) {
            positiveBuckets.numBuckets = newPositiveBucketCount;
            positiveBuckets.cachedCountsSum = null;
        }
    }

    @Override
    public boolean isEmpty() {
        return negativeBuckets.numBuckets == 0 && positiveBuckets.numBuckets == 0 && zeroBucket.count() == 0;
    }

    @Override
    public int scale() {
        return bucketScale;
    }

    void setScale(int scale) {
        assert scale >= MIN_SCALE && scale <= MAX_SCALE : "scale must be in range [" + MIN_SCALE + ".." + MAX_SCALE + "]";
        bucketScale = scale;
    }

    @Override
    public ExponentialHistogram.Buckets negativeBuckets() {
        return negativeBuckets;
    }

    @Override
    public ExponentialHistogram.Buckets positiveBuckets() {
        return positiveBuckets;
    }

    /**
     * @return the index of the last bucket added successfully via {@link #tryAddBucket(long, long, boolean)},
     * or {@link Long#MIN_VALUE} if no buckets have been added yet.
     */
    long getLastAddedBucketIndex() {
        if (positiveBuckets.numBuckets + negativeBuckets.numBuckets > 0) {
            return bucketIndices[negativeBuckets.numBuckets + positiveBuckets.numBuckets - 1];
        } else {
            return Long.MIN_VALUE;
        }
    }

    /**
     * @return true, if the last bucket added successfully via {@link #tryAddBucket(long, long, boolean)} was a positive one.
     */
    boolean wasLastAddedBucketPositive() {
        return positiveBuckets.numBuckets > 0;
    }

    @Override
    public void close() {
        if (closed) {
            assert false : "FixedCapacityExponentialHistogram closed multiple times";
        } else {
            closed = true;
            circuitBreaker.adjustBreaker(-ramBytesUsed());
        }
    }

    static long estimateSize(int bucketCapacity) {
        return BASE_SIZE + 2 * RamEstimationUtil.estimateLongArray(bucketCapacity);
    }

    @Override
    public long ramBytesUsed() {
        return estimateSize(bucketIndices.length);
    }

    private class Buckets implements ExponentialHistogram.Buckets {

        static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(Buckets.class);

        private final boolean isPositive;
        private int numBuckets;

        private record CachedCountsSum(int numBuckets, long countsSum) {}

        private CachedCountsSum cachedCountsSum;

        /**
         * @param isPositive true, if this object should represent the positive bucket range, false for the negative range
         */
        Buckets(boolean isPositive) {
            this.isPositive = isPositive;
            reset();
        }

        /**
         * @return the position of the first bucket of this set of buckets within {@link #bucketCounts} and {@link #bucketIndices}.
         */
        int startSlot() {
            return isPositive ? negativeBuckets.numBuckets : 0;
        }

        final void reset() {
            numBuckets = 0;
            cachedCountsSum = null;
        }

        boolean tryAddBucket(long index, long count) {
            int slot = startSlot() + numBuckets;
            assert numBuckets == 0 || bucketIndices[slot - 1] < index
                : "Histogram buckets must be added with their indices in ascending order";
            if (slot >= bucketCounts.length) {
                return false; // no more space
            }
            bucketIndices[slot] = index;
            bucketCounts[slot] = count;
            numBuckets++;
            return true;
        }

        @Override
        public CopyableBucketIterator iterator() {
            int start = startSlot();
            int limit = start + numBuckets;
            return BucketArrayIterator.create(bucketScale, bucketCounts, bucketIndices, start, limit);
        }

        @Override
        public CopyableBucketIterator reverseIterator() {
            int start = startSlot();
            int limit = start + numBuckets;
            return BucketArrayIterator.createReversed(bucketScale, bucketCounts, bucketIndices, start, limit);
        }

        @Override
        public OptionalLong maxBucketIndex() {
            if (numBuckets == 0) {
                return OptionalLong.empty();
            } else {
                return OptionalLong.of(bucketIndices[startSlot() + numBuckets - 1]);
            }
        }

        @Override
        public long valueCount() {
            // copy a reference to the field to avoid problems with concurrent updates
            CachedCountsSum cachedVal = cachedCountsSum;
            if (cachedVal != null && cachedVal.numBuckets == numBuckets) {
                return cachedVal.countsSum;
            }

            long countsSum = 0;
            int position = 0;
            if (cachedVal != null) {
                countsSum = cachedVal.countsSum;
                position = cachedVal.numBuckets;
            }

            int startSlot = startSlot();
            while (position < numBuckets) {
                countsSum += bucketCounts[startSlot + position];
                position++;
            }
            this.cachedCountsSum = new CachedCountsSum(position, countsSum);
            return countsSum;
        }

        @Override
        public int bucketCount() {
            return numBuckets;
        }
    }

}
