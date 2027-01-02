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

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

import java.util.OptionalDouble;
import java.util.function.DoubleBinaryOperator;
import java.util.function.LongBinaryOperator;

import static org.elasticsearch.exponentialhistogram.ExponentialScaleUtils.compareExponentiallyScaledValues;
import static org.elasticsearch.exponentialhistogram.ExponentialScaleUtils.reduceScale;

/**
 * Allows accumulating multiple {@link ExponentialHistogram} into a single one
 * while keeping the bucket count in the result below a given limit.
 */
public class ExponentialHistogramMerger implements Accountable, Releasable {
    // OpenTelemetry SDK default, we might make this configurable later
    public static final int DEFAULT_MAX_HISTOGRAM_BUCKETS = 320;

    private static final long BASE_SIZE = RamUsageEstimator.shallowSizeOfInstance(ExponentialHistogramMerger.class);

    public interface Factory extends Accountable, Releasable {

        /**
         * Creates a new {@link ExponentialHistogramMerger}.
         * All mergers created by this factory must not be used concurrently.
         */
        ExponentialHistogramMerger createMerger();

    }

    /**
     * The factory that created this merger.
     */
    private final MergerFactoryImpl factory;

    // Only structural changes need a second buffer, shared through the factory.
    @Nullable
    private FixedCapacityExponentialHistogram result;
    private boolean closed = false;

    /**
     * Creates a new factory with the OpenTelemetry SDK default bucket limit of
     * {@link ExponentialHistogramMerger#DEFAULT_MAX_HISTOGRAM_BUCKETS}.
     *
     * @param circuitBreaker the circuit breaker to use to limit memory allocations
     */
    public static Factory createFactory(ExponentialHistogramCircuitBreaker circuitBreaker) {
        return MergerFactoryImpl.create(DEFAULT_MAX_HISTOGRAM_BUCKETS, ExponentialHistogram.MAX_SCALE, circuitBreaker);
    }

    /**
     * Creates a new factory with the specified bucket limit.
     *
     * @param bucketLimit the maximum number of buckets the result histogram is allowed to have, must be at least 4
     * @param circuitBreaker the circuit breaker to use to limit memory allocations
     */
    public static Factory createFactory(int bucketLimit, ExponentialHistogramCircuitBreaker circuitBreaker) {
        return MergerFactoryImpl.create(bucketLimit, ExponentialHistogram.MAX_SCALE, circuitBreaker);
    }

    /**
     * Creates a new instance with the OpenTelemetry SDK default bucket limit of
     * {@link ExponentialHistogramMerger#DEFAULT_MAX_HISTOGRAM_BUCKETS}.
     *
     * @param circuitBreaker the circuit breaker to use to limit memory allocations
     */
    public static ExponentialHistogramMerger create(ExponentialHistogramCircuitBreaker circuitBreaker) {
        return create(DEFAULT_MAX_HISTOGRAM_BUCKETS, circuitBreaker);
    }

    /**
     * Creates a new instance with the specified bucket limit.
     *
     * @param bucketLimit the maximum number of buckets the result histogram is allowed to have, must be at least 4
     * @param circuitBreaker the circuit breaker to use to limit memory allocations
     */
    public static ExponentialHistogramMerger create(int bucketLimit, ExponentialHistogramCircuitBreaker circuitBreaker) {
        return createWithMaxScale(bucketLimit, ExponentialHistogram.MAX_SCALE, circuitBreaker);
    }

    public static ExponentialHistogramMerger createWithMaxScale(
        int bucketLimit,
        int maxScale,
        ExponentialHistogramCircuitBreaker circuitBreaker
    ) {
        try (var factory = MergerFactoryImpl.create(bucketLimit, maxScale, circuitBreaker)) {
            return factory.createMerger();
        }
    }

    static ExponentialHistogramMerger create(MergerFactoryImpl owningFactory) {
        owningFactory.circuitBreaker.adjustBreaker(BASE_SIZE);
        boolean success = false;
        ExponentialHistogramMerger merger = null;
        try {
            merger = new ExponentialHistogramMerger(owningFactory);
            success = true;
            return merger;
        } finally {
            if (success == false) {
                owningFactory.circuitBreaker.adjustBreaker(-BASE_SIZE);
            }
        }
    }

    private ExponentialHistogramMerger(MergerFactoryImpl owningFactory) {
        this.factory = owningFactory;
    }

    @Override
    public void close() {
        if (closed) {
            assert false : "ExponentialHistogramMerger closed multiple times";
        } else {
            closed = true;
            clear();
            factory.circuitBreaker.adjustBreaker(-BASE_SIZE);
            factory.notifyMergerClosed();
        }
    }

    @Override
    public long ramBytesUsed() {
        long size = BASE_SIZE;
        if (result != null) {
            size += result.ramBytesUsed();
        }
        return size;
    }

    /**
     * Returns the merged histogram and clears this merger.
     * The caller takes ownership of the returned histogram and must ensure that {@link #close()} is called.
     *
     * @return the merged histogram
     */
    public ReleasableExponentialHistogram getAndClear() {
        assert closed == false : "ExponentialHistogramMerger already closed";
        ReleasableExponentialHistogram retVal = (result == null) ? ReleasableExponentialHistogram.empty() : result;
        result = null;
        return retVal;
    }

    /**
     * Gets the current merged histogram without clearing this merger.
     * Note that the ownership of the returned histogram remains with this merger,
     * so the caller must not close it.
     * The returned histogram is only valid until the next call to {@link #add(ExponentialHistogram)}, or until the merger is closed.
     *
     * @return the current merged histogram
     */
    public ExponentialHistogram get() {
        assert closed == false : "ExponentialHistogramMerger already closed";
        return (result == null) ? ExponentialHistogram.empty() : result;
    }

    /**
     * Merges the given histogram into the current result.
     * Updating existing buckets avoids scanning the accumulator without buffering small inputs per group.
     *
     * @param toAdd the histogram to merge
     */
    public void add(ExponentialHistogram toAdd) {
        if (toAdd.isEmpty()) {
            return;
        }
        if (result != null && tryAddInPlace(result, toAdd)) {
            return;
        }
        ExponentialHistogram a = result == null ? ExponentialHistogram.empty() : result;
        setToMerged(a, toAdd);
    }

    /**
     * Fast path for merging {@code toAdd} into {@code target} in place when {@code toAdd} does not require
     * downscaling {@code target} or increasing its zero threshold. If a bucket of {@code toAdd} is not already
     * present in {@code target} (or overlaps its zero bucket), falls back to {@link #mergeRemaining} with the
     * unconsumed tail of {@code toAdd} and still returns {@code true} because the merge is complete.
     */
    private boolean tryAddInPlace(FixedCapacityExponentialHistogram target, ExponentialHistogram toAdd) {
        int scaleReduction = toAdd.scale() - target.scale();
        if (scaleReduction < 0 || target.scale() > factory.maxScale) {
            return false;
        }
        ZeroBucket targetZb = target.zeroBucket();
        if (toAdd instanceof CompressedExponentialHistogram compressed) {
            if (compressed.rawZeroThreshold() != 0.0) {
                return false;
            }
            long addedBucketCount = compressed.encodedData().tryAddInPlace(target, compressed, this);
            if (addedBucketCount < 0) {
                return true;
            }
            long toAddZeroCount = compressed.valueCount() - addedBucketCount;
            if (toAddZeroCount > 0) {
                target.setZeroBucket(targetZb.merge(ZeroBucket.minimalWithCount(toAddZeroCount)));
            }
            updateAggregates(target, toAdd);
            return true;
        }

        ZeroBucket toAddZb = toAdd.zeroBucket();
        if (toAddZb.count() > 0 && toAddZb.compareZeroThreshold(targetZb) > 0) {
            return false;
        }

        if (toAdd instanceof FixedCapacityExponentialHistogram src) {
            if (tryAddFixedCapacityRangeInPlace(target, src, false, scaleReduction, targetZb) == false) {
                return true;
            }
            if (tryAddFixedCapacityRangeInPlace(target, src, true, scaleReduction, targetZb) == false) {
                return true;
            }
        } else {
            if (tryAddIteratorRangeInPlace(target, toAdd, toAdd.negativeBuckets().iterator(), false, scaleReduction, targetZb) == false) {
                return true;
            }
            if (tryAddIteratorRangeInPlace(target, toAdd, toAdd.positiveBuckets().iterator(), true, scaleReduction, targetZb) == false) {
                return true;
            }
        }

        if (toAddZb.count() > 0) {
            target.setZeroBucket(targetZb.merge(toAddZb));
        }
        updateAggregates(target, toAdd);
        return true;
    }

    private boolean tryAddFixedCapacityRangeInPlace(
        FixedCapacityExponentialHistogram target,
        FixedCapacityExponentialHistogram src,
        boolean isPositive,
        int scaleReduction,
        ZeroBucket targetZb
    ) {
        int srcStart = src.rangeStartSlot(isPositive);
        int srcEnd = src.rangeEndSlot(isPositive);
        if (srcStart == srcEnd) {
            return true;
        }
        int targetScale = target.scale();
        int lo = target.rangeStartSlot(isPositive);
        int end = target.rangeEndSlot(isPositive);
        boolean checkFirst = targetZb.isMinimalThreshold() == false;
        boolean anyMutated = false;

        for (int i = srcStart; i < srcEnd; i++) {
            long idx = reduceScale(src.bucketIndexAt(i), scaleReduction);
            if (checkFirst) {
                checkFirst = false;
                if (compareExponentiallyScaledValues(idx, targetScale, targetZb.index(), targetZb.scale()) < 0) {
                    finishFixedCapacityFallback(target, src, isPositive, anyMutated, i, srcEnd);
                    return false;
                }
            }
            int slot = target.findBucketSlot(idx, lo, end);
            if (slot < 0) {
                finishFixedCapacityFallback(target, src, isPositive, anyMutated, i, srcEnd);
                return false;
            }
            target.addCountAtSlot(slot, src.bucketCountAt(i));
            anyMutated = true;
            lo = scaleReduction == 0 ? slot + 1 : slot;
        }

        if (anyMutated) {
            target.invalidateCachedCountsSum(isPositive);
        }
        return true;
    }

    private void finishFixedCapacityFallback(
        FixedCapacityExponentialHistogram target,
        FixedCapacityExponentialHistogram src,
        boolean isPositive,
        boolean anyMutated,
        int missedSlot,
        int srcEnd
    ) {
        if (anyMutated) {
            target.invalidateCachedCountsSum(isPositive);
        }
        CopyableBucketIterator remaining = src.iteratorFromSlot(missedSlot, srcEnd);
        if (isPositive) {
            mergeRemaining(target, src, ExponentialHistogram.empty().negativeBuckets().iterator(), remaining);
        } else {
            mergeRemaining(target, src, remaining, src.positiveBuckets().iterator());
        }
    }

    private boolean tryAddIteratorRangeInPlace(
        FixedCapacityExponentialHistogram target,
        ExponentialHistogram toAdd,
        CopyableBucketIterator it,
        boolean isPositive,
        int scaleReduction,
        ZeroBucket targetZb
    ) {
        if (it.hasNext() == false) {
            return true;
        }
        int targetScale = target.scale();
        int lo = target.rangeStartSlot(isPositive);
        int end = target.rangeEndSlot(isPositive);
        boolean checkFirst = targetZb.isMinimalThreshold() == false;
        boolean anyMutated = false;

        while (it.hasNext()) {
            long count = it.peekCount();
            if (count == 0) {
                it.advance();
                continue;
            }
            long idx = reduceScale(it.peekIndex(), scaleReduction);
            if (checkFirst) {
                checkFirst = false;
                if (compareExponentiallyScaledValues(idx, targetScale, targetZb.index(), targetZb.scale()) < 0) {
                    finishIteratorFallback(target, toAdd, isPositive, anyMutated, it);
                    return false;
                }
            }
            int slot = target.findBucketSlot(idx, lo, end);
            if (slot < 0) {
                finishIteratorFallback(target, toAdd, isPositive, anyMutated, it);
                return false;
            }
            target.addCountAtSlot(slot, count);
            anyMutated = true;
            lo = scaleReduction == 0 ? slot + 1 : slot;
            it.advance();
        }

        if (anyMutated) {
            target.invalidateCachedCountsSum(isPositive);
        }
        return true;
    }

    private void finishIteratorFallback(
        FixedCapacityExponentialHistogram target,
        ExponentialHistogram toAdd,
        boolean isPositive,
        boolean anyMutated,
        CopyableBucketIterator remaining
    ) {
        if (anyMutated) {
            target.invalidateCachedCountsSum(isPositive);
        }
        if (isPositive) {
            mergeRemaining(target, toAdd, ExponentialHistogram.empty().negativeBuckets().iterator(), remaining);
        } else {
            mergeRemaining(target, toAdd, remaining, toAdd.positiveBuckets().iterator());
        }
    }

    private static void updateAggregates(FixedCapacityExponentialHistogram target, ExponentialHistogram toAdd) {
        target.setSum(target.sum() + toAdd.sum());
        target.setMin(nanAwareAggregate(target.min(), toAdd.min(), Math::min));
        target.setMax(nanAwareAggregate(target.max(), toAdd.max(), Math::max));
    }

    private static void undoPrefix(
        FixedCapacityExponentialHistogram target,
        BucketIterator input,
        BucketIterator remaining,
        boolean positive
    ) {
        long stop = remaining.hasNext() ? remaining.peekIndex() : Long.MAX_VALUE;
        int reduction = input.scale() - target.scale();
        int start = target.rangeStartSlot(positive);
        int end = target.rangeEndSlot(positive);
        while (input.hasNext() && input.peekIndex() < stop) {
            if (input.peekCount() != 0) {
                int slot = target.findBucketSlot(reduceScale(input.peekIndex(), reduction), start, end);
                target.addCountAtSlot(slot, -input.peekCount());
            }
            input.advance();
        }
    }

    void mergeRemaining(
        FixedCapacityExponentialHistogram target,
        ExponentialHistogram toAdd,
        CopyableBucketIterator remainingNegB,
        CopyableBucketIterator remainingPosB
    ) {
        ZeroBucket zeroBucket = target.zeroBucket().merge(toAdd.zeroBucket());
        int maxBuckets = populatedBucketCount(target) + populatedBucketCount(toAdd);
        FixedCapacityExponentialHistogram buffer;
        try {
            buffer = factory.acquireBuffer(maxBuckets);
        } catch (RuntimeException e) {
            // Replay only on breaker failure so that successful merges need no undo buffer.
            undoPrefix(target, toAdd.negativeBuckets().iterator(), remainingNegB, false);
            if (remainingNegB.hasNext() == false) {
                undoPrefix(target, toAdd.positiveBuckets().iterator(), remainingPosB, true);
            }
            throw e;
        }
        try {
            buffer.setSum(target.sum() + toAdd.sum());
            buffer.setMin(nanAwareAggregate(target.min(), toAdd.min(), Math::min));
            buffer.setMax(nanAwareAggregate(target.max(), toAdd.max(), Math::max));

            mergeBucketsInto(
                zeroBucket,
                target.negativeBuckets().iterator(),
                target.positiveBuckets().iterator(),
                remainingNegB,
                remainingPosB,
                target.scale(),
                Long::sum,
                buffer,
                maxBuckets
            );
            FixedCapacityExponentialHistogram temp = result;
            result = buffer;
            buffer = temp;
        } finally {
            factory.releaseBuffer(buffer);
        }
    }

    public void setToMerged(ExponentialHistogram a, ExponentialHistogram b) {
        if (a.isEmpty() && b.isEmpty()) {
            clear();
            return;
        }
        CopyableBucketIterator posBucketsA = a.positiveBuckets().iterator();
        CopyableBucketIterator negBucketsA = a.negativeBuckets().iterator();
        CopyableBucketIterator posBucketsB = b.positiveBuckets().iterator();
        CopyableBucketIterator negBucketsB = b.negativeBuckets().iterator();

        ZeroBucket zeroBucket = a.zeroBucket().merge(b.zeroBucket());

        // Merging never increases the number of buckets, so the result has at most as many buckets as both inputs combined
        int maxBuckets = populatedBucketCount(a) + populatedBucketCount(b);
        FixedCapacityExponentialHistogram buffer = factory.acquireBuffer(maxBuckets);
        try {

            buffer.setSum(a.sum() + b.sum());
            buffer.setMin(nanAwareAggregate(a.min(), b.min(), Math::min));
            buffer.setMax(nanAwareAggregate(a.max(), b.max(), Math::max));

            int targetScale = Math.min(factory.maxScale, Math.min(a.scale(), b.scale()));

            mergeBucketsInto(zeroBucket, negBucketsA, posBucketsA, negBucketsB, posBucketsB, targetScale, Long::sum, buffer, maxBuckets);
            FixedCapacityExponentialHistogram temp = result;
            result = buffer;
            buffer = temp;
        } finally {
            factory.releaseBuffer(buffer);
        }
    }

    private static int populatedBucketCount(ExponentialHistogram histogram) {
        return histogram.negativeBuckets().bucketCount() + histogram.positiveBuckets().bucketCount();
    }

    private void mergeBucketsInto(
        ZeroBucket zeroBucket,
        CopyableBucketIterator negBucketsA,
        CopyableBucketIterator posBucketsA,
        CopyableBucketIterator negBucketsB,
        CopyableBucketIterator posBucketsB,
        int targetScale,
        LongBinaryOperator countCombineFunction,
        FixedCapacityExponentialHistogram output,
        int maxOutputBuckets
    ) {
        boolean canOverflow = maxOutputBuckets > output.getCapacity();
        DownscaleStats downscaleStats = canOverflow ? factory.downscaleStats : null;
        MergingBucketIterator positiveMerged = new MergingBucketIterator(
            canOverflow ? posBucketsA.copy() : posBucketsA,
            canOverflow ? posBucketsB.copy() : posBucketsB,
            targetScale,
            countCombineFunction
        );
        MergingBucketIterator negativeMerged = new MergingBucketIterator(
            canOverflow ? negBucketsA.copy() : negBucketsA,
            canOverflow ? negBucketsB.copy() : negBucketsB,
            targetScale,
            countCombineFunction
        );

        output.setZeroBucket(zeroBucket.collapseOverlappingBucketsForAll(positiveMerged, negativeMerged));

        // We might exceed our limit for the total number of buckets for the targetScale.
        // We try the merge optimistically, assuming that everything fits.
        // If we fail, we reduce the target scale to make everything fit and redo the merge

        output.resetBuckets(targetScale);
        if (downscaleStats != null) {
            downscaleStats.reset();
        }
        int overflowCount = putBuckets(output, negativeMerged, false, downscaleStats);
        overflowCount += putBuckets(output, positiveMerged, true, downscaleStats);

        if (overflowCount > 0) {
            assert canOverflow : "Unexpected overflow when maxOutputBuckets <= output capacity";
            // UDD-sketch approach: decrease the scale and retry.
            int reduction = downscaleStats.getRequiredScaleReductionToReduceBucketCountBy(overflowCount);
            targetScale -= reduction;
            output.resetBuckets(targetScale);
            positiveMerged = new MergingBucketIterator(posBucketsA, posBucketsB, targetScale, countCombineFunction);
            negativeMerged = new MergingBucketIterator(negBucketsA, negBucketsB, targetScale, countCombineFunction);

            output.setZeroBucket(zeroBucket.collapseOverlappingBucketsForAll(positiveMerged, negativeMerged));

            overflowCount = putBuckets(output, negativeMerged, false, null);
            overflowCount += putBuckets(output, positiveMerged, true, null);

            assert overflowCount == 0 : "Should never happen, the histogram should have had enough space";
        }
    }

    private static int putBuckets(
        FixedCapacityExponentialHistogram output,
        BucketIterator buckets,
        boolean isPositive,
        DownscaleStats downscaleStats
    ) {
        boolean collectDownScaleStatsOnNext = false;
        long prevIndex = 0;
        int overflowCount = 0;
        while (buckets.hasNext()) {
            if (buckets.peekCount() == 0) {
                // skip empty buckets which might occur when subtracting histograms
                buckets.advance();
                continue;
            }

            long idx = buckets.peekIndex();
            if (collectDownScaleStatsOnNext) {
                downscaleStats.add(prevIndex, idx);
            } else {
                collectDownScaleStatsOnNext = downscaleStats != null;
            }

            if (output.tryAddBucket(idx, buckets.peekCount(), isPositive) == false) {
                overflowCount++;
            }

            prevIndex = idx;
            buckets.advance();
        }
        return overflowCount;
    }

    private static double nanAwareAggregate(double a, double b, DoubleBinaryOperator aggregator) {
        if (Double.isNaN(a)) {
            return b;
        }
        if (Double.isNaN(b)) {
            return a;
        }
        return aggregator.applyAsDouble(a, b);
    }

    /**
     * Clears this merger and sets it to the histogram {@code a} minus the histogram {@code b}.
     * <p>
     * This method is intended to compute the delta between two cumulative histograms from the same time series,
     * where {@code a} is a later snapshot and {@code b} is an earlier snapshot.
     * In cumulative histograms, bucket counts only increase over time, which means that subtracting {@code b}
     * from {@code a} should never result in negative bucket counts. Note that this algorithm still is capable
     * of dealing with cases where the histograms seem to be cumulative ({@code a.count() >= b.count()}), but actually are not.
     * In this case the negative buckets will be clamped to a count of {@code 0} and the remaining populate buckets will
     * have their count scaled down to compensate for this.
     * <p>
     * The algorithm provides the following guarantees if the histograms are actually cumulative:
     * Given two exponential histograms {@code b} and {@code c}.
     * The histogram {@code a} is the result of merging the histograms {@code b} and {@code c}.
     * Then {@code a - b} will yield the histogram {@code c}, with the limitation that
     * <ul>
     *     <li>{@code a - b} might have a smaller scale (=less precision) than {@code c} (but no lower than the scale of {@code a})</li>
     *     <li>{@code a - b} might have a greater zero threshold than {@code c} (but not greater than the zero threshold of {@code a})</li>
     *     <li>{@code a - b} might not preserve the exact minimum / maximum of {@code c}, but will provide an estimate in that case</li>
     * </ul>
     * <p>
     * If the histograms are not cumulative, the following guarantees are provided instead:
     * <ul>
     *     <li>{@code result.valueCount()} will be exactly {@code a.valueCount() - b.valueCount()}</li>
     *     <li>{@code result.sum()} will be exactly {@code a.sum() - b.count()}</li>
     *     <li>{@code result.min()} and {@code result.max()} will be sane values (e.g. not outside the min/max values of the inputs)</li>
     *     <li>Each bucket in the result will correspond to input buckets where the
     *         count for {@code a} was greater than the count of {@code b}</li>
     * </ul>
     *
     * @param a the base histogram to subtract from
     * @param b the histogram to be subtracted
     *
     * @return true if the histograms were actually cumulative and the result is the exact difference, false
     * if the histograms were not cumulative and the result only provides the weaker guarantees explained above
     */
    public boolean setToDifference(ExponentialHistogram a, ExponentialHistogram b) {
        clear();
        if (b.isEmpty()) {
            // fast path, subtracting an empty histogram does nothing.
            this.add(a);
            return true;
        }

        long bValueCount = b.valueCount();
        long aValueCount = a.valueCount();
        if (aValueCount == bValueCount) {
            // fast path, we assume that the histograms are equal and that therefore the difference is zero (the empty histogram)
            // We use the other aggregates to verify that the histograms are actually equal (and therefore cumulative)
            // Note that there might be a tiny chance of a false positive here: The histograms might have equal aggregates
            // but different distribution of the counts across the buckets.
            // This is super unlikely in practice and the false positive also shouldn't matter
            return a.sum() == b.sum() && a.min() == b.min() && a.max() == b.max();
        }
        if (aValueCount < bValueCount) {
            throw new IllegalArgumentException(
                "Cannot subtract histograms (a-b), where a.count < b.count: " + aValueCount + " < " + bValueCount
            );
        }
        boolean isTrulyCumulative = true;
        if (a.scale() > b.scale()) {
            // cumulative histograms can only decrease their scale
            isTrulyCumulative = false;
        }
        if (a.min() > b.min()) {
            // the min of cumulative histogram can only decrease
            isTrulyCumulative = false;
        }
        if (a.max() < b.max()) {
            // the max of cumulative histogram can only decrease
            isTrulyCumulative = false;
        }
        if (a.zeroBucket().compareZeroThreshold(b.zeroBucket()) < 0) {
            // the zero threshold of a cumulative histogram can only increase
            isTrulyCumulative = false;
        }

        CopyableBucketIterator negBucketsB = b.negativeBuckets().iterator();
        CopyableBucketIterator posBucketsB = b.positiveBuckets().iterator();

        // adjust the zeroThreshold of B to match A, collapsing overlapping buckets into the zero bucket
        // For the lenient case where the histograms are not actually cumulative this means we might end up
        // decreasing the result zero threshold accidentally, but that doesn't affect the results too much
        ZeroBucket updatedZeroBucketB = a.zeroBucket()
            .withCount(b.zeroBucket().count())
            .collapseOverlappingBucketsForAll(negBucketsB, posBucketsB);

        // now we can subtract the zero buckets
        if (updatedZeroBucketB.compareZeroThreshold(a.zeroBucket()) != 0) {
            isTrulyCumulative = false;
            // After collapsing overlapping buckets, the zero threshold of B should match that of A if they are cumulative
        }

        long newZeroCount = Math.max(0, a.zeroBucket().count() - updatedZeroBucketB.count());
        ZeroBucket subtractedZeroBucket = a.zeroBucket().withCount(newZeroCount);

        LongBinaryOperator bucketDifferenceOperator = (aCount, bCount) -> {
            // Normally for cumulative histograms the bucket count can only increase, so we will never be negative when subtracting
            // However, as we are lenient here we need to handle this case, which we do by clamping negative buckets to 0
            // Later, we will scale all bucket counts uniformly so that we end up with (a.count() - b.count()) total count
            return Math.max(0L, aCount - bCount);
        };

        // Buckets only present in b are clamped to zero and dropped, so the result never has more buckets than a
        int maxBuckets = populatedBucketCount(a);
        FixedCapacityExponentialHistogram buffer = factory.acquireBuffer(maxBuckets);
        try {
            mergeBucketsInto(
                subtractedZeroBucket,
                a.negativeBuckets().iterator(),
                a.positiveBuckets().iterator(),
                negBucketsB,
                posBucketsB,
                Math.min(a.scale(), b.scale()),
                bucketDifferenceOperator,
                buffer,
                maxBuckets
            );

            // we might have clamped negative buckets away, so we need to scale down the remaining buckets to compensate for that
            long desiredTargetCount = aValueCount - bValueCount;
            if (desiredTargetCount != buffer.valueCount()) {
                isTrulyCumulative = false;
                buffer.scaleBucketCountsTo(desiredTargetCount);
            }

            buffer.setSum(a.sum() - b.sum());

            if (a.min() < b.min()) {
                // A was generated by adding new values to B. These new values included a new, smallest value
                // That implies that this is also the smallest value of the difference
                buffer.setMin(a.min());
            } else {
                // In this case we don't know the exact minimum anymore, we have to estimate it
                OptionalDouble estimatedMin = ExponentialHistogramUtils.estimateMin(
                    buffer.zeroBucket(),
                    buffer.negativeBuckets(),
                    buffer.positiveBuckets()
                );
                assert estimatedMin.isPresent()
                    : "The merged histogram should have at least one value, so the estimated minimum should be present";
                // The estimated minimum must lie within the cumulative min/max
                buffer.setMin(Math.clamp(estimatedMin.getAsDouble(), a.min(), a.max()));
            }

            // Same logic as for min
            if (a.max() > b.max()) {
                buffer.setMax(a.max());
            } else {
                OptionalDouble estimatedMax = ExponentialHistogramUtils.estimateMax(
                    buffer.zeroBucket(),
                    buffer.negativeBuckets(),
                    buffer.positiveBuckets()
                );
                assert estimatedMax.isPresent()
                    : "The merged histogram should have at least one value, so the estimated maximum should be present";
                // The estimated maximum must lie within the cumulative min/max
                buffer.setMax(Math.clamp(estimatedMax.getAsDouble(), a.min(), a.max()));
            }

            result = buffer;
            buffer = null;
        } finally {
            factory.releaseBuffer(buffer);
        }
        return isTrulyCumulative;
    }

    private void clear() {
        if (result != null) {
            factory.releaseBuffer(result);
            result = null;
        }
    }

}
