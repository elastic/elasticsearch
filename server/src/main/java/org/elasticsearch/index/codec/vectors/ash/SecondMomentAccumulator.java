/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.CheckedIntFunction;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.io.IOException;
import java.util.function.Consumer;

/**
 * The running sum of the second-moment matrices of a shard's flushes of one field, from which the W the shard's segments
 * share is learned, once, when the flushes cover a full training sample. See "Sharing across a shard's segments" in
 * {@link AshProjectionMatrix}.
 * <p>
 * Flushes add to it concurrently. Each builds its own second-moment matrix without holding the lock, which only guards
 * adding it to the sum and learning W.
 */
public final class SecondMomentAccumulator implements Accountable {

    private static final long SHALLOW_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(SecondMomentAccumulator.class);

    private final int originalDim;
    private final int requiredSampleSize;
    private final Consumer<AshProjectionMatrix> onLearned;
    // allocated by the first flush that adds to it, and released once W is learned or the accumulator is discarded
    private float[] sum;
    private int sampleSize;
    private boolean done;
    private AshProjectionMatrix learned;

    /**
     * @param originalDim        the field's vector dimensions
     * @param requiredSampleSize the vectors to add before W is learned
     * @param onLearned          called once with the learned W, by the flush that learned it, which uses it after the call
     */
    public SecondMomentAccumulator(int originalDim, int requiredSampleSize, Consumer<AshProjectionMatrix> onLearned) {
        this.originalDim = originalDim;
        this.requiredSampleSize = requiredSampleSize;
        this.onLearned = onLearned;
    }

    /**
     * Adds the second-moment matrix of up to the required sample of a flush's vectors, centered by cluster, to the sum, and
     * learns W from the sum with {@code quantizer} once it covers the required sample. Vectors without variance are not
     * added, nor those of a flush that {@code quantizer} learns a W from a full sample of itself.
     *
     * @return the learned W, the same for every flush that adds after it is learned; or {@code null} before it is, or if
     *         the accumulator was discarded first
     */
    AshProjectionMatrix add(
        AsymmetricHashingQuantizer quantizer,
        CheckedIntFunction<float[], IOException> vectors,
        int count,
        CheckedIntFunction<float[], IOException> centroids
    ) throws IOException {
        synchronized (this) {
            if (done) {
                return learned;
            }
        }
        if (quantizer.trainingSize(count, originalDim) >= requiredSampleSize) {
            // the flush learns W from a full sample itself
            return null;
        }
        int added = Math.min(count, requiredSampleSize);
        float[] secondMoment = quantizer.buildSecondMoment(vectors, count, centroids, originalDim, added);
        boolean noVariance = AsymmetricHashingQuantizer.trace(secondMoment, originalDim) <= 0;
        AshProjectionMatrix newlyLearned;
        synchronized (this) {
            if (done || noVariance) {
                return learned;
            }
            if (sum == null) {
                sum = new float[originalDim * originalDim];
            }
            ESVectorUtil.linearCombination(1f, secondMoment, 1f, sum);
            sampleSize += added;
            if (sampleSize < requiredSampleSize) {
                return null;
            }
            newlyLearned = quantizer.learnedFromSecondMoment(sum, sampleSize, originalDim).matrix();
            learned = newlyLearned;
            done = true;
            sum = null;
        }
        onLearned.accept(newlyLearned);
        return newlyLearned;
    }

    /** Releases the sum if W was not learned from it yet, as when another W is shared; later adds then return {@code null}. */
    public synchronized void discard() {
        done = true;
        sum = null;
    }

    /** The accumulator and its sum, from the first flush that adds to it until W is learned or it is discarded. */
    @Override
    public synchronized long ramBytesUsed() {
        return SHALLOW_RAM_BYTES_USED + (sum == null ? 0 : RamUsageEstimator.sizeOf(sum));
    }
}
