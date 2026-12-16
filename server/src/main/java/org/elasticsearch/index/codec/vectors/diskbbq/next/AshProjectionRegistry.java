/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.apache.lucene.store.Directory;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.codec.vectors.ash.SecondMomentAccumulator;
import org.elasticsearch.index.store.ShardCodecState;
import org.elasticsearch.index.store.ShardCodecStateDirectory;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The W the segments of one shard share, per field, and until there is one, the sum of its flushes' samples that the next
 * merge learns it from. A completed sum stays pending, counted in {@link #ramBytesUsed}, until a merge of its field takes
 * it or a W is shared. State of the shard's {@link ShardCodecStateDirectory}; a writer whose directory isn't wrapped gets a
 * registry of its own, which shares nothing.
 *
 * <h2>Sharing across a shard's segments</h2>
 * The segments of a shard share one W per field, so that a search projects its query once (see
 * {@code QueryTransformCache}) and flushes skip learning W. Only a W learned from a full sample, with dimensionality
 * reduction, is shared.
 * <ul>
 *     <li>A flush uses the shared W if, on a sample of its vectors, W retains at least {@code 1 - retainedEnergyTolerance}
 *     (5%, experimental) of its recorded retained energy: 0.986-0.996 on Cohere, GIST and dbpedia, 0.51 after a shift between
 *     embedding models, see {@code AsymmetricHashingQuantizer#useSharedIfFits}. This costs well under 1% of learning W, as
 *     no second-moment matrix is built. A flush too small to learn W from uses the seeded projection, to store only the
 *     seed.</li>
 *     <li>A merge tries the shared W first, with the check above, then an input's, see
 *     {@code AsymmetricHashingQuantizer#reuseIfFits}.</li>
 *     <li>A flush or merge that rejects the shared W learns its own, which replaces it if learned from a full sample. A
 *     partial-sample W leaves it, as the segments it still fits keep using it and those it doesn't reject it too.</li>
 *     <li>The registry starts empty with every {@code Store}, as after a restart or relocation. The first full-sample W a
 *     flush or merge writes, or a merge learns from the flushes' sum (below), becomes shared: a merge reuses the W most of
 *     its inputs' vectors use, if it fits, and a flush learns one, onto which later merges move the older segments.</li>
 *     <li>Until a W is shared, the field's flushes sum their training samples into one second-moment matrix, see
 *     {@link SecondMomentAccumulator}. The sum starts with the first flush large enough to learn a W of its own, of at
 *     least twice as many vectors as projected dimensions: a shard that only ever flushes a few vectors at a time, as a
 *     small or quiet one, never holds a sum, at the cost of sharing no W learned from its flushes. Once the sum covers a
 *     full sample, the next merge of the field learns W from it, on its merge thread, so that no flush, nor the refresh
 *     waiting on it, waits for learning W. W becomes the shared W as soon as the merge has learned it, and the merge then
 *     checks it against its own vectors as it checks any shared W. Until then, flushes train as before. Refresh-driven
 *     flushes have a few hundred vectors per indexing thread, so none learns W from a full sample: without the sum, the
 *     first shared W would come from a merge of enough vectors, and every merge started before it would learn a W of its
 *     own, each of which a search projects its query with. W learned from the sum is rotated randomly: Procrustes
 *     iterations would need the vectors themselves, so flushes don't sum their samples when they are configured, nor
 *     without dimensionality reduction, where W is the seeded rotation.</li>
 *     <li>The sums and accumulators are reserved on the segment build breaker, and released when the shard goes inactive
 *     or its {@code Store} closes, see {@link #releaseTransientState}; the shared W is kept.</li>
 * </ul>
 */
final class AshProjectionRegistry implements ShardCodecState {

    private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(AshProjectionRegistry.class) + 3
        * RamUsageEstimator.shallowSizeOfInstance(ConcurrentHashMap.class);

    private final ConcurrentHashMap<String, AshProjectionMatrix> shared = new ConcurrentHashMap<>();
    // the flushes of a field without a shared W add to its accumulator, until a W is shared
    private final ConcurrentHashMap<String, SecondMomentAccumulator> accumulators = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Pending> pendingSums = new ConcurrentHashMap<>();

    /** A completed {@link SecondMomentAccumulator} sum, of a field that projects {@code originalDim} to {@code nDims}. */
    record PendingSum(SecondMomentAccumulator.Completed sum, int originalDim, int nDims) implements Pending {}

    /** A field's entry in {@link #pendingSums}: its sum, or the marker of a sum a merge took. */
    private sealed interface Pending permits PendingSum, Learning {}

    /** Marks a pending sum taken by a merge that is learning W from it. */
    private enum Learning implements Pending {
        INSTANCE
    }

    // whether this is the shard's registry, rather than one of a writer whose directory isn't wrapped
    private final boolean shardState;

    private AshProjectionRegistry(boolean shardState) {
        this.shardState = shardState;
    }

    /** Returns the registry of the shard that {@code directory}, a segment's {@code SegmentInfo.dir}, belongs to. */
    static AshProjectionRegistry of(Directory directory) {
        boolean shardState = ShardCodecStateDirectory.isWrapped(directory);
        return ShardCodecStateDirectory.getOrCreate(directory, AshProjectionRegistry.class, () -> new AshProjectionRegistry(shardState));
    }

    /** Returns the field's shared W, if it has one that projects {@code originalDim} to {@code nDims}. */
    Optional<AshProjectionMatrix> shared(String field, int originalDim, int nDims) {
        return Optional.ofNullable(shared.get(field)).filter(matrix -> hasShape(matrix, originalDim, nDims));
    }

    /**
     * Offers the W a segment of the field was just written with: it becomes the field's shared W if learned from at least
     * {@code requiredSampleSize} vectors and the field has none of its shape.
     *
     * @return the field's shared W of {@code matrix}'s shape, which another flush or merge may have shared first, or
     *         {@code matrix} if there is none
     */
    AshProjectionMatrix offer(String field, AshProjectionMatrix matrix, int requiredSampleSize) {
        if (shareable(matrix, requiredSampleSize)) {
            shared.compute(field, (f, current) -> current == null || sameShape(current, matrix) == false ? matrix : current);
            dropSum(field);
        }
        return shared(field, matrix.originalDim(), matrix.nDims()).orElse(matrix);
    }

    /**
     * Returns the field's {@link SecondMomentAccumulator}, started if it has none, while it has neither a shared W that
     * projects {@code originalDim} to {@code nDims} nor a pending sum; or empty. Its completed sum becomes the field's
     * pending sum, see {@link #takePendingSum}, and once any W is shared, the accumulator is discarded. An accumulator that
     * discards its sum, which has no variance, stays registered, so the field's flushes train as before, until a W is
     * shared by a merge or a large flush, which removes it, or the shard restarts. A new accumulator reserves its memory on
     * {@code breaker}. One the breaker refused stays registered too, holding nothing, and none is returned, so that under
     * sustained pressure the field's flushes train as before without reserving again, until {@link #releaseTransientState}
     * or a shared W removes it. A registry that isn't the shard's, whose directory
     * isn't wrapped, starts none: no other flush would add to it, and no merge would learn from its sum.
     */
    Optional<SecondMomentAccumulator> accumulator(
        String field,
        int originalDim,
        int nDims,
        int requiredSampleSize,
        CircuitBreaker breaker
    ) {
        if (shardState == false) {
            return Optional.empty();
        }
        // a W is shared, or a sum pending, before its field's accumulator is removed, so none is created after that
        return Optional.ofNullable(
            accumulators.compute(
                field,
                (f, current) -> current != null ? current
                    : shared(f, originalDim, nDims).isPresent() || pendingSums.containsKey(f) ? null
                    : newAccumulator(f, originalDim, nDims, requiredSampleSize, breaker)
            )
        ).filter(accumulator -> accumulator.refused() == false);
    }

    private SecondMomentAccumulator newAccumulator(
        String field,
        int originalDim,
        int nDims,
        int requiredSampleSize,
        CircuitBreaker breaker
    ) {
        AtomicReference<SecondMomentAccumulator> accumulator = new AtomicReference<>();
        accumulator.set(
            new SecondMomentAccumulator(
                field,
                originalDim,
                requiredSampleSize,
                sum -> completed(field, accumulator.get(), new PendingSum(sum, originalDim, nDims)),
                breaker
            )
        );
        return accumulator.get();
    }

    /** Returns the field's {@link SecondMomentAccumulator} if one was started ({@link #accumulator}) and is still registered. */
    Optional<SecondMomentAccumulator> startedAccumulator(String field) {
        return Optional.ofNullable(accumulators.get(field)).filter(accumulator -> accumulator.refused() == false);
    }

    /**
     * Makes the sum {@code accumulator} completed the field's pending sum and removes the accumulator, atomically with
     * {@link #accumulator}. Drops the sum if {@code accumulator} is no longer the field's (released, or a W was shared), or
     * if a W is shared meanwhile.
     */
    void completed(String field, SecondMomentAccumulator accumulator, PendingSum pending) {
        // set inside computeIfPresent, as checking the accumulator and handing its sum off must be atomic with accumulator()
        boolean[] handedOff = new boolean[1];
        // the sum is pending before the accumulator is removed, so no flush starts another
        accumulators.computeIfPresent(field, (f, current) -> {
            if (current != accumulator) {
                return current;
            }
            Pending previous = pendingSums.put(f, pending);
            assert previous == null : "a field's accumulator starts only without a pending sum";
            handedOff[0] = true;
            return null;
        });
        if (handedOff[0] == false) {
            pending.sum().close();
            return;
        }
        // a W shared meanwhile dropped the pending sums before this one was put
        if (shared(field, pending.originalDim(), pending.nDims()).isPresent() && pendingSums.remove(field, pending)) {
            pending.sum().close();
        }
    }

    /**
     * Takes the field's pending sum, if it has one of a field that projects {@code originalDim} to {@code nDims}, for a merge
     * to learn W from; only one merge gets it. A marker takes the sum's place while the merge learns W, so the field's
     * flushes start no new accumulator, until the merge shares a W ({@link #offer}) or calls {@link #abandonPendingSum}.
     * The merge closes the sum once it has learned from it, or failed to.
     */
    Optional<PendingSum> takePendingSum(String field, int originalDim, int nDims) {
        if (pendingSums.get(field) instanceof PendingSum pending
            && pending.originalDim() == originalDim
            && pending.nDims() == nDims
            && pendingSums.replace(field, pending, Learning.INSTANCE)) {
            return Optional.of(pending);
        }
        return Optional.empty();
    }

    /** Clears the marker of the field's sum that a merge took ({@link #takePendingSum}) without sharing a W. */
    void abandonPendingSum(String field) {
        pendingSums.remove(field, Learning.INSTANCE);
    }

    private void dropSum(String field) {
        SecondMomentAccumulator accumulator = accumulators.remove(field);
        if (accumulator != null) {
            accumulator.discard();
        }
        if (pendingSums.remove(field) instanceof PendingSum pending) {
            pending.sum().close();
        }
    }

    /**
     * Records that a flush or merge rejected {@code stale} for {@code replacement}: if {@code stale} is the field's shared W,
     * {@code replacement} replaces it if learned from at least {@code requiredSampleSize} vectors; if the shared W is another
     * one, or there is none, {@code replacement} is offered instead ({@link #offer}).
     */
    void replace(String field, AshProjectionMatrix stale, AshProjectionMatrix replacement, int requiredSampleSize) {
        if (shareable(replacement, requiredSampleSize)) {
            shared.compute(
                field,
                (f, current) -> current == null || current.id().equals(stale.id()) || sameShape(current, replacement) == false
                    ? replacement
                    : current
            );
            dropSum(field);
        }
    }

    /**
     * Discards the fields' accumulators and pending sums, releasing their reservations, and keeps their shared W. A sum a
     * merge took is released by the merge; a batch building is released when its build ends; and the flushes of a field
     * without a shared W start a new accumulator. Best effort: a sum completing concurrently may survive it; a merge or
     * close still releases it.
     */
    @Override
    public void releaseTransientState() {
        for (String field : accumulators.keySet()) {
            SecondMomentAccumulator accumulator = accumulators.remove(field);
            if (accumulator != null) {
                accumulator.discard();
            }
        }
        for (var entry : pendingSums.entrySet()) {
            if (entry.getValue() instanceof PendingSum pending && pendingSums.remove(entry.getKey(), pending)) {
                pending.sum().close();
            }
        }
    }

    private static boolean shareable(AshProjectionMatrix matrix, int requiredSampleSize) {
        return matrix.kind() == AshProjectionMatrix.Kind.LEARNED && matrix.trainingSampleSize() >= requiredSampleSize;
    }

    private static boolean sameShape(AshProjectionMatrix a, AshProjectionMatrix b) {
        return hasShape(a, b.originalDim(), b.nDims());
    }

    private static boolean hasShape(AshProjectionMatrix matrix, int originalDim, int nDims) {
        return matrix.originalDim() == originalDim && matrix.nDims() == nDims;
    }

    @Override
    public long ramBytesUsed() {
        long ramBytesUsed = BASE_RAM_BYTES_USED;
        for (AshProjectionMatrix matrix : shared.values()) {
            ramBytesUsed += RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + matrix.ramBytesUsed();
        }
        for (SecondMomentAccumulator accumulator : accumulators.values()) {
            ramBytesUsed += RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY + accumulator.ramBytesUsed();
        }
        for (Pending pending : pendingSums.values()) {
            ramBytesUsed += RamUsageEstimator.HASHTABLE_RAM_BYTES_PER_ENTRY;
            if (pending instanceof PendingSum pendingSum) {
                ramBytesUsed += RamUsageEstimator.sizeOf(pendingSum.sum().secondMoment());
            }
        }
        return ramBytesUsed;
    }
}
