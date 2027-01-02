/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.ConstantNullBlock;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.IntVectorBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.Vector;
import org.elasticsearch.core.Releasable;

import java.io.IOException;

/**
 * Applies some grouping function like {@code min} or {@code avg} to many values,
 * grouped into buckets.
 */
public interface GroupingAggregatorFunction extends Releasable {
    /**
     * Consume group ids to cause the {@link GroupingAggregatorFunction}
     * to group values at a particular position into a particular group.
     */
    interface AddInput extends Releasable {
        /**
         * Send a batch of group ids to the aggregator. The {@code groupIds}
         * may be offset from the start of the block to allow for sending chunks
         * of group ids.
         * <p>
         *     Any single position may be collected into arbitrarily many group
         *     ids. Often it's just one, but it's quite possible for a single
         *     position to be collected into thousands or millions of group ids.
         *     The {@code positionOffset} controls the start of the chunk of group
         *     ids contained in {@code groupIds}.
         * </p>
         * <p>
         *     It is possible for an input position to be cut into more than one
         *     chunk. In other words, it's possible for this method to be called
         *     multiple times with the same {@code positionOffset} and a
         *     {@code groupIds} {@linkplain Block} that contains thousands of
         *     values at a single positions.
         * </p>
         * <p>
         *     Finally, it's possible for a single position to be collected into
         *     <strong>groupIds</strong>. In that case it's positionOffset may
         *     be skipped entirely or the groupIds block could contain a
         *     {@code null} value at that position.
         * </p>
         * <p>
         *     This method delegates the processing to the other overloads for specific groupIds block types.
         * </p>
         * @param positionOffset offset into the {@link Page} used to build this
         *                       {@link AddInput} of these ids
         * @param groupIds {@link Block} of group id, some of which may be null
         *                 or multivalued
         */
        default void add(int positionOffset, IntBlock groupIds) {
            switch (groupIds) {
                case ConstantNullBlock ignored:
                    // No-op
                    break;
                case IntVectorBlock b:
                    add(positionOffset, b.asVector());
                    break;
                case IntArrayBlock b:
                    add(positionOffset, b);
                    break;
                case IntBigArrayBlock b:
                    add(positionOffset, b);
                    break;
                default:
                    throw new IllegalStateException("unexpected block type for groupIds: " + groupIds.getClass());
            }
        }

        /**
         * Implementation of {@link #add(int, IntBlock)} for a specific type of block.
         */
        void add(int positionOffset, IntArrayBlock groupIds);

        /**
         * Implementation of {@link #add(int, IntBlock)} for a specific type of block.
         */
        void add(int positionOffset, IntBigArrayBlock groupIds);

        /**
         * Send a batch of group ids to the aggregator. The {@code groupIds}
         * may be offset from the start of the block to allow for sending chunks
         * of group ids.
         * <p>
         *     See {@link #add(int, IntBlock)} for discussion on the offset. This
         *     method can only be called with blocks contained in a {@link Vector}
         *     which only allows a single value per position.
         * </p>
         * @param positionOffset offset into the {@link Page} used to build this
         *                       {@link AddInput} of these ids
         * @param groupIds {@link Vector} of group id, some of which may be null
         *                 or multivalued
         */
        void add(int positionOffset, IntVector groupIds);

        /**
         * Send a page of group ids that the hash already split into {@link GroupRuns runs}, which it does when equal keys
         * are adjacent often enough, for example when the grouping key is the field the index is sorted on. An
         * implementation can combine a whole run and touch its group's state once, instead of once per position.
         * <p>
         *     The runs are a statement about the shape of the ids, never about their order: a group may appear in many
         *     runs, and the result must equal what {@link #add(int, IntVector)} produces for the expanded ids. The default
         *     does exactly that. The one difference allowed is {@code SUM(int)}, which adds the total of a run to its group
         *     with one {@code addExact}, so a partial sum inside a run that would overflow the group's long, which needs a
         *     state close to the limit, is not reported. Everything else must give the same result: a sum of longs, for
         *     example, adds every value to the group in order so that it overflows at the same value as the row by row path.
         * </p>
         * @param positionOffset offset into the {@link Page} used to build this {@link AddInput} of the first run
         * @param runs the runs. They are only valid until this method returns.
         */
        default void addRuns(int positionOffset, GroupRuns runs) {
            try (IntVector groupIds = runs.toVector()) {
                add(positionOffset, groupIds);
            }
        }
    }

    /**
     * Prepare to process a single page of raw input.
     * <p>
     *     This should load the input {@link Block}s and check their types and
     *     select an optimal path and return that path as an {@link AddInput}.
     * </p>
     *  Returns {@code null} to opt out of the callback loop for this page entirely,
     *  e.g. when the values block is all-null and contributes nothing to the aggregation.
     */
    AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page);

    /**
     * Prepare to process a single page of intermediate input.
     * This should load the input {@link Block}s and check their types and
     * select an optimal path and return that path as an {@link AddInput}.
     *
     * Returns {@code null} to opt out of the callback loop for this page entirely,
     * e.g. when the values block is all-null and contributes nothing to the aggregation.
     */
    default AddInput prepareProcessIntermediateInputPage(SeenGroupIds seenGroupIds, Page page) {
        return new IntermediateAddInput(this, seenGroupIds, page);
    }

    record IntermediateAddInput(GroupingAggregatorFunction fn, SeenGroupIds seenGroupIds, Page page) implements AddInput {
        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {
            fn.addIntermediateInput(positionOffset, groupIds, page);
        }

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {
            fn.addIntermediateInput(positionOffset, groupIds, page);
        }

        @Override
        public void add(int positionOffset, IntVector groupIds) {
            fn.addIntermediateInput(positionOffset, groupIds, page);
        }

        @Override
        public void close() {

        }
    }

    /**
     * Call this to signal to the aggregation that the {@code selected}
     * parameter that's passed to {@link #prepareEvaluateIntermediate} or
     * {@link #prepareEvaluateFinal} may reference groups that haven't been
     * seen. This puts the underlying storage into a mode where it'll
     * track which group ids have been seen, even if that increases the
     * overhead.
     */
    void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds);

    /**
     * Add data produced by {@link #prepareEvaluateIntermediate}.
     */
    void addIntermediateInput(int positionOffset, IntArrayBlock groupIdVector, Page page);

    /**
     * Add data produced by {@link #prepareEvaluateIntermediate}.
     */
    void addIntermediateInput(int positionOffset, IntBigArrayBlock groupIdVector, Page page);

    /**
     * Add data produced by {@link #prepareEvaluateIntermediate}.
     */
    void addIntermediateInput(int positionOffset, IntVector groupIdVector, Page page);

    /**
     * View into the agg that's prepared to emit results. Built with a {@code selected} range.
     */
    interface PreparedForEvaluation extends Releasable {
        /**
         * Build a page of results.
         * @param blocks array to write the target blocks
         * @param offset offset into {@code blocks} to write the first block
         * @param selectedInPage The results to include in this page. This is a subset of the
         *                 {@code selected} set to the method that built this.
         */
        void evaluate(Block[] blocks, int offset, IntVector selectedInPage);

        @Override
        default void close() {}
    }

    /**
     * Prepare to build the intermediate results for this aggregation.
     * @param selected the groupIds that have been selected to be included in
     *                 the results. Always ascending.
     */
    PreparedForEvaluation prepareEvaluateIntermediate(IntVector selected, GroupingAggregatorEvaluationContext ctx);

    /**
     * Prepare to build the final results for this aggregation.
     * @param selected the groupIds that have been selected to be included in
     *                 the results. Always ascending.
     *
     * <p>This function is called in the coordinator node after all intermediate
     *    results have been gathered from the worker nodes, and aggregated into
     *    intermediate blocks.</p>
     */
    PreparedForEvaluation prepareEvaluateFinal(IntVector selected, GroupingAggregatorEvaluationContext ctx);

    /**
     * Selects the top-N groups from {@code selected}, ranked by this aggregation's values.
     * This method is optional and a grouping aggregation function can freely return the input {@code selected}.
     * The caller needs to release the returned selected in either case.
     *
     * @param selected      the groupIds that have been selected to be included in the results
     * @param limit         the N top values
     * @param asc           sorted ascending or descending?
     * @param hasTieBreaker when {@code true}, retain all groups tied at the rank-{@code limit} boundary
     *                      so downstream tie-breaker sort keys remain exact
     * @return a subset of {@code selected}
     */
    default IntVector selectTopN(IntVector selected, int limit, boolean asc, boolean hasTieBreaker) {
        selected.incRef();
        return selected;
    }

    /**
     * Hints that the function is about to receive group IDs less than {@code size}. Implementations may resize upfront
     * to avoid repeated growth, or ignore the hint entirely; callers must not rely on the capacity having changed.
     */
    default void maybeEnsureCapacity(int size) {

    }

    /** The number of blocks used by intermediate state. */
    int intermediateBlockCount();

    /**
     * Prepares this aggregation for periodic emit and returns whether its current state can be emitted before
     * {@code incomingPage} is processed.
     */
    default boolean prepareForPeriodicEmit(Page incomingPage) {
        return true;
    }

    /**
     * Whether this grouping aggregation function supports partitioning when running in the given mode
     */
    default boolean supportPartitioning(AggregatorMode mode) {
        return false;
    }

    /**
     * Whether the state this function keeps per group stays bounded however many values the group receives, so that
     * a frozen set of groups keeps accepting rows within a bounded working set: what a grouping aggregation that
     * spills to disk relies on, by freezing its groups and routing the rows of new groups to disk. A function whose
     * state grows with the values, a list of values, a top-N, a digest, is not, and the default says so: partitioning
     * is no proof of a bounded state, as {@code VALUES} shows. Wrappers answer for the function they wrap.
     */
    default boolean freezeEligible() {
        return false;
    }

    /**
     * Estimates memory held by this aggregator's grouping state for partitioning decisions.
     * Operators with low key counts and large per-group states include this alongside key memory.
     */
    default long estimatedStateBytesForPartitioning() {
        return 0L;
    }

    interface PartitionedState {
        /**
         * Whether every group of the given partition has value.
         */
        boolean hasAllValues(int partition);

        /**
         * Releases the given partition without waiting for the remaining ones.
         * One partition index must be released by one thread at a time,
         * but different partitions can be released by different threads.
         */
        void releasePartition(CircuitBreaker breaker, int partition);

        /**
         * Releases all remaining partitions of this partitioned state.
         * This must happen after all {@link #releasePartition} calls have completed.
         */
        void releaseAll(CircuitBreaker breaker);

        /**
         * Writes one partition's state, the {@code count} groups the keys of that partition say, so that the function
         * reads it back through {@link GroupingAggregatorFunction#readPartition} as a state holding that partition
         * alone. The default refuses: a family without a codec reports {@link #supportsPartitionCodec} false and keeps
         * its generations resident.
         */
        default void writePartition(int partition, int count, StreamOutput out) throws IOException {
            throw new UnsupportedOperationException(getClass().getSimpleName() + " has no partition codec");
        }
    }

    /**
     * Whether this function writes and reads back one partition of its state, which is what lets a generation of it
     * spill; false for a family without a codec, whose generations stay resident.
     */
    default boolean supportsPartitionCodec() {
        return false;
    }

    /**
     * Reads one partition written by {@link PartitionedState#writePartition}, into a state holding that partition
     * alone, charged to {@code breaker}; what comes back is what {@link #combinePartition} takes.
     */
    default PartitionedState readPartition(StreamInput in, int partition, CircuitBreaker breaker) throws IOException {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " has no partition codec");
    }

    /** Splits grouping aggregation state alongside partitioned hash keys. */
    interface PartitionSplitter extends PartitionedHashTable.PartitionSplitter {
        /** Finishes splitting and returns the partitioned aggregation state. */
        PartitionedState finish();
    }

    /**
     * Creates a splitter for this grouping aggregation state.
     * Callers must check {@link #supportPartitioning} first; otherwise this method throws {@link UnsupportedOperationException}.
     */
    default PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support partitioning");
    }

    /**
     * Combines one partition into this grouping aggregation state.
     * Callers must check {@link #supportPartitioning} first; otherwise this method throws {@link UnsupportedOperationException}.
     *
     * @param source     the partitioned state
     * @param partition  the partition to combine
     * @param appendOnly whether all destination IDs are new, consecutive, and in source order
     * @param dstIds     the destination group ID for each source value, with at least {@code length} entries
     * @param length     the number of source values to combine
     */
    default void combinePartition(PartitionedState source, int partition, boolean appendOnly, int[] dstIds, int length) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support partitioning");
    }

}
