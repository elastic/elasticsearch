/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.SeenGroupIds;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.PartitionedAggregationBlock;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Releasable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Helper class for {@link ParallelHashAggregationOperator} to hold partitioned aggregation states.
 */
final class PartitionedHashAggregations extends AbstractRefCounted implements Releasable {
    private final CircuitBreaker globalBreaker;
    private final List<PartitionedKeyAndAggs> generations = new ArrayList<>();

    private final AtomicInteger nextPartition = new AtomicInteger();
    private final AtomicInteger completedPartitions = new AtomicInteger();

    /** Returned by {@link #claimPartition()} when every partition has been claimed. */
    static final int NO_MORE_PARTITION = Integer.MAX_VALUE;

    PartitionedHashAggregations(CircuitBreaker globalBreaker) {
        this.globalBreaker = globalBreaker;
    }

    /**
     * Claims the next partition to emit, or returns {@link #NO_MORE_PARTITION} if every partition has been claimed.
     */
    int claimPartition() {
        int p = nextPartition.getAndIncrement();
        return p < PartitionedHashTable.NUM_PARTITIONS ? p : NO_MORE_PARTITION;
    }

    boolean hasUncombinedPartitions() {
        return nextPartition.get() < PartitionedHashTable.NUM_PARTITIONS;
    }

    /**
     * Records that one partition has been fully emitted; returns true when this was the last one.
     */
    boolean completePartition() {
        return completedPartitions.incrementAndGet() == PartitionedHashTable.NUM_PARTITIONS;
    }

    void split(CircuitBreaker breaker, HashAggregationOperator op) {
        if (op.blockHash.numKeys() == 0) {
            return;
        }
        PartitionedKeyAndAggs partitioned = splitKeysAndAggs(breaker, op);
        synchronized (generations) {
            generations.add(partitioned);
        }
        op.clearCurrentBatch();
    }

    @Override
    public void close() {
        decRef();
    }

    @Override
    protected void closeInternal() {
        for (var gen : generations) {
            gen.releaseAll(globalBreaker);
        }
    }

    Combiner newCombiner(HashAggregationOperator op) {
        return new Combiner(op);
    }

    static PartitionedAggregationBlock splitToPartitionedBlock(CircuitBreaker breaker, HashAggregationOperator op) {
        int numKeys = op.blockHash.numKeys();
        PartitionedKeyAndAggs keysAndAggs = splitKeysAndAggs(breaker, op);
        try {
            var block = new PartitionedAggregationBlock(
                op.driverContext.blockFactory(),
                numKeys,
                keysAndAggs.keys,
                keysAndAggs.aggs.states
            );
            keysAndAggs = null;
            return block;
        } finally {
            if (keysAndAggs != null) {
                keysAndAggs.releaseAll(breaker);
            }
        }
    }

    private static PartitionedKeyAndAggs splitKeysAndAggs(CircuitBreaker breaker, HashAggregationOperator op) {
        PartitionedHashTable.PartitionedHashKeys partitionedKeys = null;
        MultiAggsPartitionSplitter aggSplitter = new MultiAggsPartitionSplitter(breaker, op.aggregators);
        try {
            partitionedKeys = ((PartitionedHashTable) op.blockHash).splitPartition(breaker, aggSplitter);
            PartitionedKeyAndAggs result = new PartitionedKeyAndAggs(partitionedKeys, aggSplitter.finishAll(breaker));
            partitionedKeys = null;
            return result;
        } finally {
            aggSplitter.release(breaker);
            if (partitionedKeys != null) {
                partitionedKeys.releaseAll(breaker);
            }
        }
    }

    /**
     * Receive partitioned output blocks from initial operators
     */
    void addPartitionedBlocks(List<PartitionedAggregationBlock> blocks) {
        // blocking but should be fast
        synchronized (generations) {
            for (PartitionedAggregationBlock block : blocks) {
                var keys = block.takeKeys();
                generations.add(new PartitionedKeyAndAggs(keys, new MultiAggsPartitionedState(block.takeAggs())));
            }
        }
    }

    /**
     * Combines one partition from every generation
     */
    final class Combiner implements Releasable {
        private final HashAggregationOperator op;
        private final CircuitBreaker breaker;
        private int[][] allGenIds = null;
        private boolean[] appendOnly;

        Combiner(HashAggregationOperator op) {
            this.op = op;
            this.breaker = op.driverContext.breaker();
        }

        boolean combine(int p) {
            final int numGens = generations.size();
            op.clearCurrentBatch();
            PartitionedBlockHash blockHash = (PartitionedBlockHash) op.blockHash;
            if (allGenIds == null) {
                allGenIds = new int[numGens][];
            }
            if (appendOnly == null) {
                appendOnly = new boolean[numGens];
            }
            // Combine keys from every generation first, then combine each aggregation across all generations.
            // This keeps accesses to the hash table and aggregation state cache-friendly.
            for (int g = 0; g < numGens; g++) {
                PartitionedKeyAndAggs partitioned = generations.get(g);
                var partitionedKeys = partitioned.keys;
                int numKeys = partitionedKeys.keysInPartition(p);
                ensureGenIds(g, numKeys);
                appendOnly[g] = blockHash.combinePartition(partitionedKeys, p, allGenIds[g]);
                op.rowsAddedInCurrentBatch += numKeys;
                partitionedKeys.releasePartition(breaker, p);
            }
            // now combine aggregations
            List<GroupingAggregator> aggregators = op.aggregators;
            final HashAggregationOperator.TopAggregation top = op.topAggregationForCombine();
            boolean[] needed = null;
            int combined = -1;
            // with a single aggregation there is nothing left to skip, so picking the top groups here would be wasted work
            if (top != null && numGens > 1 && aggregators.size() > 1) {
                combined = top.aggregatorIndex();
                // Only the top groups are emitted: combine the ordering aggregation for every group, pick the top groups,
                // then combine the other aggregations only for the generations that hold one of those groups.
                combineAggregator(aggregators.get(top.aggregatorIndex()).aggregatorFunction(), top.aggregatorIndex(), p, numGens, null);
                needed = generationsWithTopGroups(blockHash, aggregators.get(top.aggregatorIndex()).aggregatorFunction(), top, p, numGens);
            }
            for (int i = 0; i < aggregators.size(); i++) {
                if (i == combined) {
                    continue;
                }
                combineAggregator(aggregators.get(i).aggregatorFunction(), i, p, numGens, needed);
            }
            return true;
        }

        private void combineAggregator(GroupingAggregatorFunction aggregator, int i, int p, int numGens, boolean[] needed) {
            // If some group in any generation is missing a value we need to track groupIds
            for (int g = 0; g < numGens; g++) {
                if (generations.get(g).aggs.states[i].hasAllValues(p) == false) {
                    aggregator.selectedMayContainUnseenGroups(new SeenGroupIds.Empty());
                    break;
                }
            }
            aggregator.maybeEnsureCapacity(op.blockHash.numKeys() + 1);
            for (int g = 0; g < numGens; g++) {
                PartitionedKeyAndAggs keysAndAggs = generations.get(g);
                GroupingAggregatorFunction.PartitionedState agg = keysAndAggs.aggs.states[i];
                if (needed == null || needed[g]) {
                    aggregator.combinePartition(agg, p, appendOnly[g], allGenIds[g], keysAndAggs.keys.keysInPartition(p));
                }
                agg.releasePartition(breaker, p);
            }
        }

        /**
         * Returns, for each generation, whether it holds a value for one of the groups that will be emitted.
         * Returns null if every group will be emitted.
         */
        private boolean[] generationsWithTopGroups(
            PartitionedBlockHash blockHash,
            GroupingAggregatorFunction topAggregator,
            HashAggregationOperator.TopAggregation top,
            int p,
            int numGens
        ) {
            final int numKeys = blockHash.numKeys();
            final FixedBitSet topGroups;
            try (IntVector all = blockHash.nonEmpty(); IntVector selected = topAggregator.selectTopN(all, top.limit(), top.asc())) {
                if (selected.getPositionCount() >= numKeys) {
                    return null;
                }
                // group ids can be as large as numKeys: some hashes reserve id 0 for the null group
                topGroups = new FixedBitSet(numKeys + 1);
                for (int i = 0; i < selected.getPositionCount(); i++) {
                    topGroups.set(selected.getInt(i));
                }
            }
            boolean[] needed = new boolean[numGens];
            for (int g = 0; g < numGens; g++) {
                final int[] ids = allGenIds[g];
                final int n = generations.get(g).keys.keysInPartition(p);
                if (n == 0) {
                    continue;
                }
                if (appendOnly[g]) {
                    // the ids are the run [ids[0], ids[0] + n); only the first one is guaranteed to be filled in
                    final int first = ids[0];
                    final int next = first <= numKeys ? topGroups.nextSetBit(first) : DocIdSetIterator.NO_MORE_DOCS;
                    needed[g] = next < first + n;
                    continue;
                }
                for (int i = 0; i < n; i++) {
                    if (topGroups.get(ids[i])) {
                        needed[g] = true;
                        break;
                    }
                }
            }
            return needed;
        }

        private void ensureGenIds(int g, int numKeys) {
            int[] genIds = allGenIds[g];
            final int oldLength = genIds == null ? 0 : genIds.length;
            if (genIds == null || oldLength < numKeys) {
                final int newLength = ArrayUtil.oversize(numKeys, Integer.BYTES);
                breaker.addEstimateBytesAndMaybeBreak((long) (newLength - oldLength) * Integer.BYTES, "PartitionedHashAggregations");
                allGenIds[g] = new int[newLength];
            }
        }

        @Override
        public void close() {
            if (allGenIds != null) {
                long bytes = 0;
                for (int[] genIds : allGenIds) {
                    if (genIds != null) {
                        bytes += (long) genIds.length * Integer.BYTES;
                    }
                }
                breaker.addWithoutBreaking(-bytes, "PartitionedHashAggregations");
            }
        }
    }

    private record PartitionedKeyAndAggs(PartitionedHashTable.PartitionedHashKeys keys, MultiAggsPartitionedState aggs) {
        void releaseAll(CircuitBreaker breaker) {
            keys.releaseAll(breaker);
            aggs.releaseAll(breaker);
        }
    }

    private record MultiAggsPartitionedState(GroupingAggregatorFunction.PartitionedState[] states) {
        void releaseAll(CircuitBreaker breaker) {
            for (var state : states) {
                state.releaseAll(breaker);
            }
        }
    }

    private static class MultiAggsPartitionSplitter implements PartitionedHashTable.PartitionSplitter {
        final GroupingAggregatorFunction.PartitionSplitter[] splitters;

        MultiAggsPartitionSplitter(CircuitBreaker breaker, List<GroupingAggregator> aggregators) {
            this.splitters = new GroupingAggregatorFunction.PartitionSplitter[aggregators.size()];
            boolean success = false;
            try {
                for (int i = 0; i < splitters.length; i++) {
                    splitters[i] = aggregators.get(i).aggregatorFunction().createPartitioningSplitter(breaker);
                }
                success = true;
            } finally {
                if (success == false) {
                    release(breaker);
                }
            }
        }

        public MultiAggsPartitionedState finishAll(CircuitBreaker breaker) {
            GroupingAggregatorFunction.PartitionedState[] states = new GroupingAggregatorFunction.PartitionedState[splitters.length];
            boolean success = false;
            try {
                for (int i = 0; i < splitters.length; i++) {
                    states[i] = splitters[i].finish();
                }
                success = true;
            } finally {
                if (success == false) {
                    for (var state : states) {
                        if (state != null) {
                            state.releaseAll(breaker);
                        }
                    }
                }
            }
            return new MultiAggsPartitionedState(states);
        }

        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            for (var splitter : splitters) {
                splitter.split(firstId, shiftedIds, batchSize, batchPartitionCounts, partitionOffsets);
            }
        }

        @Override
        public void release(CircuitBreaker breaker) {
            for (int i = 0; i < splitters.length; i++) {
                var splitter = splitters[i];
                if (splitter != null) {
                    splitters[i] = null;
                    splitter.release(breaker);
                }
            }
        }
    }
}
