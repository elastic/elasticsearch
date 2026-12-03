/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import static org.elasticsearch.compute.aggregation.GroupingAggregatorFunction.PartitionSplitter;

/**
 * Aggregator for `Min`, that works with BytesRef values.
 * Gets the smallest BytesRef value, based on its bytes natural order (Delegated to {@link BytesRef#compareTo}).
 */
@Aggregator({ @IntermediateState(name = "min", type = "BYTES_REF"), @IntermediateState(name = "seen", type = "BOOLEAN") })
@GroupingAggregator(supportsPartitioning = true)
class MinBytesRefAggregator {
    private static boolean isBetter(BytesRef value, BytesRef otherValue) {
        return value.compareTo(otherValue) < 0;
    }

    public static SingleState initSingle(DriverContext driverContext) {
        return new SingleState(driverContext.breaker());
    }

    public static void combine(SingleState state, BytesRef value) {
        state.add(value);
    }

    public static void combineIntermediate(SingleState state, BytesRef value, boolean seen) {
        if (seen) {
            combine(state, value);
        }
    }

    public static Block evaluateFinal(SingleState state, DriverContext driverContext) {
        return state.toBlock(driverContext);
    }

    public static GroupingState initGrouping(DriverContext driverContext) {
        return new GroupingState(driverContext.bigArrays(), driverContext.breaker());
    }

    public static void combine(GroupingState state, int groupId, BytesRef value) {
        state.add(groupId, value);
    }

    public static void combineIntermediate(GroupingState state, int groupId, BytesRef value, boolean seen) {
        if (seen) {
            state.add(groupId, value);
        }
    }

    /**
     * Wraps the generated input for a page of values without nulls or multivalues, so that group ids that arrive as
     * {@link GroupRuns runs} read and write the state once per run instead of once per row. The state of a group lives in a
     * separate allocation, so with many groups every touch of it is a cache miss, while the values of one run sit next to each
     * other in the page. A run is reduced to its smallest value first, and only that value meets the state.
     */
    public static GroupingAggregatorFunction.AddInput wrapAddInput(
        GroupingAggregatorFunction.AddInput delegate,
        GroupingState state,
        BytesRefVector values
    ) {
        return new GroupingAggregatorFunction.AddInput() {
            // A value that straddles pages is copied into the buffer of the BytesRef it is read into, and a large one reuses that
            // buffer on the next read. So the best value so far needs a BytesRef of its own, swapped with the one being read into
            // when a better value is found, rather than being a view of a scratch that the next read would overwrite.
            private BytesRef best = new BytesRef();
            private BytesRef candidate = new BytesRef();

            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                delegate.add(positionOffset, groupIds);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                delegate.add(positionOffset, groupIds);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                delegate.add(positionOffset, groupIds);
            }

            @Override
            public void addRuns(int positionOffset, GroupRuns runs) {
                for (int run = 0; run < runs.runCount(); run++) {
                    int start = positionOffset + runs.start(run);
                    int end = positionOffset + runs.end(run);
                    // The values only point into the page where they can, so nothing is copied until one reaches the state
                    values.getBytesRef(start, best);
                    for (int p = start + 1; p < end; p++) {
                        BytesRef v = values.getBytesRef(p, candidate);
                        if (isBetter(v, best)) {
                            BytesRef swap = best;
                            best = candidate;
                            candidate = swap;
                        }
                    }
                    state.add(runs.groupId(run), best);
                }
            }

            @Override
            public void close() {
                Releasables.close(delegate);
            }
        };
    }

    public static Block evaluateFinal(GroupingState state, IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return state.toBlock(selected, ctx.driverContext());
    }

    public static class GroupingState implements GroupingAggregatorState {
        private final BytesRefArrayState internalState;

        private GroupingState(BigArrays bigArrays, CircuitBreaker breaker) {
            this.internalState = new BytesRefArrayState(bigArrays, breaker, "min_bytes_ref_grouping_aggregator");
        }

        public void add(int groupId, BytesRef value) {
            if (internalState.hasValue(groupId) == false || isBetter(value, internalState.get(groupId))) {
                internalState.set(groupId, value);
            }
        }

        public void toIntermediate(Block[] blocks, int offset, IntVector selected, DriverContext driverContext) {
            internalState.toIntermediate(blocks, offset, selected, driverContext);
        }

        Block toBlock(IntVector selected, DriverContext driverContext) {
            return internalState.toValuesBlock(selected, driverContext);
        }

        void ensureCapacity(int size) {
            internalState.ensureCapacity(size);
        }

        PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
            return internalState.createPartitioningSplitter(breaker);
        }

        BytesRefSequence partitionValues(GroupingAggregatorFunction.PartitionedState source, int partition) {
            return internalState.partitionValues(source, partition);
        }

        boolean[] partitionSeen(GroupingAggregatorFunction.PartitionedState source, int partition) {
            return internalState.partitionSeen(source, partition);
        }

        void appendPartition(BytesRefSequence src, int firstId, int length) {
            internalState.appendPartition(src, firstId, length);
        }

        @Override
        public void enableGroupIdTracking(SeenGroupIds seen) {
            internalState.enableGroupIdTracking(seen);
        }

        @Override
        public void close() {
            Releasables.close(internalState);
        }
    }

    public static class SingleState implements AggregatorState {
        private final BreakingBytesRefBuilder internalState;
        private boolean seen;

        private SingleState(CircuitBreaker breaker) {
            this.internalState = new BreakingBytesRefBuilder(breaker, "min_bytes_ref_aggregator");
            this.seen = false;
        }

        public void add(BytesRef value) {
            if (seen == false || isBetter(value, internalState.bytesRefView())) {
                seen = true;

                internalState.grow(value.length);
                internalState.setLength(value.length);

                System.arraycopy(value.bytes, value.offset, internalState.bytes(), 0, value.length);
            }
        }

        @Override
        public void toIntermediate(Block[] blocks, int offset, DriverContext driverContext) {
            blocks[offset] = driverContext.blockFactory().newConstantBytesRefBlockWith(internalState.bytesRefView(), 1);
            blocks[offset + 1] = driverContext.blockFactory().newConstantBooleanBlockWith(seen, 1);
        }

        Block toBlock(DriverContext driverContext) {
            if (seen == false) {
                return driverContext.blockFactory().newConstantNullBlock(1);
            }

            return driverContext.blockFactory().newConstantBytesRefBlockWith(internalState.bytesRefView(), 1);
        }

        @Override
        public void close() {
            Releasables.close(internalState);
        }
    }
}
