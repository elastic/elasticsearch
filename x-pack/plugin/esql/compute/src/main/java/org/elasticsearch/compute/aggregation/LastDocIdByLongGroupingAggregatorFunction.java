/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasables;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code LAST(_doc, sort)}: keeps the document {@code LAST(field, sort)} would take its values from, for a
 * {@code long} sort. Its intermediate state is that of {@code LAST(field, sort)} with the document in place of the
 * values, so loading the field for the document after the aggregation gives that state.
 * <p>
 * {@code LAST} decides whether a row replaces the kept one from the sort value only, never from the value, so every
 * {@code LAST} over the same sort keeps the same document, and one of these serves all of them. It reads raw rows of
 * documents of this node only.
 * </p>
 */
public final class LastDocIdByLongGroupingAggregatorFunction implements GroupingAggregatorFunction {

    public static final class FunctionSupplier implements AggregatorFunctionSupplier {
        @Override
        public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
            throw new UnsupportedOperationException("last_doc_id is only grouped");
        }

        @Override
        public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
            return INTERMEDIATE_STATE_DESC;
        }

        @Override
        public AggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
            throw new UnsupportedOperationException("last_doc_id is only grouped");
        }

        @Override
        public LastDocIdByLongGroupingAggregatorFunction groupingAggregator(DriverContext driverContext, List<Integer> channels) {
            return new LastDocIdByLongGroupingAggregatorFunction(channels, driverContext);
        }

        @Override
        public String describe() {
            return "last_doc_id_by_long";
        }
    }

    /** The state of {@code LAST(field, sort)}, with the document in place of the values. */
    public static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(
        new IntermediateStateDesc("observed", ElementType.BOOLEAN),
        new IntermediateStateDesc("timestampsPresent", ElementType.BOOLEAN),
        new IntermediateStateDesc("timestamps", ElementType.LONG),
        new IntermediateStateDesc("_doc", ElementType.DOC)
    );

    private final int docChannel;
    private final int sortChannel;
    private final DriverContext driverContext;
    private final DocState state;
    private final Map<Integer, RefCounted> contextRefs = new HashMap<>();

    /**
     * @param channels the {@code _doc} channel and the sort channel
     */
    LastDocIdByLongGroupingAggregatorFunction(List<Integer> channels, DriverContext driverContext) {
        if (channels.size() != 2) {
            throw new IllegalArgumentException("expected a _doc channel and a sort channel, got " + channels);
        }
        this.docChannel = channels.get(0);
        this.sortChannel = channels.get(1);
        this.driverContext = driverContext;
        this.state = new DocState(driverContext.bigArrays());
    }

    @Override
    public int intermediateBlockCount() {
        return INTERMEDIATE_STATE_DESC.size();
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        DocBlock docBlock = page.getBlock(docChannel);
        DocVector docs = docBlock.asVector();
        if (docs == null || docs.origins() != null) {
            throw new IllegalStateException("last_doc_id needs the documents of this node");
        }
        LongBlock sort = page.getBlock(sortChannel);
        return new AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                addBlock(positionOffset, groupIds, docs, sort);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                addBlock(positionOffset, groupIds, docs, sort);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                for (int p = 0; p < groupIds.getPositionCount(); p++) {
                    collect(groupIds.getInt(p), p + positionOffset, docs, sort);
                }
            }

            @Override
            public void close() {}
        };
    }

    private void addBlock(int positionOffset, IntBlock groupIds, DocVector docs, LongBlock sort) {
        for (int p = 0; p < groupIds.getPositionCount(); p++) {
            if (groupIds.isNull(p)) {
                continue;
            }
            int start = groupIds.getFirstValueIndex(p);
            int end = start + groupIds.getValueCount(p);
            for (int g = start; g < end; g++) {
                collect(groupIds.getInt(g), p + positionOffset, docs, sort);
            }
        }
    }

    private void collect(int group, int position, DocVector docs, LongBlock sort) {
        boolean sortPresent = sort.isNull(position) == false;
        long sortValue = sortPresent ? sortValue(position, sort) : 0L;
        if (wins(group, sortPresent, sortValue) == false) {
            return;
        }
        int shard = docs.shards().getInt(position);
        state.collect(group, sortPresent, sortValue, shard, docs.segments().getInt(position), docs.docs().getInt(position));
        if (contextRefs.containsKey(shard) == false) {
            RefCounted refCounted = docs.shardRefCounted(position);
            refCounted.mustIncRef();
            contextRefs.put(shard, refCounted);
        }
    }

    /**
     * Whether a row replaces the document kept for {@code group}, as {@code AllLastBytesRefByLongAggregator.GroupingState}
     * decides it: a group not collected yet, a non-null sort value against a null one, or a greater sort value. Ties keep
     * the row seen first.
     */
    private boolean wins(int group, boolean sortPresent, long sortValue) {
        return state.collected(group) == false || (sortPresent && state.nullKey(group)) || (sortPresent && sortValue > state.key(group));
    }

    /** The sort value of a row: {@code LAST} sorts a multi-valued sort by its greatest value. */
    private static long sortValue(int position, LongBlock sort) {
        int first = sort.getFirstValueIndex(position);
        int end = first + sort.getValueCount(position);
        long max = sort.getLong(first);
        for (int i = first + 1; i < end; i++) {
            max = Math.max(max, sort.getLong(i));
        }
        return max;
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        // Unseen groups are emitted as not observed, as LAST emits them.
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groupIdVector, Page page) {
        throw new UnsupportedOperationException("last_doc_id only reads raw rows");
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groupIdVector, Page page) {
        throw new UnsupportedOperationException("last_doc_id only reads raw rows");
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groupIdVector, Page page) {
        throw new UnsupportedOperationException("last_doc_id only reads raw rows");
    }

    @Override
    public PreparedForEvaluation prepareEvaluateIntermediate(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        return this::evaluateIntermediate;
    }

    private void evaluateIntermediate(Block[] blocks, int offset, IntVector selectedInPage) {
        BlockFactory blockFactory = driverContext.blockFactory();
        int positions = selectedInPage.getPositionCount();
        // A group not collected has no document, and a doc block can't hold a null. It points at a collected group's
        // document instead: LAST ignores the values of a group that is not observed.
        int anyCollected = -1;
        for (int p = 0; p < positions && anyCollected < 0; p++) {
            if (state.collected(selectedInPage.getInt(p))) {
                anyCollected = selectedInPage.getInt(p);
            }
        }
        if (positions > 0 && anyCollected < 0) {
            throw new IllegalStateException("last_doc_id emits groups but collected none of them");
        }
        IntVector shards = null;
        IntVector segments = null;
        IntVector docIds = null;
        try (
            BooleanBlock.Builder observed = blockFactory.newBooleanBlockBuilder(positions);
            BooleanBlock.Builder hasTimestamp = blockFactory.newBooleanBlockBuilder(positions);
            LongBlock.Builder timestamps = blockFactory.newLongBlockBuilder(positions);
            IntVector.Builder shardsBuilder = blockFactory.newIntVectorFixedBuilder(positions);
            IntVector.Builder segmentsBuilder = blockFactory.newIntVectorFixedBuilder(positions);
            IntVector.Builder docsBuilder = blockFactory.newIntVectorFixedBuilder(positions)
        ) {
            for (int p = 0; p < positions; p++) {
                int group = selectedInPage.getInt(p);
                int docGroup = group;
                if (state.collected(group)) {
                    observed.appendBoolean(true);
                    hasTimestamp.appendBoolean(state.nullKey(group) == false);
                    timestamps.appendLong(state.key(group));
                } else {
                    observed.appendBoolean(false);
                    hasTimestamp.appendBoolean(false);
                    timestamps.appendNull();
                    docGroup = anyCollected;
                }
                shardsBuilder.appendInt(state.shard(docGroup));
                segmentsBuilder.appendInt(state.segment(docGroup));
                docsBuilder.appendInt(state.doc(docGroup));
            }
            blocks[offset] = observed.build();
            blocks[offset + 1] = hasTimestamp.build();
            blocks[offset + 2] = timestamps.build();
            shards = shardsBuilder.build();
            segments = segmentsBuilder.build();
            docIds = docsBuilder.build();
            blocks[offset + 3] = new DocVector(
                new FirstDocIdGroupingAggregatorFunction.MappedShardRefs<>(contextRefs),
                shards,
                segments,
                docIds,
                DocVector.config().mayContainDuplicates()
            ).asBlock();
            shards = segments = docIds = null;
        } finally {
            Releasables.close(shards, segments, docIds);
        }
    }

    @Override
    public PreparedForEvaluation prepareEvaluateFinal(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
        throw new UnsupportedOperationException("last_doc_id only emits intermediate state");
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "[doc=" + docChannel + ", sort=" + sortChannel + "]";
    }

    @Override
    public void close() {
        // Don't clear contextRefs: emitted DocVectors look up their shards in it when released, after this close.
        Releasables.closeExpectNoException(state, () -> {
            for (RefCounted ref : contextRefs.values()) {
                ref.decRef();
            }
        });
    }

    /**
     * The sort value of each group and whether it is null, as {@code LAST} keeps them, and the kept document as three
     * ints per group.
     */
    private static final class DocState extends AbstractAllByLongGroupingState {
        private IntArray docs;
        private int maxGroupId = -1;

        DocState(BigArrays bigArrays) {
            super(bigArrays);
            boolean success = false;
            try {
                docs = bigArrays.newIntArray(3, false);
                success = true;
            } finally {
                if (success == false) {
                    super.close();
                }
            }
        }

        void collect(int group, boolean sortPresent, long sortValue, int shard, int segment, int doc) {
            if (group > maxGroupId) {
                grow(group);
                maxGroupId = group;
            }
            if (sortPresent) {
                clearNullKey(group);
            } else {
                markNullKey(group);
            }
            key(group, sortValue);
            docs.set(3L * group, shard);
            docs.set(3L * group + 1, segment);
            docs.set(3L * group + 2, doc);
            trackGroupId(group);
        }

        boolean collected(int group) {
            return group <= maxGroupId && hasValue(group);
        }

        int shard(int group) {
            return docs.get(3L * group);
        }

        int segment(int group) {
            return docs.get(3L * group + 1);
        }

        int doc(int group) {
            return docs.get(3L * group + 2);
        }

        @Override
        protected void grow(int group) {
            super.grow(group);
            docs = bigArrays.grow(docs, 3L * group + 3);
        }

        @Override
        public void toIntermediate(Block[] blocks, int offset, IntVector selected, DriverContext driverContext) {
            throw new UnsupportedOperationException("the aggregator builds its own intermediate state");
        }

        @Override
        public void close() {
            Releasables.close(docs, super::close);
        }
    }
}
