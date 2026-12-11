/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BytesRefHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.common.util.PartitionedHashTable.NUM_PARTITIONS;
import static org.elasticsearch.common.util.PartitionedHashTable.PARTITION_WRITE_BATCH;

public final class DimensionValuesByteRefGroupingAggregatorFunction implements GroupingAggregatorFunction {

    public static final class FunctionSupplier implements AggregatorFunctionSupplier {

        @Override
        public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
            throw new UnsupportedOperationException("non-grouping aggregator is not supported");
        }

        @Override
        public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
            return INTERMEDIATE_STATE_DESC;
        }

        @Override
        public AggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
            throw new UnsupportedOperationException("non-grouping aggregator is not supported");
        }

        @Override
        public DimensionValuesByteRefGroupingAggregatorFunction groupingAggregator(DriverContext driverContext, List<Integer> channels) {
            return new DimensionValuesByteRefGroupingAggregatorFunction(channels, driverContext);
        }

        @Override
        public String describe() {
            return "dimensions of bytes";
        }
    }

    static final List<IntermediateStateDesc> INTERMEDIATE_STATE_DESC = List.of(new IntermediateStateDesc("values", ElementType.BYTES_REF));

    /*
     * A dimension is the same on every row of a series, so a group (series and time bucket) keeps an ordinal into one
     * dictionary of the distinct values instead of a copy of the value: a dictionary encoded input is hashed once per entry
     * per page, and the output is dictionary encoded again over the entries the page selects.
     */
    private final BytesRefHash dictionary;
    /** Per group: an ordinal into {@link #dictionary}, {@code -1} for null, or {@code -2 - start} for a multi-valued group. */
    private int[] groupOrds = filled(new int[4096]);
    /** Multi-valued groups: at {@code start} the value count, then the ordinal of each value. */
    private int[] multiOrds = new int[0];
    private int multiOrdsSize;

    private static int[] filled(int[] a) {
        Arrays.fill(a, -1);
        return a;
    }

    private final int channel;
    private final DriverContext driverContext;
    private int maxGroupId = -1;
    private BytesRefBlock values;

    /** Packed label sets (PACKDIMSAGG): always dictionary encoded and marked retained, however small. */
    private final boolean packed;

    public DimensionValuesByteRefGroupingAggregatorFunction(List<Integer> channels, DriverContext driverContext) {
        this(channels, driverContext, false);
    }

    public DimensionValuesByteRefGroupingAggregatorFunction(List<Integer> channels, DriverContext driverContext, boolean packed) {
        this.packed = packed;
        this.channel = channels.getFirst();
        this.driverContext = driverContext;
        this.dictionary = new BytesRefHash(1024, driverContext.bigArrays());
    }

    private int intern(BytesRef value) {
        long ord = dictionary.add(value);
        return Math.toIntExact(ord < 0 ? -1 - ord : ord);
    }

    /** The encoding of a non-null position for {@link #groupOrds}. */
    private int internPosition(BytesRefBlock block, int position, BytesRef scratch) {
        int count = block.getValueCount(position);
        int first = block.getFirstValueIndex(position);
        if (count == 1) {
            return intern(block.getBytesRef(first, scratch));
        }
        int start = multiOrdsSize;
        if (start + 1 + count > multiOrds.length) {
            multiOrds = Arrays.copyOf(multiOrds, Math.max(start + 1 + count, multiOrds.length * 2));
        }
        multiOrds[start] = count;
        for (int i = 0; i < count; i++) {
            multiOrds[start + 1 + i] = intern(block.getBytesRef(first + i, scratch));
        }
        multiOrdsSize = start + 1 + count;
        return -2 - start;
    }

    private void set(int groupId, int ord) {
        if (groupId >= groupOrds.length) {
            int old = groupOrds.length;
            groupOrds = Arrays.copyOf(groupOrds, Math.max(groupId + 1, old * 2));
            Arrays.fill(groupOrds, old, groupOrds.length, -1);
        }
        groupOrds[groupId] = ord;
    }

    private int ordOf(int groupId) {
        return groupId <= maxGroupId && groupId < groupOrds.length ? groupOrds[groupId] : -1;
    }

    /** The values of every group in a flat block, for the partitioned paths. */
    private BytesRefBlock materialize() {
        BytesRef scratch = new BytesRef();
        try (var b = driverContext.blockFactory().newBytesRefBlockBuilder(maxGroupId + 1)) {
            for (int g = 0; g <= maxGroupId; g++) {
                int ord = ordOf(g);
                if (ord >= 0) {
                    b.appendBytesRef(dictionary.get(ord, scratch));
                } else if (ord == -1) {
                    b.appendNull();
                } else {
                    int start = -2 - ord;
                    b.beginPositionEntry();
                    for (int i = 0; i < multiOrds[start]; i++) {
                        b.appendBytesRef(dictionary.get(multiOrds[start + 1 + i], scratch));
                    }
                    b.endPositionEntry();
                }
            }
            return b.build();
        }
    }

    @Override
    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
        // manage nulls
    }

    @Override
    public AddInput prepareProcessRawInputPage(SeenGroupIds seenGroupIds, Page page) {
        BytesRefBlock valuesBlock = page.getBlock(channel);
        if (valuesBlock.areAllValuesNull()) {
            return new AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {

                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {

                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {

                }

                @Override
                public void close() {

                }
            };
        }
        return new AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                addInputValuesBlock(positionOffset, groupIds, valuesBlock);
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                addInputValuesBlock(positionOffset, groupIds, valuesBlock);
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                var valuesVector = valuesBlock.asVector();
                if (valuesVector != null) {
                    addInputValuesVector(positionOffset, groupIds, valuesVector);
                } else {
                    addInputValuesBlock(positionOffset, groupIds, valuesBlock);
                }
            }

            @Override
            public void close() {

            }
        };
    }

    // Note that this path can be executed randomly in tests, not in production
    void addInputValuesBlock(int positionOffset, IntBlock groups, BytesRefBlock valueBlock) {
        var scratch = new BytesRef();
        int positionCount = groups.getPositionCount();
        for (int p = 0; p < positionCount; p++) {
            if (groups.isNull(p)) {
                continue;
            }
            int valuePosition = p + positionOffset;
            int groupStart = groups.getFirstValueIndex(p);
            int groupEnd = groupStart + groups.getValueCount(p);
            for (int g = groupStart; g < groupEnd; g++) {
                final int groupId = groups.getInt(g);
                if (maxGroupId < groupId) {
                    fillNullsUpTo(groupId);
                    if (valueBlock.isNull(valuePosition) == false) {
                        set(groupId, internPosition(valueBlock, valuePosition, scratch));
                    }
                    maxGroupId = groupId;
                }
            }
        }
    }

    void addInputValuesBlock(int positionOffset, IntVector groups, BytesRefBlock valueBlock) {
        var scratch = new BytesRef();
        int positionCount = groups.getPositionCount();
        if (groups.isConstant()) {
            int groupId = groups.getInt(0);
            if (groupId > maxGroupId) {
                fillNullsUpTo(groupId);
                if (valueBlock.isNull(positionOffset) == false) {
                    set(groupId, internPosition(valueBlock, positionOffset, scratch));
                }
                maxGroupId = groupId;
            }
        } else {
            for (int p = 0; p < positionCount; p++) {
                int groupId = groups.getInt(p);
                if (groupId > maxGroupId) {
                    fillNullsUpTo(groupId);
                    int position = positionOffset + p;
                    if (valueBlock.isNull(position) == false) {
                        set(groupId, internPosition(valueBlock, position, scratch));
                    }
                    maxGroupId = groupId;
                }
            }
        }
    }

    void addInputValuesVector(int positionOffset, IntVector groups, BytesRefVector valueVector) {
        var scratch = new BytesRef();
        int positionCount = groups.getPositionCount();
        OrdinalBytesRefVector ordinals = valueVector.asOrdinals();
        int[] entryOrds = null;
        if (ordinals != null) {
            entryOrds = filled(new int[ordinals.getDictionaryVector().getPositionCount()]);
        }
        if (groups.isConstant()) {
            int groupId = groups.getInt(0);
            if (groupId > maxGroupId) {
                fillNullsUpTo(groupId);
                set(groupId, intern(valueVector.getBytesRef(positionOffset, scratch)));
                maxGroupId = groupId;
            }
        } else {
            for (int p = 0; p < positionCount; p++) {
                int groupId = groups.getInt(p);
                if (groupId > maxGroupId) {
                    fillNullsUpTo(groupId);
                    int ord;
                    if (entryOrds != null) {
                        int entry = ordinals.getOrdinalsVector().getInt(positionOffset + p);
                        ord = entryOrds[entry];
                        if (ord < 0) {
                            ord = intern(ordinals.getDictionaryVector().getBytesRef(entry, scratch));
                            entryOrds[entry] = ord;
                        }
                    } else {
                        ord = intern(valueVector.getBytesRef(positionOffset + p, scratch));
                    }
                    set(groupId, ord);
                    maxGroupId = groupId;
                }
            }
        }
    }

    private void fillNullsUpTo(int groupId) {
        for (int i = maxGroupId + 1; i < groupId; i++) {
            set(i, -1);
        }
    }

    @Override
    public int intermediateBlockCount() {
        return INTERMEDIATE_STATE_DESC.size();
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntArrayBlock groups, Page page) {
        BytesRefBlock valuesBlock = page.getBlock(channel);
        if (valuesBlock.areAllValuesNull()) {
            return;
        }
        addInputValuesBlock(positionOffset, groups, valuesBlock);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groups, Page page) {
        BytesRefBlock valuesBlock = page.getBlock(channel);
        if (valuesBlock.areAllValuesNull()) {
            return;
        }
        addInputValuesBlock(positionOffset, groups, valuesBlock);
    }

    @Override
    public void addIntermediateInput(int positionOffset, IntVector groups, Page page) {
        BytesRefBlock valuesBlock = page.getBlock(channel);
        if (valuesBlock.areAllValuesNull()) {
            return;
        }
        var valuesVector = valuesBlock.asVector();
        if (valuesVector != null) {
            addInputValuesVector(positionOffset, groups, valuesVector);
        } else {
            addInputValuesBlock(positionOffset, groups, valuesBlock);
        }
    }

    @Override
    public GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateIntermediate(
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        return this::writeSelectedValues;
    }

    @Override
    public GroupingAggregatorFunction.PreparedForEvaluation prepareEvaluateFinal(
        IntVector selected,
        GroupingAggregatorEvaluationContext ctx
    ) {
        return prepareEvaluateIntermediate(selected, ctx);
    }

    private void writeSelectedValues(Block[] blocks, int offset, IntVector selectedInPage) {
        final int positionCount = selectedInPage.getPositionCount();
        blocks[offset] = writeDictionary(selectedInPage);
        if (blocks[offset] != null) {
            return;
        }
        if (values == null) {
            values = materialize();
        }
        final BytesRef scratch = new BytesRef();
        try (var outputBuilder = driverContext.blockFactory().newBytesRefBlockBuilder(positionCount)) {
            for (int p = 0; p < positionCount; p++) {
                int groupId = selectedInPage.getInt(p);
                if (groupId < values.getPositionCount()) {
                    outputBuilder.copyFrom(values, groupId, scratch);
                } else {
                    outputBuilder.appendNull();
                }
            }
            blocks[offset] = outputBuilder.build();
        }
    }

    /**
     * The selected groups' values as a dictionary over the distinct entries they reference, or null when a page holds
     * as many distinct values as half its rows or a group has none or several.
     */
    private BytesRefBlock writeDictionary(IntVector selected) {
        int positions = selected.getPositionCount();
        int[] newOrds = new int[positions];
        int[] remap = new int[Math.toIntExact(dictionary.size())];
        Arrays.fill(remap, -1);
        int[] entries = new int[Math.min(positions, remap.length)];
        int distinct = 0;
        for (int p = 0; p < positions; p++) {
            int ord = ordOf(selected.getInt(p));
            if (ord < 0) {
                return null;
            }
            int n = remap[ord];
            if (n < 0) {
                n = distinct++;
                remap[ord] = n;
                entries[n] = ord;
            }
            newOrds[p] = n;
        }
        if (OrdinalBytesRefBlock.isDense(positions, distinct) == false) {
            return null;
        }
        // small dimension values are cheaper to copy out than to carry ordinals for, unlike a packed label set
        long bytes = 0;
        BytesRef sizeScratch = new BytesRef();
        for (int i = 0; i < distinct; i++) {
            bytes += dictionary.get(entries[i], sizeScratch).length;
        }
        if (packed == false && bytes / Math.max(1, distinct) < OrdinalBytesRefBlock.LARGE_ENTRY_BYTES) {
            return null;
        }
        BlockFactory factory = driverContext.blockFactory();
        IntVector ords = null;
        BytesRefVector dict = null;
        try {
            ords = factory.newIntArrayVector(newOrds, positions);
            BytesRef scratch = new BytesRef();
            try (var b = factory.newBytesRefVectorBuilder(distinct)) {
                for (int i = 0; i < distinct; i++) {
                    b.appendBytesRef(dictionary.get(entries[i], scratch));
                }
                dict = b.build();
            }
            OrdinalBytesRefVector vector = new OrdinalBytesRefVector(ords, dict);
            var result = (packed ? vector.retain() : vector).asBlock();
            ords = null;
            dict = null;
            return result;
        } finally {
            Releasables.close(ords, dict);
        }
    }

    /**
     * Whether the page selects every materialized group exactly once and in order, so the materialized values block can
     * be reused as the output without copying. A chunked page selects only a slice and the output-filtered final page may
     * reorder or drop groups, so both fall back to copying. Reference equality on the selected vector is not enough to
     * decide this, because the final output-filtered path passes a vector that can be reordered.
     */
    private boolean selectsEveryGroupInOrder(IntVector selectedInPage) {
        if (selectedInPage.getPositionCount() != values.getPositionCount()) {
            return false;
        }
        for (int p = 0; p < selectedInPage.getPositionCount(); p++) {
            if (selectedInPage.getInt(p) != p) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean supportPartitioning(AggregatorMode mode) {
        return true;
    }

    @Override
    public PartitionSplitter createPartitioningSplitter(CircuitBreaker breaker) {
        if (values == null) {
            values = materialize();
        }
        return new BlocksPartitionSplitter(values, driverContext.blockFactory());
    }

    @Override
    public void combinePartition(PartitionedState source, int partition, boolean appendOnly, int[] dstIds, int length) {
        final BytesRefBlock block = ((BlocksPartitionedState) source).blocks[partition];
        final BytesRef scratch = new BytesRef();
        for (int i = 0; i < length; i++) {
            final int groupId = dstIds[i];
            if (groupId > maxGroupId) {
                fillNullsUpTo(groupId);
                if (block.isNull(i) == false) {
                    set(groupId, internPosition(block, i, scratch));
                }
                maxGroupId = groupId;
            }
        }
    }

    private record BlocksPartitionedState(BytesRefBlock[] blocks) implements PartitionedState {
        @Override
        public boolean hasAllValues(int partition) {
            return true;
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            Releasables.close(blocks[partition]);
            blocks[partition] = null;
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            Releasables.close(blocks);
            Arrays.fill(blocks, null);
        }
    }

    private static final class BlocksPartitionSplitter implements PartitionSplitter {
        private final BytesRefBlock values;
        private BytesRefBlock.Builder[] builders;

        BlocksPartitionSplitter(BytesRefBlock values, BlockFactory blockFactory) {
            this.values = values;
            final int estimatedSize = Math.max(1, Math.ceilDiv(values.getPositionCount(), NUM_PARTITIONS));
            builders = new BytesRefBlock.Builder[NUM_PARTITIONS];
            boolean success = false;
            try {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    builders[p] = blockFactory.newBytesRefBlockBuilder(estimatedSize);
                }
                success = true;
            } finally {
                if (success == false) {
                    Releasables.close(builders);
                }
            }
        }

        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
            final BytesRef scratch = new BytesRef();
            final int positionCount = values.getPositionCount();
            for (int p = 0; p < NUM_PARTITIONS; p++) {
                final int count = batchPartitionCounts[p];
                if (count == 0) {
                    continue;
                }
                final BytesRefBlock.Builder builder = builders[p];
                final int base = p * PARTITION_WRITE_BATCH;
                for (int i = 0; i < count; i++) {
                    final int id = firstId + shiftedIds[base + i];
                    if (id < positionCount) {
                        builder.copyFrom(values, id, scratch);
                    } else {
                        builder.appendNull();
                    }
                }
            }
        }

        @Override
        public PartitionedState finish() {
            final BytesRefBlock[] blocks = new BytesRefBlock[NUM_PARTITIONS];
            boolean success = false;
            try {
                for (int p = 0; p < NUM_PARTITIONS; p++) {
                    blocks[p] = builders[p].build();
                    blocks[p].allowPassingToDifferentDriver();
                }
                success = true;
            } finally {
                Releasables.close(builders);
                builders = null;
                if (success == false) {
                    Releasables.close(blocks);
                }
            }
            return new BlocksPartitionedState(blocks);
        }

        @Override
        public void release(CircuitBreaker breaker) {
            if (builders != null) {
                Releasables.close(builders);
                builders = null;
            }
        }
    }

    @Override
    public void close() {
        Releasables.close(dictionary, values);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(getClass().getSimpleName()).append("[");
        sb.append("channels=").append(channel);
        sb.append("]");
        return sb.toString();
    }
}
