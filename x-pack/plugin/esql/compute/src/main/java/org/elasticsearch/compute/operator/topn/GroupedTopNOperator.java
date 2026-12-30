/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BytesRefHash;
import org.elasticsearch.compute.aggregation.blockhash.RowKeyHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DocOriginTable;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;
import java.util.List;

/**
 * A top-N operator for grouped (SORT + LIMIT BY) queries. Maintains per-group priority queues,
 * with the group keys hashed by a {@link RowKeyHash}.
 * <p>
 * Group keys use list semantics for multivalues: {@code [1,2]} and {@code [2,1]} are different groups.
 * <p>
 * Unlike {@link TopNOperator}, this operator does not support sorted input optimization
 * or {@link SharedMinCompetitive} tracking, as these optimizations are not applicable
 * to grouped top-N.
 */
public class GroupedTopNOperator implements Operator, Accountable {

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(GroupedTopNOperator.class) + RamUsageEstimator
        .shallowSizeOfInstance(List.class) * 3;

    private static final long SORT_ORDER_SIZE = RamUsageEstimator.shallowSizeOfInstance(TopNOperator.SortOrder.class);

    public enum OutputOrdering {
        SORTED,
        NOT_SORTED
    }

    public record GroupedTopNOperatorFactory(
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders,
        List<Integer> groupKeys,
        int maxPageSize,
        long jumboPageBytes,
        OutputOrdering outputOrdering
    ) implements OperatorFactory {
        public GroupedTopNOperatorFactory {
            for (ElementType e : elementTypes) {
                if (e == null) {
                    throw new IllegalArgumentException("ElementType not known");
                }
            }
            if (groupKeys.isEmpty()) {
                throw new IllegalArgumentException("GroupedTopNOperator requires at least one group key");
            }
        }

        @Override
        public GroupedTopNOperator get(DriverContext driverContext) {
            return new GroupedTopNOperator(
                driverContext.blockFactory(),
                driverContext.breaker(),
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                groupKeys.stream().mapToInt(Integer::intValue).toArray(),
                maxPageSize,
                jumboPageBytes,
                outputOrdering
            );
        }

        @Override
        public String describe() {
            return "GroupedTopNOperator[count="
                + topCount
                + ", elementTypes="
                + elementTypes
                + ", encoders="
                + encoders
                + ", sortOrders="
                + sortOrders
                + ", groupKeys="
                + groupKeys
                + ", outputOrdering="
                + outputOrdering
                + "]";
        }
    }

    private final BlockFactory blockFactory;
    private final CircuitBreaker breaker;
    private final int maxPageSize;
    private final long jumboPageBytes;
    private final int topCount;
    private final List<ElementType> elementTypes;
    /**
     * The encoders of this operator, with detached {@code _doc} columns bound to {@link #originTable}.
     */
    private final List<TopNEncoder> encoders;
    /**
     * Numbers the origins of detached {@code _doc} rows, {@code null} if no column holds them.
     */
    @Nullable
    private final DocOriginTable originTable;
    private final List<TopNOperator.SortOrder> sortOrders;
    private final boolean[] channelInKey;
    private final int[] groupKeys;
    private final OutputOrdering outputOrdering;

    /*
     * Bytes value columns (not sort keys) go into the rows as ids into one dictionary of the distinct values, and come out
     * dictionary encoded: a dictionary encoded input is interned once per entry per page, the rows hold 4 bytes instead of
     * the value, and the output keeps the encoding later operators (and functions of label containers) rely on.
     */
    private final boolean[] interned;
    private final boolean[] retainedOutput;
    private List<ElementType> rowTypes;
    private List<TopNEncoder> rowEncoders;
    @Nullable
    private BytesRefHash internedValues;

    private RowKeyHash keys;
    private GroupedQueue inputQueue;
    private TopNRow spare;

    private ReleasableIterator<Page> output;

    private long receiveNanos;
    private long emitNanos;
    private int pagesReceived;
    private int pagesEmitted;
    private long rowsReceived;
    private long rowsEmitted;

    public GroupedTopNOperator(
        BlockFactory blockFactory,
        CircuitBreaker breaker,
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders,
        int[] groupKeys,
        int maxPageSize,
        long jumboPageBytes,
        OutputOrdering outputOrdering
    ) {
        RowKeyHash keys = null;
        GroupedQueue inputQueue = null;
        DocOriginTable originTable = null;
        boolean success = false;
        try {
            originTable = DocVectorEncoder.originTableFor(encoders, breaker);
            keys = new RowKeyHash(groupKeys, elementTypes, blockFactory);
            inputQueue = new GroupedQueue(breaker, blockFactory.bigArrays(), topCount);
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(keys, inputQueue, originTable);
            }
        }
        this.originTable = originTable;
        this.encoders = originTable == null ? encoders : DocVectorEncoder.withOrigins(encoders, originTable);
        this.groupKeys = groupKeys;
        this.outputOrdering = outputOrdering;
        this.keys = keys;
        this.inputQueue = inputQueue;
        this.blockFactory = blockFactory;
        this.breaker = breaker;
        this.maxPageSize = maxPageSize;
        this.jumboPageBytes = jumboPageBytes;
        this.topCount = topCount;
        this.elementTypes = elementTypes;
        this.sortOrders = sortOrders;
        this.channelInKey = new boolean[elementTypes.size()];
        for (TopNOperator.SortOrder so : sortOrders) {
            channelInKey[so.channel()] = true;
        }
        this.interned = new boolean[elementTypes.size()];
        this.retainedOutput = new boolean[elementTypes.size()];
    }

    /**
     * Picks, on the first page, the bytes value columns to intern: those that arrive dictionary encoded with large entries
     * (label containers). Small or flat values are copied into the rows as before.
     */
    private void chooseInterned(Page page) {
        ElementType[] types = elementTypes.toArray(new ElementType[0]);
        TopNEncoder[] rowEncoders = encoders.toArray(new TopNEncoder[0]);
        for (int c = 0; c < types.length; c++) {
            if (types[c] == ElementType.BYTES_REF
                && channelInKey[c] == false
                && (encoders.get(c) == TopNEncoder.DEFAULT_UNSORTABLE || encoders.get(c) == TopNEncoder.UTF8)
                && page.getBlock(c) instanceof BytesRefBlock bytes
                && bytes.asOrdinals() != null
                && (bytes.asOrdinals().isRetained() || OrdinalBytesRefBlock.hasLargeEntries(bytes.asOrdinals().getDictionaryVector()))) {
                interned[c] = true;
                retainedOutput[c] = bytes.asOrdinals().isRetained();
                types[c] = ElementType.INT;
                rowEncoders[c] = TopNEncoder.DEFAULT_UNSORTABLE;
                if (internedValues == null) {
                    internedValues = new BytesRefHash(1024, blockFactory.bigArrays());
                }
            }
        }
        this.rowTypes = List.of(types);
        this.rowEncoders = java.util.Arrays.asList(rowEncoders);
    }

    private Page internPage(Page page) {
        if (internedValues == null) {
            return page;
        }
        Block[] blocks = new Block[page.getBlockCount()];
        for (int c = 0; c < blocks.length; c++) {
            blocks[c] = interned[c] ? intern(page.getBlock(c)) : page.getBlock(c);
        }
        return new Page(page.getPositionCount(), blocks);
    }

    private int internValue(BytesRef value) {
        long id = internedValues.add(value);
        return Math.toIntExact(id < 0 ? -1 - id : id);
    }

    private IntBlock intern(BytesRefBlock values) {
        BytesRef scratch = new BytesRef();
        OrdinalBytesRefBlock ordinals = values.asOrdinals();
        int[] entryIds = null;
        if (ordinals != null) {
            entryIds = new int[ordinals.getDictionaryVector().getPositionCount()];
            Arrays.fill(entryIds, -1);
        }
        int positions = values.getPositionCount();
        try (IntBlock.Builder out = blockFactory.newIntBlockBuilder(positions)) {
            for (int p = 0; p < positions; p++) {
                if (values.isNull(p)) {
                    out.appendNull();
                    continue;
                }
                int count = values.getValueCount(p);
                int first = values.getFirstValueIndex(p);
                if (count > 1) {
                    out.beginPositionEntry();
                }
                for (int v = first; v < first + count; v++) {
                    int id;
                    if (entryIds != null) {
                        int entry = ordinals.getOrdinalsBlock().getInt(v);
                        id = entryIds[entry];
                        if (id < 0) {
                            id = internValue(ordinals.getDictionaryVector().getBytesRef(entry, scratch));
                            entryIds[entry] = id;
                        }
                    } else {
                        id = internValue(values.getBytesRef(v, scratch));
                    }
                    out.appendInt(id);
                }
                if (count > 1) {
                    out.endPositionEntry();
                }
            }
            return out.build();
        }
    }

    /** The ids of interned values back as a dictionary of the entries the page references. */
    private BytesRefBlock dictionaryOf(IntBlock ids) {
        int[] remap = new int[Math.toIntExact(internedValues.size())];
        Arrays.fill(remap, -1);
        BytesRef scratch = new BytesRef();
        IntBlock ords = null;
        BytesRefVector dictionary = null;
        try (
            IntBlock.Builder ob = blockFactory.newIntBlockBuilder(ids.getPositionCount());
            BytesRefVector.Builder db = blockFactory.newBytesRefVectorBuilder(Math.min(remap.length, ids.getPositionCount()))
        ) {
            int next = 0;
            for (int p = 0; p < ids.getPositionCount(); p++) {
                if (ids.isNull(p)) {
                    ob.appendNull();
                    continue;
                }
                int count = ids.getValueCount(p);
                int first = ids.getFirstValueIndex(p);
                if (count > 1) {
                    ob.beginPositionEntry();
                }
                for (int v = first; v < first + count; v++) {
                    int id = ids.getInt(v);
                    if (remap[id] < 0) {
                        remap[id] = next++;
                        db.appendBytesRef(internedValues.get(id, scratch));
                    }
                    ob.appendInt(remap[id]);
                }
                if (count > 1) {
                    ob.endPositionEntry();
                }
            }
            ords = ob.build();
            dictionary = db.build();
            OrdinalBytesRefBlock result = new OrdinalBytesRefBlock(ords, dictionary);
            ords = null;
            dictionary = null;
            return result;
        } finally {
            Releasables.close(ords, dictionary);
        }
    }

    @Override
    public boolean needsInput() {
        return output == null;
    }

    @Override
    public void addInput(Page page) {
        long start = System.nanoTime();
        try {
            if (this.topCount <= 0) {
                return;
            }
            if (rowTypes == null) {
                chooseInterned(page);
            }
            Page rowPage = internPage(page);
            try {
                TopNOperator.RowFiller rowFiller = new TopNOperator.RowFiller(rowTypes, rowEncoders, sortOrders, channelInKey, rowPage);
                int[] groupIds = keys.add(page);
                for (int pos = 0; pos < page.getPositionCount(); pos++) {
                    processRow(rowFiller, pos, groupIds[pos]);
                }
            } finally {
                if (rowPage != page) {
                    for (int c = 0; c < interned.length; c++) {
                        if (interned[c]) {
                            rowPage.getBlock(c).close();
                        }
                    }
                }
            }
        } finally {
            page.releaseBlocks();
            pagesReceived++;
            rowsReceived += page.getPositionCount();
            receiveNanos += System.nanoTime() - start;
        }
    }

    private void processRow(TopNOperator.RowFiller rowFiller, int position, long groupId) {
        if (spare == null) {
            spare = new TopNRow(breaker, rowFiller.preAllocatedKeysSize(), rowFiller.preAllocatedValueSize());
        } else {
            spare.clear();
        }
        rowFiller.writeKey(position, spare);

        // Write values BEFORE modifying the queue so that if writeValues throws (e.g. circuit breaker),
        // spare is not left in both the queue and the spare field (which would double-close).
        TopNQueue queue = inputQueue.getOrCreateQueue(groupId);
        if (queue.size() < queue.topCount) {
            rowFiller.writeValues(position, spare);
            queue.add(spare);
            spare = null;
        } else if (queue.lessThan(queue.top(), spare)) {
            rowFiller.writeValues(position, spare);
            TopNRow nextSpare = queue.top();
            queue.updateTop(spare);
            spare = nextSpare;
        }
    }

    @Override
    public void finish() {
        if (output == null) {
            long start = System.nanoTime();
            output = buildResult();
            emitNanos += System.nanoTime() - start;
        }
    }

    @Override
    public boolean isFinished() {
        return output != null && output.hasNext() == false;
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        return output != null && output.hasNext();
    }

    @Override
    public Page getOutput() {
        if (output == null || output.hasNext() == false) {
            return null;
        }
        Page ret = output.next();
        pagesEmitted++;
        rowsEmitted += ret.getPositionCount();
        return ret;
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(spare, inputQueue, output, keys, originTable, internedValues);
        inputQueue = null;
        output = null;
    }

    @Override
    public long ramBytesUsed() {
        long arrHeader = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
        long ref = RamUsageEstimator.NUM_BYTES_OBJECT_REF;
        long size = SHALLOW_SIZE;
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * elementTypes.size());
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * encoders.size());
        size += RamUsageEstimator.alignObjectSize(arrHeader + ref * sortOrders.size());
        size += RamUsageEstimator.sizeOf(channelInKey);
        size += RamUsageEstimator.sizeOf(interned);
        size += RamUsageEstimator.sizeOf(retainedOutput);
        size += sortOrders.size() * SORT_ORDER_SIZE;
        if (internedValues != null) {
            size += internedValues.ramBytesUsed();
        }
        if (rowTypes != null) {
            size += RamUsageEstimator.alignObjectSize(arrHeader + ref * rowTypes.size());
            size += RamUsageEstimator.alignObjectSize(arrHeader + ref * rowEncoders.size());
        }
        if (inputQueue != null) {
            size += inputQueue.ramBytesUsed();
        }
        if (spare != null) {
            size += spare.ramBytesUsed();
        }
        if (originTable != null) {
            size += originTable.ramBytesUsed();
        }
        return size;
    }

    @Override
    public Status status() {
        return new GroupedTopNOperatorStatus(
            receiveNanos,
            emitNanos,
            inputQueue != null ? inputQueue.size() : 0,
            keys != null ? keys.numKeys() : 0,
            ramBytesUsed(),
            pagesReceived,
            pagesEmitted,
            rowsReceived,
            rowsEmitted
        );
    }

    @Override
    public String toString() {
        return "GroupedTopNOperator[count="
            + inputQueue
            + ", elementTypes="
            + elementTypes
            + ", encoders="
            + encoders
            + ", sortOrders="
            + sortOrders
            + ", groupKeys="
            + Arrays.toString(groupKeys)
            + ", outputOrdering="
            + outputOrdering
            + "]";
    }

    /**
     * Build the result iterator. Moves all rows from the {@link #inputQueue} and
     * {@link #close}s it.
     */
    private ReleasableIterator<Page> buildResult() {
        if (spare != null) {
            spare.close();
            spare = null;
        }

        if (inputQueue.size() == 0) {
            return ReleasableIterator.empty();
        }

        List<TopNRow> rows = inputQueue.popAll(outputOrdering);
        inputQueue.close();
        keys.close();
        inputQueue = null;
        keys = null;
        return new Result(rows);
    }

    private class Result implements ReleasableIterator<Page> {
        private final List<TopNRow> rows;
        private int r;

        private Result(List<TopNRow> rows) {
            this.rows = rows;
        }

        @Override
        public boolean hasNext() {
            return r < rows.size();
        }

        @Override
        public Page next() {
            long start = System.nanoTime();
            int size = Math.min(maxPageSize, rows.size() - r);
            if (size <= 0) {
                throw new IllegalStateException("can't make empty pages. " + size + " must be > 0");
            }
            ResultBuilder[] builders = new ResultBuilder[elementTypes.size()];
            try {
                for (int b = 0; b < builders.length; b++) {
                    builders[b] = ResultBuilder.resultBuilderFor(blockFactory, rowTypes.get(b), rowEncoders.get(b), channelInKey[b], size);
                }
                int rEnd = r + size;
                while (r < rEnd) {
                    try (TopNRow row = rows.set(r++, null)) {
                        readKeys(builders, row.keys.bytesRefView());
                        readValues(builders, row.values.bytesRefView());
                    }
                    if (totalSize(builders) > jumboPageBytes) {
                        break;
                    }
                }

                Block[] blocks = ResultBuilder.buildAll(builders);
                for (int c = 0; c < blocks.length; c++) {
                    if (interned[c]) {
                        try (IntBlock ids = (IntBlock) blocks[c]) {
                            OrdinalBytesRefBlock dictionary = (OrdinalBytesRefBlock) dictionaryOf(ids);
                            blocks[c] = retainedOutput[c] ? dictionary.retain() : dictionary;
                        }
                    }
                }
                return new Page(blocks);
            } finally {
                Releasables.close(builders);
                emitNanos += System.nanoTime() - start;
            }
        }

        private long totalSize(ResultBuilder[] builders) {
            long total = 0;
            for (ResultBuilder b : builders) {
                total += b.estimatedBytes();
            }
            return total;
        }

        @Override
        public void close() {
            Releasables.close(rows);
        }

        private void readKeys(ResultBuilder[] builders, BytesRef keys) {
            for (TopNOperator.SortOrder so : sortOrders) {
                if (keys.bytes[keys.offset] == so.nul()) {
                    keys.offset++;
                    keys.length--;
                    continue;
                }
                keys.offset++;
                keys.length--;
                builders[so.channel()].decodeKey(keys, so.asc());
            }
            if (keys.length != 0) {
                throw new IllegalArgumentException("didn't read all keys");
            }
        }

        private void readValues(ResultBuilder[] builders, BytesRef values) {
            for (ResultBuilder builder : builders) {
                builder.decodeValue(values);
            }
            if (values.length != 0) {
                throw new IllegalArgumentException("didn't read all values");
            }
        }
    }
}
