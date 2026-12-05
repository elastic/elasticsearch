/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.table;

import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.IntArray;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PackedValuesBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;

import java.util.ArrayList;
import java.util.List;

/**
 * Looks rows up in a hash of the table's keys. The hash numbers its groups in the order it first sees their keys, so while
 * no key repeats the group of a key is the row that holds it, and a lookup returns what the hash finds.
 * <p>
 * A table built to {@link RowInTableLookup.RepeatedKeys#FAIL_ON_LOOKUP} may repeat keys. It then keeps the row of each
 * group, and the first keys of the rows that repeat a key: a lookup of a row with one of those fails, and a lookup of
 * any other row finds the one row holding its key. A table without a repeated key keeps neither and looks up as above.
 */
final class BlockHashRowInTableLookup extends RowInTableLookup {
    static final int EMIT_BATCH_SIZE = 4096;

    private final PackedValuesBlockHash hash;
    /**
     * The row of each group of {@link #hash}, or {@code null} when no key repeats: the group is the row then.
     */
    private final IntArray rows;
    /**
     * The first keys of the rows that repeat a key, or {@code null} when no key repeats.
     */
    private final PackedValuesBlockHash repeated;

    BlockHashRowInTableLookup(BlockFactory blockFactory, Block[] keys) {
        this(blockFactory, keys, false);
    }

    /**
     * @param failOnLookup whether a repeated key fails the lookup of the rows that share its first key rather than the build
     */
    BlockHashRowInTableLookup(BlockFactory blockFactory, Block[] keys, boolean failOnLookup) {
        List<BlockHash.GroupSpec> groups = new ArrayList<>(keys.length);
        for (int k = 0; k < keys.length; k++) {
            groups.add(new BlockHash.GroupSpec(k, keys[k].elementType()));
        }

        PackedValuesBlockHash builtHash = BlockHash.buildPackedValuesBlockHash(groups, blockFactory, EMIT_BATCH_SIZE);
        PackedValuesBlockHash builtRepeated = null;
        Rows builtRows = new Rows(blockFactory, keys[0].getPositionCount(), failOnLookup);
        boolean success = false;
        try {
            builtHash.ensureCapacity(keys[0].getPositionCount());
            builtHash.add(new Page(keys), builtRows);
            if (builtRows.repeated != null) {
                builtRepeated = firstKeys(blockFactory, keys[0], builtRows.repeated);
            }
            this.hash = builtHash;
            this.rows = builtRows.rows;
            this.repeated = builtRepeated;
            success = true;
        } finally {
            Releasables.closeExpectNoException(builtRows);
            if (success == false) {
                Releasables.closeExpectNoException(builtHash, builtRows.rows, builtRepeated);
            }
        }
    }

    /**
     * Reads the group of each row while the table is built. Until a key repeats the groups count up with the rows, which
     * is all a table without a repeated key needs. From the first repeated key on it records the row of every group, and
     * the rows that repeat one.
     */
    private static final class Rows implements GroupingAggregatorFunction.AddInput {
        private final BlockFactory blockFactory;
        private final int rowCount;
        private final boolean failOnLookup;
        private int groupCount;
        private IntArray rows;
        private IntVector.Builder repeated;

        private Rows(BlockFactory blockFactory, int rowCount, boolean failOnLookup) {
            this.blockFactory = blockFactory;
            this.rowCount = rowCount;
            this.failOnLookup = failOnLookup;
        }

        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {
            addBlock(positionOffset, groupIds);
        }

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {
            addBlock(positionOffset, groupIds);
        }

        @Override
        public void add(int positionOffset, IntVector groupIds) {
            for (int p = 0; p < groupIds.getPositionCount(); p++) {
                addRow(positionOffset + p, groupIds.getInt(p));
            }
        }

        private void addBlock(int positionOffset, IntBlock groupIds) {
            for (int p = 0; p < groupIds.getPositionCount(); p++) {
                int first = groupIds.getFirstValueIndex(p);
                int end = groupIds.getValueCount(p) + first;
                for (int i = first; i < end; i++) {
                    addRow(positionOffset + p, groupIds.getInt(i));
                }
            }
        }

        private void addRow(int row, int group) {
            if (group == groupCount) {
                if (rows != null) {
                    rows.set(group, row);
                }
                groupCount++;
                return;
            }
            if (failOnLookup == false) {
                // TODO double check these errors over REST once we have LOOKUP
                throw new IllegalArgumentException("found a duplicate row");
            }
            if (rows == null) {
                rows = blockFactory.bigArrays().newIntArray(rowCount, false);
                for (int g = 0; g < groupCount; g++) {
                    rows.set(g, g);
                }
                repeated = blockFactory.newIntVectorBuilder(1);
            }
            repeated.appendInt(row);
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(repeated);
        }
    }

    /**
     * A hash of the first keys of {@code rows}.
     */
    private static PackedValuesBlockHash firstKeys(BlockFactory blockFactory, Block firstKey, IntVector.Builder rows) {
        List<BlockHash.GroupSpec> group = List.of(new BlockHash.GroupSpec(0, firstKey.elementType()));
        PackedValuesBlockHash hash = BlockHash.buildPackedValuesBlockHash(group, blockFactory, EMIT_BATCH_SIZE);
        boolean success = false;
        try (
            IntBlock positions = rows.build().asBlock();
            ReleasableIterator<? extends Block> values = firstKey.lookup(positions, BlockFactory.DEFAULT_MAX_BLOCK_PRIMITIVE_ARRAY_SIZE)
        ) {
            while (values.hasNext()) {
                try (Block block = values.next()) {
                    hash.add(new Page(block), IGNORE_GROUPS);
                }
            }
            success = true;
            return hash;
        } finally {
            if (success == false) {
                Releasables.closeExpectNoException(hash);
            }
        }
    }

    private static final GroupingAggregatorFunction.AddInput IGNORE_GROUPS = new GroupingAggregatorFunction.AddInput() {
        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {}

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {}

        @Override
        public void add(int positionOffset, IntVector groupIds) {}

        @Override
        public void close() {}
    };

    @Override
    public ReleasableIterator<IntBlock> lookup(Page page, BlockFactory blockFactory, ByteSizeValue targetBlockSize) {
        if (repeated == null) {
            return hash.lookup(page, blockFactory, targetBlockSize);
        }
        failOnRepeated(page.getBlock(0), blockFactory, targetBlockSize);
        return new RowsOfGroups(hash.lookup(page, blockFactory, targetBlockSize), blockFactory);
    }

    /**
     * Fails if a row of {@code firstKey} holds the first key of a row that repeats a key.
     */
    private void failOnRepeated(Block firstKey, BlockFactory blockFactory, ByteSizeValue targetBlockSize) {
        try (ReleasableIterator<IntBlock> found = repeated.lookup(new Page(firstKey), blockFactory, targetBlockSize)) {
            while (found.hasNext()) {
                try (IntBlock groups = found.next()) {
                    for (int p = 0; p < groups.getPositionCount(); p++) {
                        if (groups.isNull(p) == false) {
                            throw new IllegalArgumentException("found a duplicate row");
                        }
                    }
                }
            }
        }
    }

    /**
     * Turns the groups the hash found into the rows that hold their keys.
     */
    private final class RowsOfGroups implements ReleasableIterator<IntBlock> {
        private final ReleasableIterator<IntBlock> groups;
        private final BlockFactory blockFactory;

        private RowsOfGroups(ReleasableIterator<IntBlock> groups, BlockFactory blockFactory) {
            this.groups = groups;
            this.blockFactory = blockFactory;
        }

        @Override
        public boolean hasNext() {
            return groups.hasNext();
        }

        @Override
        public IntBlock next() {
            try (IntBlock found = groups.next(); IntBlock.Builder result = blockFactory.newIntBlockBuilder(found.getPositionCount())) {
                for (int p = 0; p < found.getPositionCount(); p++) {
                    int count = found.getValueCount(p);
                    int first = found.getFirstValueIndex(p);
                    if (count == 0) {
                        result.appendNull();
                    } else if (count == 1) {
                        result.appendInt(rows.get(found.getInt(first)));
                    } else {
                        result.beginPositionEntry();
                        for (int i = first; i < first + count; i++) {
                            result.appendInt(rows.get(found.getInt(i)));
                        }
                        result.endPositionEntry();
                    }
                }
                return result.build();
            }
        }

        @Override
        public void close() {
            groups.close();
        }
    }

    @Override
    public String toString() {
        return hash.toString();
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(hash, rows, repeated);
    }
}
