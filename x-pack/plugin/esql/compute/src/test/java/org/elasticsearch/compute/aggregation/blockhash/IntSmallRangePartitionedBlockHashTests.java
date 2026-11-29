/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.RandomBlock;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Partitions an {@link IntBlockHash} whose keys all lie in the small range that it speculates on, so the table still holds them in
 * plain arrays when the partitioning starts. {@link IntPartitionedBlockHashTests} draws keys from the whole {@code int} range,
 * which leaves the speculation on the first page, and so never partitions a hash that has to migrate first.
 * <p>
 *     Partitioning starts once the hash has between 128 and 1024 keys, so the keys are drawn from a range that is large enough to
 *     reach that, and still fits in the speculation.
 * </p>
 */
public class IntSmallRangePartitionedBlockHashTests extends PartitionedBlockHashTestCase {
    @Override
    protected List<ElementType> keyTypes() {
        return List.of(ElementType.INT);
    }

    @Override
    protected PartitionedBlockHash newBlockHash(List<BlockHash.GroupSpec> groups, BlockFactory blockFactory, int emitBatchSize) {
        return new IntBlockHash(groups.get(0).channel(), blockFactory);
    }

    /**
     * Pages with keys in {@code [0, range)}, with nulls and multivalued positions, and sometimes one key out of range on a page,
     * so that both the migration that partitioning forces and the one that a stray key causes are covered.
     */
    @Override
    protected List<Page> randomPages(BlockFactory blockFactory, List<BlockHash.GroupSpec> groups) {
        int range = between(1_500, SmallRangeIntHash.DEFAULT_RANGE);
        int pageCount = between(5, 20);
        int outlierPage = randomBoolean() ? -1 : between(0, pageCount - 1);
        List<Page> pages = new ArrayList<>(pageCount);
        for (int i = 0; i < pageCount; i++) {
            int positionCount = between(500, 1_000);
            int outlierPosition = i == outlierPage ? between(0, positionCount - 1) : -1;
            Block keys;
            try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(positionCount)) {
                for (int p = 0; p < positionCount; p++) {
                    if (p == outlierPosition) {
                        // Out of the speculated range for sure: range itself may be smaller than DEFAULT_RANGE, which a key just above
                        // it would still be inside
                        builder.appendInt(randomBoolean() ? -1 : SmallRangeIntHash.DEFAULT_RANGE + between(0, 100));
                    } else if (randomInt(19) == 0) {
                        builder.appendNull();
                    } else if (randomInt(4) == 0) {
                        builder.beginPositionEntry();
                        for (int v = between(2, 3); v > 0; v--) {
                            builder.appendInt(between(0, range - 1));
                        }
                        builder.endPositionEntry();
                    } else {
                        builder.appendInt(between(0, range - 1));
                    }
                }
                keys = builder.build();
            }
            Block values = RandomBlock.randomBlock(blockFactory, ElementType.INT, positionCount, false, 0, 2, 0, 0).block();
            pages.add(new Page(keys, values));
        }
        return pages;
    }

    /**
     * Splitting a hash that still holds its keys in arrays migrates it first, so that every key is split, and looking for the Swiss
     * hash to pre-size it does not migrate.
     */
    public void testSplitMigratesADirectHash() {
        assumeTrue("partitioning needs the Swiss hash", PartitionedBlockHash.supportPartitioning());
        BlockFactory blockFactory = blockFactory();
        int keys = between(2, SmallRangeIntHash.DEFAULT_RANGE);
        int[] values = new int[keys];
        for (int i = 0; i < keys; i++) {
            values[i] = i;
        }
        try (IntBlockHash hash = new IntBlockHash(0, blockFactory)) {
            Page page = new Page(blockFactory.newIntArrayVector(values, keys).asBlock());
            try {
                hash.add(page, new NoopAddInput());
            } finally {
                page.releaseBlocks();
            }
            SmallRangeIntHash table = (SmallRangeIntHash) hash.hash;
            assertTrue("keys in the speculated range keep the arrays", table.isDirect());

            hash.ensureCapacity(100_000);
            assertTrue("pre-sizing must not migrate", table.isDirect());

            assertSplitCountsEveryKey(blockFactory, hash, keys);
            assertFalse("splitting migrates to the Swiss hash", table.isDirect());
            assertThat("ids are the same after the migration", table.find(keys - 1), equalTo((long) keys - 1));
        }
    }

    /**
     * A key out of range migrates the table while pages are added, before any partitioning, so the split starts from a hash that the
     * keys migrated and not from one that the split has to migrate.
     */
    public void testKeyOutOfRangeMigratesBeforeTheSplit() {
        assumeTrue("partitioning needs the Swiss hash", PartitionedBlockHash.supportPartitioning());
        BlockFactory blockFactory = blockFactory();
        int inRange = between(2, SmallRangeIntHash.DEFAULT_RANGE);
        int[] values = new int[inRange + 1];
        for (int i = 0; i < inRange; i++) {
            values[i] = i;
        }
        int outlier = randomBoolean() ? -1 : SmallRangeIntHash.DEFAULT_RANGE + between(0, 100);
        values[inRange] = outlier;
        try (IntBlockHash hash = new IntBlockHash(0, blockFactory)) {
            Page page = new Page(blockFactory.newIntArrayVector(values, values.length).asBlock());
            try {
                hash.add(page, new NoopAddInput());
            } finally {
                page.releaseBlocks();
            }
            SmallRangeIntHash table = (SmallRangeIntHash) hash.hash;
            assertFalse("the key out of range migrated the table, not the split", table.isDirect());

            assertSplitCountsEveryKey(blockFactory, hash, values.length);
            assertThat(table.find(outlier), equalTo((long) inRange));
            assertThat(table.find(inRange - 1), equalTo((long) inRange - 1));
        }
    }

    private void assertSplitCountsEveryKey(BlockFactory blockFactory, IntBlockHash hash, int keys) {
        int[] split = new int[1];
        PartitionedHashTable.PartitionSplitter splitter = new PartitionedHashTable.PartitionSplitter() {
            @Override
            public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {
                for (int count : batchPartitionCounts) {
                    split[0] += count;
                }
            }

            @Override
            public void release(CircuitBreaker breaker) {}
        };
        PartitionedHashTable.PartitionedHashKeys partitioned = hash.splitPartition(blockFactory.breaker(), splitter);
        try {
            assertThat("every key is split", split[0], equalTo(keys));
            int inPartitions = 0;
            for (int partition = 0; partition < PartitionedHashTable.NUM_PARTITIONS; partition++) {
                inPartitions += partitioned.keysInPartition(partition);
            }
            assertThat(inPartitions, equalTo(keys));
        } finally {
            partitioned.releaseAll(blockFactory.breaker());
        }
    }

    private static final class NoopAddInput implements GroupingAggregatorFunction.AddInput {
        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {}

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {}

        @Override
        public void add(int positionOffset, IntVector groupIds) {}

        @Override
        public void close() {}
    }
}
