/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.swisshash.SwissHashFactory;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

/**
 * Tests {@link PackedValuesBlockHash} on the {@code FixedLongsSwissHash} path (all-fixed-width non-NULL keys).
 */
public class PackedValuesBlockHashFixedWidthTests extends BlockHashTestCase {

    private static final PartitionedHashTable.PartitionSplitter NOOP_SPLITTER = new PartitionedHashTable.PartitionSplitter() {
        @Override
        public void split(int firstId, short[] shiftedIds, int batchSize, int[] batchPartitionCounts, int[] partitionOffsets) {}

        @Override
        public void release(CircuitBreaker breaker) {}
    };

    public void testFourIntShapeRoutingAndRoundTrip() {
        assumeTrue("Vector API required", SwissHashFactory.getInstance() != null);
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(32));
        final BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        final List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.INT),
            new BlockHash.GroupSpec(1, ElementType.INT),
            new BlockHash.GroupSpec(2, ElementType.INT),
            new BlockHash.GroupSpec(3, ElementType.INT)
        );
        try (
            PackedValuesBlockHash hash = new PackedValuesBlockHash(specs, factory, 128);
            PackedValuesBlockHash dst = new PackedValuesBlockHash(specs, factory, 128)
        ) {
            assertThat(hash.fixedLongsHash, notNullValue());
            assertThat(hash.bytesRefHash, nullValue());

            final int n = 2_000;
            try (
                IntBlock.Builder b0 = factory.newIntBlockBuilder(n);
                IntBlock.Builder b1 = factory.newIntBlockBuilder(n);
                IntBlock.Builder b2 = factory.newIntBlockBuilder(n);
                IntBlock.Builder b3 = factory.newIntBlockBuilder(n)
            ) {
                for (int i = 0; i < n; i++) {
                    final int ip = i % 350;
                    b0.appendInt(ip);
                    b1.appendInt(ip - 1);
                    b2.appendInt(ip - 2);
                    b3.appendInt(ip - 3);
                }
                try (Block c0 = b0.build(); Block c1 = b1.build(); Block c2 = b2.build(); Block c3 = b3.build()) {
                    final Page page = new Page(c0, c1, c2, c3);
                    final int[] captured = new int[n];
                    hash.add(page, new GroupingAggregatorFunction.AddInput() {
                        @Override
                        public void add(int positionOffset, IntArrayBlock groupIds) {
                            for (int i = 0; i < groupIds.getPositionCount(); i++) {
                                captured[positionOffset + i] = groupIds.getInt(i);
                            }
                        }

                        @Override
                        public void add(int positionOffset, IntBigArrayBlock groupIds) {
                            fail("unexpected big block");
                        }

                        @Override
                        public void add(int positionOffset, IntVector groupIds) {
                            for (int i = 0; i < groupIds.getPositionCount(); i++) {
                                captured[positionOffset + i] = groupIds.getInt(i);
                            }
                        }

                        @Override
                        public void close() {}
                    });
                    assertThat(hash.numKeys(), equalTo(350));
                    assertThat(
                        hash.toString(),
                        startsWith("PackedValuesBlockHash{groups=[0:INT, 1:INT, 2:INT, 3:INT], entries=350, size=")
                    );

                    try (ReleasableIterator<IntBlock> it = hash.lookup(page, ByteSizeValue.ofKb(64))) {
                        int seen = 0;
                        while (it.hasNext()) {
                            try (IntBlock out = it.next()) {
                                for (int i = 0; i < out.getPositionCount(); i++) {
                                    assertThat(out.getInt(i), equalTo(captured[seen++]));
                                }
                            }
                        }
                        assertThat(seen, equalTo(n));
                    }

                    // Split + combine preserves distinct count.
                    final PartitionedHashTable.PartitionedHashKeys part = hash.splitPartition(breaker, NOOP_SPLITTER);
                    int merged = 0;
                    try {
                        for (int p = 0; p < PartitionedHashTable.NUM_PARTITIONS; p++) {
                            dst.clear();
                            final int c = part.keysInPartition(p);
                            if (c > 0) {
                                dst.combinePartition(part, p, new int[c]);
                                part.releasePartition(breaker, p);
                            }
                            merged += dst.numKeys();
                        }
                    } finally {
                        part.releaseAll(breaker);
                    }
                    assertThat(merged, equalTo(350));
                }
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testElementTypeNullStaysOnBytesRefHash() {
        final BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        final List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.INT),
            new BlockHash.GroupSpec(1, ElementType.NULL)
        );
        try (PackedValuesBlockHash hash = new PackedValuesBlockHash(specs, factory, 64)) {
            assertThat(hash.fixedLongsHash, nullValue());
            assertThat(hash.bytesRefHash, notNullValue());
        }
    }

    public void testRawDoubleBitsAndNullableSingleValue() {
        assumeTrue("Vector API required", SwissHashFactory.getInstance() != null);
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(16));
        final BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        final List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.INT),
            new BlockHash.GroupSpec(1, ElementType.DOUBLE)
        );
        try (PackedValuesBlockHash hash = new PackedValuesBlockHash(specs, factory, 64)) {
            assertThat(hash.fixedLongsHash, notNullValue());
            try (IntBlock.Builder ints = factory.newIntBlockBuilder(5); DoubleBlock.Builder dbls = factory.newDoubleBlockBuilder(5)) {
                ints.appendInt(1);
                dbls.appendDouble(0.0d);
                ints.appendInt(1);
                dbls.appendDouble(-0.0d);
                ints.appendNull();
                dbls.appendDouble(0.0d);
                ints.appendInt(1);
                dbls.appendNull();
                ints.appendInt(1);
                dbls.appendDouble(Double.longBitsToDouble(0x7ff8_0000_0000_0001L));
                try (Block ib = ints.build(); Block db = dbls.build()) {
                    hash.add(new Page(ib, db), new GroupingAggregatorFunction.AddInput() {
                        @Override
                        public void add(int positionOffset, IntArrayBlock groupIds) {}

                        @Override
                        public void add(int positionOffset, IntBigArrayBlock groupIds) {}

                        @Override
                        public void add(int positionOffset, IntVector groupIds) {}

                        @Override
                        public void close() {}
                    });
                    assertThat(hash.numKeys(), equalTo(5));
                    try (IntVector sel = hash.nonEmpty()) {
                        final Block[] keys = hash.getKeys(sel);
                        try {
                            assertThat(keys[0].isNull(2), equalTo(true));
                            assertThat(keys[1].isNull(3), equalTo(true));
                        } finally {
                            for (Block k : keys) {
                                k.close();
                            }
                        }
                    }
                }
            }
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }
}
