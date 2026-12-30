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
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.swisshash.SwissHashFactory;

import java.util.ArrayList;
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

    public void testVectorPathMatchesMultivalueAddWorkForLongBooleanAndTenColumns() {
        assumeTrue("Vector API required", SwissHashFactory.getInstance() != null);
        // [LONG, LONG]
        assertVectorMatchesMvAddWork(
            List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.LONG)),
            false,
            false
        );
        // [BOOLEAN, INT]
        assertVectorMatchesMvAddWork(
            List.of(new BlockHash.GroupSpec(0, ElementType.BOOLEAN), new BlockHash.GroupSpec(1, ElementType.INT)),
            false,
            false
        );
        // 10 columns (> 8) exercises long null mask on both paths.
        assertVectorMatchesMvAddWork(
            List.of(
                new BlockHash.GroupSpec(0, ElementType.LONG),
                new BlockHash.GroupSpec(1, ElementType.INT),
                new BlockHash.GroupSpec(2, ElementType.BOOLEAN),
                new BlockHash.GroupSpec(3, ElementType.INT),
                new BlockHash.GroupSpec(4, ElementType.BOOLEAN),
                new BlockHash.GroupSpec(5, ElementType.LONG),
                new BlockHash.GroupSpec(6, ElementType.INT),
                new BlockHash.GroupSpec(7, ElementType.BOOLEAN),
                new BlockHash.GroupSpec(8, ElementType.INT),
                new BlockHash.GroupSpec(9, ElementType.BOOLEAN)
            ),
            true,
            false
        );
    }

    public void testNullableBatchMatchesMultivalueAddWorkForLongBooleanAndTenColumns() {
        assumeTrue("Vector API required", SwissHashFactory.getInstance() != null);
        // [LONG, LONG]
        assertVectorMatchesMvAddWork(
            List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.LONG)),
            false,
            true
        );
        // [BOOLEAN, INT]
        assertVectorMatchesMvAddWork(
            List.of(new BlockHash.GroupSpec(0, ElementType.BOOLEAN), new BlockHash.GroupSpec(1, ElementType.INT)),
            false,
            true
        );
        // 10 columns (> 8) exercises long null mask on both paths.
        assertVectorMatchesMvAddWork(
            List.of(
                new BlockHash.GroupSpec(0, ElementType.LONG),
                new BlockHash.GroupSpec(1, ElementType.INT),
                new BlockHash.GroupSpec(2, ElementType.BOOLEAN),
                new BlockHash.GroupSpec(3, ElementType.INT),
                new BlockHash.GroupSpec(4, ElementType.BOOLEAN),
                new BlockHash.GroupSpec(5, ElementType.LONG),
                new BlockHash.GroupSpec(6, ElementType.INT),
                new BlockHash.GroupSpec(7, ElementType.BOOLEAN),
                new BlockHash.GroupSpec(8, ElementType.INT),
                new BlockHash.GroupSpec(9, ElementType.BOOLEAN)
            ),
            true,
            true
        );
    }

    public void testNullableThenNonNullVectorCrossesNullPageBoundary() {
        assumeTrue("Vector API required", SwissHashFactory.getInstance() != null);
        final List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.LONG)
        );
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(16));
        final BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        final int nullRows = 16;
        final int vecRows = 1_200; // crosses the 1,024-id key/null page boundary after seenNull is enabled
        final Block[] nullBlocks = new Block[2];
        final Block[] vecBlocks = new Block[2];
        try (PackedValuesBlockHash hash = new PackedValuesBlockHash(specs, factory, 64)) {
            assertThat(hash.fixedLongsHash, notNullValue());

            // First batch introduces a null so FixedLongsSwissHash enables null-mask tracking.
            try (
                LongBlock.Builder b0 = factory.newLongBlockBuilder(nullRows);
                LongBlock.Builder b1 = factory.newLongBlockBuilder(nullRows)
            ) {
                for (int i = 0; i < nullRows; i++) {
                    if (i == 0) {
                        b0.appendNull();
                        b1.appendLong(0L);
                    } else {
                        b0.appendLong(i);
                        b1.appendLong(i * 10L);
                    }
                }
                nullBlocks[0] = b0.build();
                nullBlocks[1] = b1.build();
            }
            addAndCapture(hash, new Page(nullBlocks), nullRows);

            // Second batch is strictly non-null vectors, hitting bulkAdd2 while seenNull is true across page 1.
            try (LongBlock.Builder b0 = factory.newLongBlockBuilder(vecRows); LongBlock.Builder b1 = factory.newLongBlockBuilder(vecRows)) {
                for (int i = 0; i < vecRows; i++) {
                    b0.appendLong(10_000L + i);
                    b1.appendLong(20_000L + i);
                }
                vecBlocks[0] = b0.build();
                vecBlocks[1] = b1.build();
            }
            assertThat("col 0 must be a non-null vector", vecBlocks[0].asVector(), notNullValue());
            assertThat("col 1 must be a non-null vector", vecBlocks[1].asVector(), notNullValue());

            final int[] ids = addAndCapture(hash, new Page(vecBlocks), vecRows);
            final int[] repeatIds = addAndCapture(hash, new Page(vecBlocks), vecRows);
            for (int i = 0; i < vecRows; i++) {
                assertThat("repeat group id mismatch at row " + i, repeatIds[i], equalTo(ids[i]));
            }
            assertThat(hash.fixedLongsHash.size(), equalTo((long) (nullRows + vecRows)));
        } finally {
            Releasables.close(vecBlocks);
            Releasables.close(nullBlocks);
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private void assertVectorMatchesMvAddWork(List<BlockHash.GroupSpec> specs, boolean expectLongNullMask, boolean withNulls) {
        final int n = 16;
        final int cols = specs.size();
        final LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(16));
        final BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        final Block[] vecBlocks = new Block[cols];
        final Block[] mvBlocks = new Block[cols];
        try (
            PackedValuesBlockHash vecHash = new PackedValuesBlockHash(specs, factory, 64);
            PackedValuesBlockHash mvHash = new PackedValuesBlockHash(specs, factory, 64)
        ) {
            assertThat(vecHash.fixedLongsHash, notNullValue());
            assertThat(mvHash.fixedLongsHash, notNullValue());
            assertThat(vecHash.fixedLongsHash.useLongNullMask(), equalTo(expectLongNullMask));
            assertThat(mvHash.fixedLongsHash.useLongNullMask(), equalTo(expectLongNullMask));

            for (int c = 0; c < cols; c++) {
                final int col = c;
                switch (specs.get(c).elementType()) {
                    case LONG -> {
                        try (
                            LongBlock.Builder vb = factory.newLongBlockBuilder(n);
                            LongBlock.Builder mb = factory.newLongBlockBuilder(n + 1)
                        ) {
                            for (int i = 0; i < n; i++) {
                                if (withNulls && (i + col) % 5 == 0) {
                                    vb.appendNull();
                                    mb.appendNull();
                                } else {
                                    long val = (i % 7) * 1_000_000_000L + col;
                                    vb.appendLong(val);
                                    mb.appendLong(val);
                                }
                            }
                            if (col == 0) {
                                mb.beginPositionEntry().appendLong(99L).appendLong(100L).endPositionEntry();
                            } else {
                                mb.appendLong(col);
                            }
                            vecBlocks[c] = vb.build();
                            mvBlocks[c] = mb.build();
                        }
                    }
                    case INT -> {
                        try (IntBlock.Builder vb = factory.newIntBlockBuilder(n); IntBlock.Builder mb = factory.newIntBlockBuilder(n + 1)) {
                            for (int i = 0; i < n; i++) {
                                if (withNulls && (i + col) % 5 == 0) {
                                    vb.appendNull();
                                    mb.appendNull();
                                } else {
                                    int val = (i % 7) * 100 + col;
                                    vb.appendInt(val);
                                    mb.appendInt(val);
                                }
                            }
                            if (col == 0) {
                                mb.beginPositionEntry().appendInt(99).appendInt(100).endPositionEntry();
                            } else {
                                mb.appendInt(col);
                            }
                            vecBlocks[c] = vb.build();
                            mvBlocks[c] = mb.build();
                        }
                    }
                    case BOOLEAN -> {
                        try (
                            BooleanBlock.Builder vb = factory.newBooleanBlockBuilder(n);
                            BooleanBlock.Builder mb = factory.newBooleanBlockBuilder(n + 1)
                        ) {
                            for (int i = 0; i < n; i++) {
                                if (withNulls && (i + col) % 5 == 0) {
                                    vb.appendNull();
                                    mb.appendNull();
                                } else {
                                    boolean val = ((i + col) & 1) == 0;
                                    vb.appendBoolean(val);
                                    mb.appendBoolean(val);
                                }
                            }
                            if (col == 0) {
                                mb.beginPositionEntry().appendBoolean(false).appendBoolean(true).endPositionEntry();
                            } else {
                                mb.appendBoolean(true);
                            }
                            vecBlocks[c] = vb.build();
                            mvBlocks[c] = mb.build();
                        }
                    }
                    default -> throw new AssertionError("unexpected type: " + specs.get(c).elementType());
                }
                if (withNulls == false) {
                    assertThat("col " + col + " must take the non-null vector path", vecBlocks[c].asVector(), notNullValue());
                }
            }

            final int[] vecIds = addAndCapture(vecHash, new Page(vecBlocks), n);
            final List<Integer> mvIds = new ArrayList<>(n + 1);
            final int[] mvValueCount = { 0 };
            mvHash.add(new Page(mvBlocks), new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    for (int i = 0; i < groupIds.getPositionCount(); i++) {
                        mvValueCount[0] += groupIds.getValueCount(i);
                        mvIds.add(groupIds.getInt(i));
                    }
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    fail("unexpected big block");
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    mvValueCount[0] += groupIds.getPositionCount();
                    for (int i = 0; i < groupIds.getPositionCount(); i++) {
                        mvIds.add(groupIds.getInt(i));
                    }
                }

                @Override
                public void close() {}
            });

            // All single-valued positions must receive identical group ids on vector and FixedLongsAddWork paths.
            for (int i = 0; i < n; i++) {
                assertThat("group id mismatch at row " + i + " for " + specs, mvIds.get(i), equalTo(vecIds[i]));
            }
            // The trailing MV row keeps 1 output position containing 2 expanded group ids.
            assertThat(mvIds.size(), equalTo(n + 1));
            assertThat(mvValueCount[0], equalTo(n + 2));

            // Cross-hash getKeys round-trip matches for every key produced by the vector path.
            try (IntVector sel = vecHash.nonEmpty()) {
                final Block[] vk = vecHash.getKeys(sel);
                final Block[] mk = mvHash.getKeys(sel);
                try {
                    assertThat(vk.length, equalTo(cols));
                    assertThat(mk.length, equalTo(cols));
                    for (int c = 0; c < cols; c++) {
                        for (int r = 0; r < sel.getPositionCount(); r++) {
                            assertThat("null mismatch col=" + c + " row=" + r, mk[c].isNull(r), equalTo(vk[c].isNull(r)));
                            if (vk[c].isNull(r) == false) {
                                switch (specs.get(c).elementType()) {
                                    case LONG -> assertThat(((LongBlock) mk[c]).getLong(r), equalTo(((LongBlock) vk[c]).getLong(r)));
                                    case INT -> assertThat(((IntBlock) mk[c]).getInt(r), equalTo(((IntBlock) vk[c]).getInt(r)));
                                    case BOOLEAN -> assertThat(
                                        ((BooleanBlock) mk[c]).getBoolean(r),
                                        equalTo(((BooleanBlock) vk[c]).getBoolean(r))
                                    );
                                    default -> throw new AssertionError("unexpected type: " + specs.get(c).elementType());
                                }
                            }
                        }
                    }
                } finally {
                    Releasables.close(vk);
                    Releasables.close(mk);
                }
            }

            // Re-adding the MV page into vecHash must reuse the exact same group ids for the first n rows.
            final int[] readded = new int[n + 2];
            final int[] pos = { 0 };
            vecHash.add(new Page(mvBlocks), new GroupingAggregatorFunction.AddInput() {
                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    for (int i = 0; i < groupIds.getPositionCount(); i++) {
                        readded[pos[0]++] = groupIds.getInt(i);
                    }
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    fail("unexpected big block");
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    for (int i = 0; i < groupIds.getPositionCount(); i++) {
                        readded[pos[0]++] = groupIds.getInt(i);
                    }
                }

                @Override
                public void close() {}
            });
            for (int i = 0; i < n; i++) {
                assertThat("re-add group id mismatch at row " + i, readded[i], equalTo(vecIds[i]));
            }
        } finally {
            Releasables.close(vecBlocks);
            Releasables.close(mvBlocks);
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    private static int[] addAndCapture(PackedValuesBlockHash hash, Page page, int n) {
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
        return captured;
    }
}
