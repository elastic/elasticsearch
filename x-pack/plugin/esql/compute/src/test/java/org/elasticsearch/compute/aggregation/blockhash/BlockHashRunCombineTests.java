/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Rounding;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.MaxLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.MinLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.SumLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.ValuesBytesRefAggregatorFunctionSupplier;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.PageConsumerOperator;
import org.elasticsearch.compute.operator.TimeSeriesAggregationOperator;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestWarningsSource;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.swisshash.LongLongSwissHash;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Verifies parity and circuit-breaker accounting for {@code BlockHash} adjacent-row run combining across
 * {@link PackedValuesBlockHash} ({@code FixedLongsBatchWork} and {@code VariableWidthBatchWork}),
 * {@link LongIntBlockHash}, and {@link LongBytesRefBlockHash}.
 */
public class BlockHashRunCombineTests extends ComputeTestCase {

    private static final int EMIT_BATCH_SIZE = 512;

    private enum Shape {
        UNIQUE,
        SINGLE_RUN,
        ALTERNATING,
        RUNS_CROSSING_128,
        SINGLE_ROW_PAGES,
        RANDOM_RUNS
    }

    public void testFixedLongsWordPairParity() {
        List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.INT),
            new BlockHash.GroupSpec(2, ElementType.INT)
        );
        for (Shape shape : Shape.values()) {
            assertPackedParity(specs, shape, false, false);
        }
    }

    public void testFixedLongsGeneralAndNullParity() {
        List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.LONG),
            new BlockHash.GroupSpec(2, ElementType.INT),
            new BlockHash.GroupSpec(3, ElementType.BOOLEAN)
        );
        for (Shape shape : Shape.values()) {
            assertPackedParity(specs, shape, true, false);
        }
    }

    public void testVariableWidthMixedOrdinalAndDirectParity() {
        List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.BYTES_REF),
            new BlockHash.GroupSpec(2, ElementType.INT),
            new BlockHash.GroupSpec(3, ElementType.BOOLEAN)
        );
        for (Shape shape : Shape.values()) {
            assertPackedParity(specs, shape, false, true);
            assertPackedParity(specs, shape, true, true);
        }
    }

    public void testVariableWidthAdaptiveBailoutAfter64Rows() {
        // Add a constant third column so BlockHash.build dispatches to PackedValuesBlockHash rather than LongBytesRefBlockHash.
        List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.BYTES_REF),
            new BlockHash.GroupSpec(2, ElementType.INT)
        );
        // First 64 rows have only 2 repeats (< 4), followed by long runs starting at row 64.
        int n = 256;
        long[] lKeys = new long[n];
        String[] sKeys = new String[n];
        for (int i = 0; i < 64; i++) {
            int k = (i == 10) ? 9 : (i == 20 ? 19 : i);
            lKeys[i] = k;
            sKeys[i] = "k_" + k;
        }
        for (int i = 64; i < n; i++) {
            int k = 1000 + (i - 64) / 32;
            lKeys[i] = k;
            sKeys[i] = "k_" + k;
        }
        assertVariableWidthExactParity(specs, lKeys, sKeys, false, false);
        assertVariableWidthExactParity(specs, lKeys, sKeys, true, false);
        assertVariableWidthExactParity(specs, lKeys, sKeys, false, true);
    }

    public void testNullNeverCombinesWithZeroOrEmptyString() {
        List<BlockHash.GroupSpec> fixedSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.LONG),
            new BlockHash.GroupSpec(2, ElementType.INT)
        );
        long[] col0 = { 0L, 0L, 0L, 0L, 0L, 0L };
        boolean[] null0 = { true, true, false, false, true, false };
        long[] col1 = { 0L, 0L, 0L, 0L, 0L, 0L };
        boolean[] null1 = { false, true, true, false, false, false };
        int[] col2 = { 0, 0, 0, 0, 0, 0 };
        boolean[] null2 = { false, false, false, false, false, true };
        try (Block b0 = buildLongBlock(col0, null0); Block b1 = buildLongBlock(col1, null1); Block b2 = buildIntBlock(col2, null2)) {
            Page page = new Page(b0, b1, b2);
            int[] disabled = collectIds(fixedSpecs, List.of(page), false, PackedValuesBlockHash.class);
            int[] enabled = collectIds(fixedSpecs, List.of(page), true, PackedValuesBlockHash.class);
            assertThat(enabled, equalTo(disabled));
            // Rows 0 and 4 share (null, 0, 0); all other rows have distinct null masks.
            assertThat(enabled[0], equalTo(enabled[4]));
            assertThat(Arrays.stream(enabled).distinct().count(), equalTo(5L));
        }

        // Add a constant third column so BlockHash.build dispatches to PackedValuesBlockHash rather than LongBytesRefBlockHash.
        List<BlockHash.GroupSpec> varSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.BYTES_REF),
            new BlockHash.GroupSpec(2, ElementType.INT)
        );
        String[] sCol = { "", "", "", "", "a", "a" };
        boolean[] sNull = { true, true, false, false, true, false };
        long[] lCol = { 0L, 0L, 0L, 0L, 0L, 0L };
        boolean[] lNull = { false, false, false, true, false, false };
        int[] iCol = { 0, 0, 0, 0, 0, 0 };
        try (
            Block b0 = buildLongBlock(lCol, lNull);
            Block b1 = buildBytesRefBlock(sCol, sNull, false);
            Block b2 = buildIntBlock(iCol, null)
        ) {
            Page page = new Page(b0, b1, b2);
            int[] disabled = collectIds(varSpecs, List.of(page), false, PackedValuesBlockHash.class);
            int[] enabled = collectIds(varSpecs, List.of(page), true, PackedValuesBlockHash.class);
            assertThat(enabled, equalTo(disabled));
            // Rows 0, 1, and 4 share (0, null, 0); rows 2, 3, and 5 are distinct.
            assertThat(enabled[0], equalTo(enabled[1]));
            assertThat(enabled[0], equalTo(enabled[4]));
            assertThat(Arrays.stream(enabled).distinct().count(), equalTo(4L));
        }
    }

    public void testDoubleRawBitEqualityFixedAndVariableWidth() {
        double nan1 = Double.longBitsToDouble(0x7ff8000000000001L);
        double nan2 = Double.longBitsToDouble(0x7ff8000000000002L);
        double[] dVals = { +0.0, +0.0, -0.0, -0.0, +0.0, nan1, nan1, nan2, nan2, Double.NaN, Double.NaN };
        long[] lVals = new long[dVals.length];
        String[] sVals = new String[dVals.length];
        Arrays.fill(sVals, "s");

        List<BlockHash.GroupSpec> fixedSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.DOUBLE),
            new BlockHash.GroupSpec(1, ElementType.LONG)
        );
        try (Block db = buildDoubleBlock(dVals, null); Block lb = buildLongBlock(lVals, null)) {
            Page page = new Page(db, lb);
            int[] disabled = collectIds(fixedSpecs, List.of(page), false);
            int[] enabled = collectIds(fixedSpecs, List.of(page), true);
            assertThat(enabled, equalTo(disabled));
        }

        List<BlockHash.GroupSpec> varSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.DOUBLE),
            new BlockHash.GroupSpec(1, ElementType.BYTES_REF)
        );
        try (Block db = buildDoubleBlock(dVals, null); Block sb = buildBytesRefBlock(sVals, null, false)) {
            Page page = new Page(db, sb);
            int[] disabled = collectIds(varSpecs, List.of(page), false);
            int[] enabled = collectIds(varSpecs, List.of(page), true);
            assertThat(enabled, equalTo(disabled));
        }
    }

    public void testLongIntBulkAddPathParity() {
        final int prefillBatch = 4_096;
        final int maxPrefillKeys = 200_000;
        final int[] mixedChunkPageSizes = { 549, 300, 128, 37 };
        for (boolean reverse : new boolean[] { false, true }) {
            List<BlockHash.GroupSpec> liSpecs = reverse
                ? List.of(new BlockHash.GroupSpec(0, ElementType.INT), new BlockHash.GroupSpec(1, ElementType.LONG))
                : List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
            LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(64));
            BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            try (
                LongIntBlockHash disabled = new LongIntBlockHash(liSpecs, bf, EMIT_BATCH_SIZE, reverse, false);
                LongIntBlockHash enabled = new LongIntBlockHash(liSpecs, bf, EMIT_BATCH_SIZE, reverse, true)
            ) {
                int nextKey = 0;
                while (disabled.hash.supportBulkAdd() == false && nextKey < maxPrefillKeys) {
                    long[] ls = new long[prefillBatch];
                    int[] is = new int[prefillBatch];
                    for (int i = 0; i < prefillBatch; i++) {
                        ls[i] = nextKey;
                        is[i] = nextKey;
                        nextKey++;
                    }
                    try (Page prefill = reverse ? new Page(intVec(bf, is), longVec(bf, ls)) : new Page(longVec(bf, ls), intVec(bf, is))) {
                        disabled.add(prefill, NoopAddInput.INSTANCE);
                        enabled.add(prefill, NoopAddInput.INSTANCE);
                    }
                }
                if (disabled.hash instanceof LongLongSwissHash) {
                    assertTrue("disabled LongInt must reach bulkAdd", disabled.hash.supportBulkAdd());
                    assertTrue("enabled LongInt must reach bulkAdd", enabled.hash.supportBulkAdd());
                }

                // Page 0: triggers early repeat in rows 0..3, then compressed chunk, all-unique 128-row chunk,
                // mixed runs, and a partial last chunk (549 = 4 * 128 + 37).
                // Page 1: first 64 rows unique (combinePage == false), remaining rows repeating.
                // Remaining pages exercise short/partial and all-unique slices.
                for (int p = 0; p < mixedChunkPageSizes.length; p++) {
                    int size = mixedChunkPageSizes[p];
                    long[] ls = new long[size];
                    int[] is = new int[size];
                    if (p == 0) {
                        for (int i = 0; i < size; i++) {
                            int group;
                            if (i < 128) {
                                group = i / 16; // compressed chunk (8 runs of 16)
                            } else if (i < 256) {
                                group = 1_000 + i; // all-unique 128-row chunk with chunkOff > 0
                            } else if (i < 384) {
                                group = 2_000 + (i / 4); // mixed runs
                            } else if (i < 512) {
                                group = 3_000; // fully compressed chunk
                            } else {
                                group = 4_000 + (i / 5); // partial 37-row tail chunk
                            }
                            ls[i] = group;
                            is[i] = group & 0xFFFF;
                        }
                    } else if (p == 1) {
                        for (int i = 0; i < size; i++) {
                            int group = i < 64 ? 10_000 + i : 10_100 + (i / 8);
                            ls[i] = group;
                            is[i] = group & 0xFFFF;
                        }
                    } else if (p == 2) {
                        for (int i = 0; i < size; i++) {
                            ls[i] = 20_000L + i;
                            is[i] = i;
                        }
                    } else {
                        for (int i = 0; i < size; i++) {
                            ls[i] = 30_000L + (i / 7);
                            is[i] = i / 7;
                        }
                    }
                    try (Page page = reverse ? new Page(intVec(bf, is), longVec(bf, ls)) : new Page(longVec(bf, ls), intVec(bf, is))) {
                        int[] offIds = new int[size];
                        int[] onIds = new int[size];
                        disabled.add(page, recordingAddInput(offIds));
                        enabled.add(page, recordingAddInput(onIds));
                        assertThat("LongInt bulk reverse=" + reverse + " page=" + p, onIds, equalTo(offIds));
                    }
                }
            }
            assertThat("LongInt bulk breaker balance reverse=" + reverse, breaker.getUsed(), equalTo(0L));
        }

        // Delegation through LongBytesRefBlockHash with backing LongIntBlockHash in bulk mode.
        for (boolean reverse : new boolean[] { false, true }) {
            List<BlockHash.GroupSpec> lbSpecs = reverse
                ? List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF), new BlockHash.GroupSpec(1, ElementType.LONG))
                : List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.BYTES_REF));
            LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(64));
            BlockFactory bf = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            try (
                LongBytesRefBlockHash disabled = new LongBytesRefBlockHash(lbSpecs, bf, EMIT_BATCH_SIZE, reverse, false);
                LongBytesRefBlockHash enabled = new LongBytesRefBlockHash(lbSpecs, bf, EMIT_BATCH_SIZE, reverse, true)
            ) {
                LongIntBlockHash disabledInner = disabled.longIntHash;
                LongIntBlockHash enabledInner = enabled.longIntHash;
                String[] dict = { "s0", "s1", "s2", "s3" };
                int nextKey = 0;
                while (disabledInner.hash.supportBulkAdd() == false && nextKey < maxPrefillKeys) {
                    long[] ls = new long[prefillBatch];
                    int[] ords = new int[prefillBatch];
                    for (int i = 0; i < prefillBatch; i++) {
                        ls[i] = nextKey;
                        ords[i] = nextKey & 3;
                        nextKey++;
                    }
                    try (
                        Page prefill = reverse
                            ? new Page(ordBlock(bf, ords, dict), longVec(bf, ls))
                            : new Page(longVec(bf, ls), ordBlock(bf, ords, dict))
                    ) {
                        disabled.add(prefill, NoopAddInput.INSTANCE);
                        enabled.add(prefill, NoopAddInput.INSTANCE);
                    }
                }
                if (disabledInner.hash instanceof LongLongSwissHash) {
                    assertTrue("disabled LongBytesRef backing LongInt must reach bulkAdd", disabledInner.hash.supportBulkAdd());
                    assertTrue("enabled LongBytesRef backing LongInt must reach bulkAdd", enabledInner.hash.supportBulkAdd());
                }

                // Mixed compressed, unique-128, and partial 37-row tail chunk (549 rows).
                int size = 549;
                long[] ls = new long[size];
                int[] ords = new int[size];
                for (int i = 0; i < size; i++) {
                    int g;
                    if (i < 128) {
                        g = i / 8;
                    } else if (i < 256) {
                        g = 5_000 + i;
                    } else if (i < 512) {
                        g = 6_000 + (i / 16);
                    } else {
                        g = 7_000 + (i / 5);
                    }
                    ls[i] = g;
                    ords[i] = g & 3;
                }
                try (
                    Page page = reverse
                        ? new Page(ordBlock(bf, ords, dict), longVec(bf, ls))
                        : new Page(longVec(bf, ls), ordBlock(bf, ords, dict))
                ) {
                    int[] offIds = new int[size];
                    int[] onIds = new int[size];
                    disabled.add(page, recordingAddInput(offIds));
                    enabled.add(page, recordingAddInput(onIds));
                    assertThat("LongBytesRef bulk reverse=" + reverse, onIds, equalTo(offIds));
                }
            }
            assertThat("LongBytesRef bulk breaker balance reverse=" + reverse, breaker.getUsed(), equalTo(0L));
        }
    }

    private static Block longVec(BlockFactory bf, long[] vals) {
        return bf.newLongArrayVector(vals, vals.length).asBlock();
    }

    private static Block intVec(BlockFactory bf, int[] vals) {
        return bf.newIntArrayVector(vals, vals.length).asBlock();
    }

    private static Block ordBlock(BlockFactory bf, int[] ords, String[] dictVals) {
        try (BytesRefBlock.Builder db = bf.newBytesRefBlockBuilder(dictVals.length)) {
            for (String v : dictVals) {
                db.appendBytesRef(new BytesRef(v.getBytes(StandardCharsets.UTF_8)));
            }
            BytesRefBlock dict = db.build();
            IntVector ordVec = bf.newIntArrayVector(ords, ords.length);
            return new OrdinalBytesRefVector(ordVec, dict.asVector()).asBlock();
        }
    }

    private static GroupingAggregatorFunction.AddInput recordingAddInput(int[] out) {
        return new GroupingAggregatorFunction.AddInput() {
            @Override
            public void add(int positionOffset, IntArrayBlock groupIds) {
                for (int i = 0; i < groupIds.getPositionCount(); i++) {
                    out[positionOffset + i] = groupIds.getInt(i);
                }
            }

            @Override
            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                for (int i = 0; i < groupIds.getPositionCount(); i++) {
                    out[positionOffset + i] = groupIds.getInt(i);
                }
            }

            @Override
            public void add(int positionOffset, IntVector groupIds) {
                for (int i = 0; i < groupIds.getPositionCount(); i++) {
                    out[positionOffset + i] = groupIds.getInt(i);
                }
            }

            @Override
            public void close() {}
        };
    }

    public void testKillSwitchReachesTopNCategorizeAndTimeSeriesFallback() {
        // Multi-key TopN delegate (CompositeTopNBlockHash).
        BlockHash.TopNDef topNDef = new BlockHash.TopNDef(List.of(new BlockHash.SortKey(0, true, false)), 10);
        List<BlockHash.GroupSpec> topNSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG, null, topNDef),
            new BlockHash.GroupSpec(1, ElementType.INT, null, null)
        );
        for (boolean enabled : new boolean[] { false, true }) {
            try (BlockHash hash = BlockHash.build(topNSpecs, blockFactory(), EMIT_BATCH_SIZE, false, enabled)) {
                CompositeTopNBlockHash topNHash = (CompositeTopNBlockHash) hash;
                PackedValuesBlockHash inner = (PackedValuesBlockHash) topNHash.inner;
                assertThat("CompositeTopNBlockHash enabled=" + enabled, inner.isRunCombineEnabled(), equalTo(enabled));
            }
        }

        // CATEGORIZE delegate (CategorizePackedValuesBlockHash).
        BlockHash.CategorizeDef categorizeDef = new BlockHash.CategorizeDef(null, BlockHash.CategorizeDef.OutputFormat.REGEX, 70);
        List<BlockHash.GroupSpec> catSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.BYTES_REF, categorizeDef, null),
            new BlockHash.GroupSpec(1, ElementType.INT, null, null)
        );
        for (boolean enabled : new boolean[] { false, true }) {
            try (
                BlockHash hash = BlockHash.buildCategorizeBlockHash(
                    catSpecs,
                    AggregatorMode.FINAL,
                    blockFactory(),
                    null,
                    EMIT_BATCH_SIZE,
                    enabled
                )
            ) {
                CategorizePackedValuesBlockHash catHash = (CategorizePackedValuesBlockHash) hash;
                assertThat(
                    "CategorizePackedValuesBlockHash enabled=" + enabled,
                    catHash.packedValuesBlockHash.isRunCombineEnabled(),
                    equalTo(enabled)
                );
            }
        }

        // Time-series fallback (TimeSeriesAggregationOperator.Factory + 3-key BlockHash.build with allowBrokenOptimizations=true).
        List<BlockHash.GroupSpec> tsFallbackSpecs = List.of(
            new BlockHash.GroupSpec(0, ElementType.BYTES_REF),
            new BlockHash.GroupSpec(1, ElementType.LONG),
            new BlockHash.GroupSpec(2, ElementType.INT)
        );
        Rounding.Prepared oneMinBucket = Rounding.builder(TimeValue.timeValueMinutes(1)).build().prepareForUnknown();
        for (boolean enabled : new boolean[] { false, true }) {
            var factory = new TimeSeriesAggregationOperator.Factory(
                oneMinBucket,
                false,
                tsFallbackSpecs,
                AggregatorMode.INITIAL,
                List.of(),
                EMIT_BATCH_SIZE,
                Integer.MAX_VALUE,
                TimeSeriesAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
                null,
                enabled
            );
            assertThat("TimeSeriesAggregationOperator.Factory enabled=" + enabled, factory.runCombineEnabled(), equalTo(enabled));
            try (BlockHash hash = BlockHash.build(tsFallbackSpecs, blockFactory(), EMIT_BATCH_SIZE, true, enabled)) {
                PackedValuesBlockHash packed = (PackedValuesBlockHash) hash;
                assertThat("TimeSeries fallback PackedValuesBlockHash enabled=" + enabled, packed.isRunCombineEnabled(), equalTo(enabled));
            }
        }
    }

    public void testLongIntAndLongBytesRefParityAndRepeatedOrdinals() {
        for (boolean reverse : new boolean[] { false, true }) {
            List<BlockHash.GroupSpec> liSpecs = reverse
                ? List.of(new BlockHash.GroupSpec(0, ElementType.INT), new BlockHash.GroupSpec(1, ElementType.LONG))
                : List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT));
            for (Shape shape : Shape.values()) {
                int[] sizes = pageSizesFor(shape);
                List<Page> pages = new ArrayList<>();
                try {
                    for (int size : sizes) {
                        long[] ls = new long[size];
                        int[] is = new int[size];
                        fillKeys(shape, ls, is);
                        Block bLong = buildLongBlock(ls, null);
                        Block bInt = buildIntBlock(is, null);
                        pages.add(reverse ? new Page(bInt, bLong) : new Page(bLong, bInt));
                    }
                    int[] disabled = collectIds(liSpecs, pages, false);
                    int[] enabled = collectIds(liSpecs, pages, true);
                    assertThat("LongInt reverse=" + reverse + " shape=" + shape, enabled, equalTo(disabled));
                } finally {
                    Releasables.closeExpectNoException(pages);
                }
            }

            // LongBytesRef including dense/repeated OrdinalBytesRefVector stacking (#166213).
            List<BlockHash.GroupSpec> lbSpecs = reverse
                ? List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF), new BlockHash.GroupSpec(1, ElementType.LONG))
                : List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.BYTES_REF));
            for (boolean useOrdinals : new boolean[] { false, true }) {
                for (Shape shape : Shape.values()) {
                    int[] sizes = pageSizesFor(shape);
                    List<Page> pages = new ArrayList<>();
                    try {
                        for (int size : sizes) {
                            long[] ls = new long[size];
                            int[] is = new int[size];
                            fillKeys(shape, ls, is);
                            String[] ss = Arrays.stream(is).mapToObj(v -> "val_" + (v & 3)).toArray(String[]::new);
                            Block bLong = buildLongBlock(ls, null);
                            Block bStr = buildBytesRefBlock(ss, null, useOrdinals);
                            pages.add(reverse ? new Page(bStr, bLong) : new Page(bLong, bStr));
                        }
                        int[] disabled = collectIds(lbSpecs, pages, false);
                        int[] enabled = collectIds(lbSpecs, pages, true);
                        assertThat(
                            "LongBytesRef reverse=" + reverse + " ord=" + useOrdinals + " shape=" + shape,
                            enabled,
                            equalTo(disabled)
                        );
                    } finally {
                        Releasables.closeExpectNoException(pages);
                    }
                }
            }
        }
    }

    public void testMultivaluePagesUntouched() {
        List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.BYTES_REF)
        );
        try (
            LongBlock.Builder lb = blockFactory().newLongBlockBuilder(4);
            BytesRefBlock.Builder sb = blockFactory().newBytesRefBlockBuilder(4)
        ) {
            lb.appendLong(1L).appendLong(1L);
            lb.beginPositionEntry().appendLong(1L).appendLong(2L).endPositionEntry();
            lb.appendLong(2L);
            sb.appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("a"));
            sb.appendBytesRef(new BytesRef("b")).appendBytesRef(new BytesRef("c"));
            try (Block b0 = lb.build(); Block b1 = sb.build()) {
                Page mvPage = new Page(b0, b1);
                int[] disabled = collectIds(specs, List.of(mvPage), false);
                int[] enabled = collectIds(specs, List.of(mvPage), true);
                assertThat(enabled, equalTo(disabled));
            }
        }
    }

    public void testNonCountAggregatorsExactParity() {
        List<BlockHash.GroupSpec> specs = List.of(
            new BlockHash.GroupSpec(0, ElementType.LONG),
            new BlockHash.GroupSpec(1, ElementType.BYTES_REF)
        );
        int n = 400;
        long[] lKeys = new long[n];
        String[] sKeys = new String[n];
        long[] metric = new long[n];
        String[] valueStr = new String[n];
        for (int i = 0; i < n; i++) {
            int run = i / 17;
            lKeys[i] = run % 5;
            sKeys[i] = "g_" + (run % 4);
            metric[i] = (i * 31L) % 97 - 20;
            valueStr[i] = "v_" + (i % 6);
        }
        try (
            Block b0 = buildLongBlock(lKeys, null);
            Block b1 = buildBytesRefBlock(sKeys, null, true);
            Block bMetric = buildLongBlock(metric, null);
            Block bValues = buildBytesRefBlock(valueStr, null, false)
        ) {
            Page page = new Page(b0, b1, bMetric, bValues);
            List<Block> disabled = runAggs(specs, page, false);
            List<Block> enabled = runAggs(specs, page, true);
            try {
                assertThat(enabled.size(), equalTo(disabled.size()));
                for (int i = 0; i < disabled.size(); i++) {
                    Block d = disabled.get(i);
                    Block e = enabled.get(i);
                    assertThat("agg " + i + " count", e.getPositionCount(), equalTo(d.getPositionCount()));
                    for (int p = 0; p < d.getPositionCount(); p++) {
                        assertThat("agg " + i + " pos " + p, BlockUtils.toJavaObject(e, p), equalTo(BlockUtils.toJavaObject(d, p)));
                    }
                }
            } finally {
                Releasables.closeExpectNoException(disabled);
                Releasables.closeExpectNoException(enabled);
            }
        }
    }

    public void testBreakerReturnsToZeroNormalAndOnFailure() {
        List<List<BlockHash.GroupSpec>> specSets = List.of(
            List.of(
                new BlockHash.GroupSpec(0, ElementType.LONG),
                new BlockHash.GroupSpec(1, ElementType.INT),
                new BlockHash.GroupSpec(2, ElementType.INT)
            ),
            List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.BYTES_REF)),
            List.of(new BlockHash.GroupSpec(0, ElementType.LONG), new BlockHash.GroupSpec(1, ElementType.INT)),
            List.of(
                new BlockHash.GroupSpec(0, ElementType.LONG),
                new BlockHash.GroupSpec(1, ElementType.BYTES_REF),
                new BlockHash.GroupSpec(2, ElementType.INT)
            )
        );
        for (List<BlockHash.GroupSpec> specs : specSets) {
            LimitedBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(16));
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            List<Block> blocks = buildSampleBlocks(factory, specs, 300);
            try {
                Page page = new Page(blocks.toArray(Block[]::new));
                long blocksBytes = breaker.getUsed();
                try (BlockHash hash = BlockHash.build(specs, factory, EMIT_BATCH_SIZE, false, true)) {
                    hash.add(page, NoopAddInput.INSTANCE);
                }
                assertThat("normal close breaker leak for " + specs, breaker.getUsed(), equalTo(blocksBytes));
            } finally {
                Releasables.closeExpectNoException(blocks);
            }
            assertThat("after releasing blocks for " + specs, breaker.getUsed(), equalTo(0L));

            // Inject CircuitBreakingException repeatedly during construction / add.
            for (int trip = 0; trip < 5; trip++) {
                CrankyCircuitBreakerService cranky = new CrankyCircuitBreakerService();
                BlockFactory crankyFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                    .breaker(cranky.getBreaker(CircuitBreaker.REQUEST))
                    .build();
                BlockFactory stableFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                    .breaker(NoopCircuitBreaker.INSTANCE)
                    .build();
                List<Block> stableBlocks = buildSampleBlocks(stableFactory, specs, 300);
                try {
                    Page page = new Page(stableBlocks.toArray(Block[]::new));
                    try (BlockHash hash = BlockHash.build(specs, crankyFactory, EMIT_BATCH_SIZE, false, true)) {
                        hash.add(page, NoopAddInput.INSTANCE);
                    } catch (CircuitBreakingException expected) {
                        assertThat(expected.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
                    }
                    assertThat("failure close breaker leak for " + specs, cranky.getBreaker(CircuitBreaker.REQUEST).getUsed(), equalTo(0L));
                } finally {
                    Releasables.closeExpectNoException(stableBlocks);
                }
            }
        }
    }

    private List<Block> runAggs(List<BlockHash.GroupSpec> specs, Page page, boolean runCombineEnabled) {
        BigArrays bigArrays = BigArrays.NON_RECYCLING_INSTANCE;
        BlockFactory bf = BlockFactory.builder(bigArrays).breaker(NoopCircuitBreaker.INSTANCE).build();
        DriverContext driverContext = new DriverContext(bigArrays, bf, null);
        List<Page> outPages = new ArrayList<>();
        Block[] copyBlocks = new Block[page.getBlockCount()];
        for (int i = 0; i < copyBlocks.length; i++) {
            Block b = page.getBlock(i);
            b.incRef();
            copyBlocks[i] = b;
        }
        Driver driver = TestDriverFactory.create(
            driverContext,
            new CannedSourceOperator(List.of(new Page(copyBlocks)).iterator()),
            List.of(
                new HashAggregationOperator.Builder().groups(specs)
                    .mode(AggregatorMode.INITIAL)
                    .aggregators(
                        List.of(
                            new SumLongAggregatorFunctionSupplier(TestWarningsSource.INSTANCE).groupingAggregatorFactory(
                                AggregatorMode.INITIAL,
                                List.of(2)
                            ),
                            new MinLongAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(2)),
                            new MaxLongAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(2)),
                            new ValuesBytesRefAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(3))
                        )
                    )
                    .maxPageSize(16 * 1024)
                    .aggregationBatchSize(EMIT_BATCH_SIZE)
                    .runCombineEnabled(runCombineEnabled)
                    .build()
                    .get(driverContext)
            ),
            new PageConsumerOperator(outPages::add)
        );
        new TestDriverRunner().run(driver);
        assertThat("expected single output page", outPages.size(), equalTo(1));
        Page outPage = outPages.get(0);
        List<Block> blocks = new ArrayList<>(outPage.getBlockCount());
        for (int i = 0; i < outPage.getBlockCount(); i++) {
            Block b = outPage.getBlock(i);
            b.incRef();
            blocks.add(b);
        }
        outPage.close();
        return blocks;
    }

    private void assertVariableWidthExactParity(
        List<BlockHash.GroupSpec> specs,
        long[] lKeys,
        String[] sKeys,
        boolean useOrdinals,
        boolean includeNulls
    ) {
        boolean[] nulls = null;
        if (includeNulls) {
            nulls = new boolean[lKeys.length];
            for (int i = 0; i < lKeys.length; i++) {
                nulls[i] = (i % 19 == 0);
            }
        }
        try (
            Block b0 = buildLongBlock(lKeys, nulls);
            Block b1 = buildBytesRefBlock(sKeys, nulls, useOrdinals);
            Block b2 = buildIntBlock(new int[lKeys.length], null)
        ) {
            Page page = new Page(b0, b1, b2);
            int[] disabled = collectIds(specs, List.of(page), false, PackedValuesBlockHash.class);
            int[] enabled = collectIds(specs, List.of(page), true, PackedValuesBlockHash.class);
            assertThat(enabled, equalTo(disabled));
        }
    }

    private void assertPackedParity(List<BlockHash.GroupSpec> specs, Shape shape, boolean nullable, boolean mixOrdinalAndDirect) {
        int[] sizes = pageSizesFor(shape);
        List<Page> pages = new ArrayList<>();
        try {
            for (int p = 0; p < sizes.length; p++) {
                int size = sizes[p];
                long[] ls = new long[size];
                int[] is = new int[size];
                fillKeys(shape, ls, is);
                boolean useOrd = mixOrdinalAndDirect && (p % 2 == 0);
                Block[] cols = new Block[specs.size()];
                for (int g = 0; g < specs.size(); g++) {
                    boolean[] nulls = null;
                    if (nullable) {
                        nulls = new boolean[size];
                        for (int i = 0; i < size; i++) {
                            nulls[i] = ((is[i] + g) % 11 == 0);
                        }
                    }
                    final boolean[] colNulls = nulls;
                    final int colIdx = g;
                    cols[g] = switch (specs.get(g).elementType()) {
                        case LONG -> buildLongBlock(Arrays.stream(ls).map(v -> v + colIdx).toArray(), colNulls);
                        case INT -> buildIntBlock(Arrays.stream(is).map(v -> v + colIdx).toArray(), colNulls);
                        case BOOLEAN -> buildBooleanBlock(is, colNulls);
                        case BYTES_REF -> buildBytesRefBlock(
                            Arrays.stream(is).mapToObj(v -> "str_" + colIdx + "_" + v).toArray(String[]::new),
                            colNulls,
                            useOrd
                        );
                        default -> throw new AssertionError(specs.get(g).elementType());
                    };
                }
                pages.add(new Page(cols));
            }
            int[] disabled = collectIds(specs, pages, false);
            int[] enabled = collectIds(specs, pages, true);
            assertThat("shape=" + shape + " nullable=" + nullable + " specs=" + specs, enabled, equalTo(disabled));
        } finally {
            Releasables.closeExpectNoException(pages);
        }
    }

    private int[] collectIds(List<BlockHash.GroupSpec> specs, List<Page> pages, boolean runCombineEnabled) {
        return collectIds(specs, pages, runCombineEnabled, null);
    }

    private int[] collectIds(
        List<BlockHash.GroupSpec> specs,
        List<Page> pages,
        boolean runCombineEnabled,
        Class<? extends BlockHash> expectedHashClass
    ) {
        int total = pages.stream().mapToInt(Page::getPositionCount).sum();
        int[] out = new int[total];
        Arrays.fill(out, -1);
        int base = 0;
        try (BlockHash hash = BlockHash.build(specs, blockFactory(), EMIT_BATCH_SIZE, false, runCombineEnabled)) {
            if (expectedHashClass != null) {
                assertThat(hash, instanceOf(expectedHashClass));
            }
            for (Page page : pages) {
                final int pageBase = base;
                hash.add(page, new GroupingAggregatorFunction.AddInput() {
                    @Override
                    public void add(int positionOffset, IntArrayBlock groupIds) {
                        for (int i = 0; i < groupIds.getPositionCount(); i++) {
                            out[pageBase + positionOffset + i] = groupIds.getInt(i);
                        }
                    }

                    @Override
                    public void add(int positionOffset, IntBigArrayBlock groupIds) {
                        for (int i = 0; i < groupIds.getPositionCount(); i++) {
                            out[pageBase + positionOffset + i] = groupIds.getInt(i);
                        }
                    }

                    @Override
                    public void add(int positionOffset, IntVector groupIds) {
                        for (int i = 0; i < groupIds.getPositionCount(); i++) {
                            out[pageBase + positionOffset + i] = groupIds.getInt(i);
                        }
                    }

                    @Override
                    public void close() {}
                });
                base += page.getPositionCount();
            }
        }
        return out;
    }

    private List<Block> buildSampleBlocks(BlockFactory factory, List<BlockHash.GroupSpec> specs, int size) {
        List<Block> blocks = new ArrayList<>(specs.size());
        for (int g = 0; g < specs.size(); g++) {
            final int colIdx = g;
            blocks.add(switch (specs.get(g).elementType()) {
                case LONG -> {
                    try (LongBlock.Builder b = factory.newLongBlockBuilder(size)) {
                        for (int i = 0; i < size; i++) {
                            b.appendLong((i / 7) + colIdx);
                        }
                        yield b.build();
                    }
                }
                case INT -> {
                    try (IntBlock.Builder b = factory.newIntBlockBuilder(size)) {
                        for (int i = 0; i < size; i++) {
                            b.appendInt((i / 7) + colIdx);
                        }
                        yield b.build();
                    }
                }
                case BYTES_REF -> {
                    try (BytesRefBlock.Builder b = factory.newBytesRefBlockBuilder(size)) {
                        for (int i = 0; i < size; i++) {
                            b.appendBytesRef(new BytesRef("s_" + (i / 7)));
                        }
                        yield b.build();
                    }
                }
                default -> throw new AssertionError(specs.get(g).elementType());
            });
        }
        return blocks;
    }

    private int[] pageSizesFor(Shape shape) {
        return switch (shape) {
            case SINGLE_ROW_PAGES -> new int[] { 1, 1, 1, 1 };
            case RUNS_CROSSING_128 -> new int[] { 300, 129 };
            default -> new int[] { 300, 200 };
        };
    }

    private void fillKeys(Shape shape, long[] ls, int[] is) {
        int n = ls.length;
        switch (shape) {
            case UNIQUE -> {
                for (int i = 0; i < n; i++) {
                    ls[i] = i;
                    is[i] = i;
                }
            }
            case SINGLE_RUN -> {
                Arrays.fill(ls, 42L);
                Arrays.fill(is, 7);
            }
            case ALTERNATING -> {
                for (int i = 0; i < n; i++) {
                    ls[i] = i & 1;
                    is[i] = i & 1;
                }
            }
            case RUNS_CROSSING_128 -> {
                for (int i = 0; i < n; i++) {
                    int k = (i < 120) ? 1 : (i < 135 ? 2 : (i < 255 ? 3 : 4));
                    ls[i] = k;
                    is[i] = k;
                }
            }
            case SINGLE_ROW_PAGES -> {
                int k = randomIntBetween(0, 2);
                ls[0] = k;
                is[0] = k;
            }
            case RANDOM_RUNS -> {
                int cur = randomIntBetween(0, 5);
                for (int i = 0; i < n; i++) {
                    if (randomBoolean()) {
                        cur = randomIntBetween(0, 12);
                    }
                    ls[i] = cur;
                    is[i] = cur;
                }
            }
        }
    }

    private Block buildLongBlock(long[] vals, boolean[] nulls) {
        if (nulls == null) {
            return blockFactory().newLongArrayVector(vals.clone(), vals.length).asBlock();
        }
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(vals.length)) {
            for (int i = 0; i < vals.length; i++) {
                if (nulls[i]) {
                    b.appendNull();
                } else {
                    b.appendLong(vals[i]);
                }
            }
            return b.build();
        }
    }

    private Block buildIntBlock(int[] vals, boolean[] nulls) {
        if (nulls == null) {
            return blockFactory().newIntArrayVector(vals.clone(), vals.length).asBlock();
        }
        try (IntBlock.Builder b = blockFactory().newIntBlockBuilder(vals.length)) {
            for (int i = 0; i < vals.length; i++) {
                if (nulls[i]) {
                    b.appendNull();
                } else {
                    b.appendInt(vals[i]);
                }
            }
            return b.build();
        }
    }

    private Block buildDoubleBlock(double[] vals, boolean[] nulls) {
        if (nulls == null) {
            return blockFactory().newDoubleArrayVector(vals.clone(), vals.length).asBlock();
        }
        try (DoubleBlock.Builder b = blockFactory().newDoubleBlockBuilder(vals.length)) {
            for (int i = 0; i < vals.length; i++) {
                if (nulls[i]) {
                    b.appendNull();
                } else {
                    b.appendDouble(vals[i]);
                }
            }
            return b.build();
        }
    }

    private Block buildBooleanBlock(int[] vals, boolean[] nulls) {
        try (BooleanBlock.Builder b = blockFactory().newBooleanBlockBuilder(vals.length)) {
            for (int i = 0; i < vals.length; i++) {
                if (nulls != null && nulls[i]) {
                    b.appendNull();
                } else {
                    b.appendBoolean((vals[i] & 1) == 0);
                }
            }
            return b.build();
        }
    }

    private Block buildBytesRefBlock(String[] vals, boolean[] nulls, boolean useOrdinals) {
        if (nulls != null) {
            try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(vals.length)) {
                for (int i = 0; i < vals.length; i++) {
                    if (nulls[i]) {
                        b.appendNull();
                    } else {
                        b.appendBytesRef(new BytesRef(vals[i].getBytes(StandardCharsets.UTF_8)));
                    }
                }
                return b.build();
            }
        }
        if (useOrdinals) {
            List<BytesRef> dict = new ArrayList<>();
            int[] ords = new int[vals.length];
            for (int i = 0; i < vals.length; i++) {
                BytesRef br = new BytesRef(vals[i].getBytes(StandardCharsets.UTF_8));
                int idx = dict.indexOf(br);
                if (idx < 0) {
                    idx = dict.size();
                    dict.add(br);
                }
                ords[i] = idx;
            }
            try (BytesRefBlock.Builder db = blockFactory().newBytesRefBlockBuilder(dict.size())) {
                for (BytesRef br : dict) {
                    db.appendBytesRef(br);
                }
                BytesRefBlock dictBlock = db.build();
                IntVector ordVec = blockFactory().newIntArrayVector(ords, ords.length);
                return new OrdinalBytesRefVector(ordVec, dictBlock.asVector()).asBlock();
            }
        }
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(vals.length)) {
            for (String v : vals) {
                b.appendBytesRef(new BytesRef(v.getBytes(StandardCharsets.UTF_8)));
            }
            return b.build();
        }
    }

    private enum NoopAddInput implements GroupingAggregatorFunction.AddInput {
        INSTANCE;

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
