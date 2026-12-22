/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.AlwaysReferencedIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.BreakerTestUtil;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * {@code LAST(_doc, sort)} must keep the document {@code LAST(field, sort)} takes its values from, for any field: the
 * same observed flags and sort values, and the field of the kept document equal to the values {@code LAST} kept. The
 * fields are a deterministic function of the document here, so the same documents give the same values on both sides.
 */
public class LastDocIdByLongGroupingAggregatorFunctionTests extends ComputeTestCase {

    public void testKeepsTheDocumentLastTakesItsValuesFrom() {
        BlockFactory blockFactory = blockFactory();
        DriverContext driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        int fieldCount = between(1, 3);
        int groupCount = between(1, 60);

        List<GroupingAggregatorFunction> separate = new ArrayList<>();
        for (int f = 0; f < fieldCount; f++) {
            // page layout: [doc, sort, field 0..n)
            separate.add(new AllLastBytesRefByLongAggregatorFunctionSupplier().groupingAggregator(driverContext, List.of(2 + f, 1)));
        }
        GroupingAggregatorFunction lastDoc = new LastDocIdByLongGroupingAggregatorFunction.FunctionSupplier().groupingAggregator(
            driverContext,
            List.of(0, 1)
        );
        try {
            int pages = between(1, 4);
            int nextDoc = 0;
            for (int p = 0; p < pages; p++) {
                int rows = between(1, 400);
                Page page = randomPage(blockFactory, rows, fieldCount, nextDoc);
                nextDoc += rows;
                IntVector groups = randomGroups(blockFactory, rows, groupCount);
                try {
                    for (GroupingAggregatorFunction function : separate) {
                        addRaw(function, page, groups, groupCount);
                    }
                    addRaw(lastDoc, page, groups, groupCount);
                } finally {
                    Releasables.close(groups, page::releaseBlocks);
                }
            }
            try (IntVector selected = blockFactory.newIntRangeVector(0, groupCount)) {
                Block[] actual = new Block[LastDocIdByLongGroupingAggregatorFunction.INTERMEDIATE_STATE_DESC.size()];
                try (var ctx = new GroupingAggregatorEvaluationContext(driverContext)) {
                    lastDoc.prepareEvaluateIntermediate(selected, ctx).evaluate(actual, 0, selected);
                }
                try {
                    for (int f = 0; f < fieldCount; f++) {
                        Block[] expected = new Block[actual.length];
                        try (var ctx = new GroupingAggregatorEvaluationContext(driverContext)) {
                            separate.get(f).prepareEvaluateIntermediate(selected, ctx).evaluate(expected, 0, selected);
                        }
                        try (BytesRefBlock kept = valuesOf(blockFactory, (DocBlock) actual[3], f)) {
                            for (int b = 0; b < 3; b++) {
                                assertThat("intermediate block " + b, actual[b], equalTo(expected[b]));
                            }
                            BooleanBlock observed = (BooleanBlock) expected[0];
                            for (int g = 0; g < groupCount; g++) {
                                if (observed.getBoolean(g)) {
                                    assertThat(
                                        "field " + f + " of group " + g,
                                        BlockUtils.toJavaObject(kept, g),
                                        equalTo(BlockUtils.toJavaObject(expected[3], g))
                                    );
                                }
                            }
                        } finally {
                            Releasables.close(expected);
                        }
                    }
                } finally {
                    Releasables.close(actual);
                }
            }
        } finally {
            Releasables.close(separate);
            Releasables.close(lastDoc);
        }
    }

    /** The values of {@code field} on the documents of {@code docs}, as the values reader would load them. */
    private static BytesRefBlock valuesOf(BlockFactory blockFactory, DocBlock docs, int field) {
        IntVector docIds = docs.asVector().docs();
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(docIds.getPositionCount())) {
            for (int p = 0; p < docIds.getPositionCount(); p++) {
                appendValue(builder, docIds.getInt(p), field);
            }
            return builder.build();
        }
    }

    private static void addRaw(GroupingAggregatorFunction function, Page page, IntVector groups, int groupCount) {
        try (var addInput = function.prepareProcessRawInputPage(new SeenGroupIds.Range(0, groupCount), page)) {
            addInput.add(0, groups);
        }
    }

    private static IntVector randomGroups(BlockFactory blockFactory, int rows, int groupCount) {
        try (var builder = blockFactory.newIntVectorFixedBuilder(rows)) {
            for (int r = 0; r < rows; r++) {
                builder.appendInt(between(0, groupCount - 1));
            }
            return builder.build();
        }
    }

    /** The value of {@code field} on document {@code doc}: null, one value or two, decided by the document. */
    static void appendValue(BytesRefBlock.Builder builder, int doc, int field) {
        int kind = Math.floorMod(doc * 31 + field * 7, 5);
        switch (kind) {
            case 0 -> builder.appendNull();
            case 1 -> {
                builder.beginPositionEntry();
                builder.appendBytesRef(new BytesRef("a" + doc + "_" + field));
                builder.appendBytesRef(new BytesRef("b" + doc + "_" + field));
                builder.endPositionEntry();
            }
            default -> builder.appendBytesRef(new BytesRef("v" + doc + "_" + field));
        }
    }

    /** [doc, sort, field 0..n): the fields hold what {@link #valuesOf} reads for the same documents. */
    private static Page randomPage(BlockFactory blockFactory, int rows, int fieldCount, int firstDoc) {
        Block[] blocks = new Block[2 + fieldCount];
        try {
            IntVector shards = blockFactory.newConstantIntVector(0, rows);
            IntVector segments = blockFactory.newConstantIntVector(0, rows);
            IntVector docs;
            try (var builder = blockFactory.newIntVectorFixedBuilder(rows)) {
                for (int r = 0; r < rows; r++) {
                    builder.appendInt(firstDoc + r);
                }
                docs = builder.build();
            }
            blocks[0] = new DocVector(AlwaysReferencedIndexedByShardId.INSTANCE, shards, segments, docs, DocVector.config()).asBlock();
            try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(rows)) {
                for (int r = 0; r < rows; r++) {
                    int count = randomFrom(0, 1, 1, 1, 2);
                    if (count == 0) {
                        builder.appendNull();
                    } else if (count == 1) {
                        builder.appendLong(between(0, 40)); // narrow, so ties happen
                    } else {
                        builder.beginPositionEntry();
                        builder.appendLong(between(0, 40));
                        builder.appendLong(between(0, 40));
                        builder.endPositionEntry();
                    }
                }
                blocks[1] = builder.build();
            }
            for (int f = 0; f < fieldCount; f++) {
                try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(rows)) {
                    for (int r = 0; r < rows; r++) {
                        appendValue(builder, firstDoc + r, f);
                    }
                    blocks[2 + f] = builder.build();
                }
            }
            return new Page(blocks);
        } catch (RuntimeException e) {
            Releasables.close(blocks);
            throw e;
        }
    }

    public void testEmittedDocsOutliveTheAggregator() {
        AbstractRefCounted shardRef = AbstractRefCounted.of(() -> {});
        BlockFactory blockFactory = blockFactory();
        DriverContext driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
        Block[] out = new Block[LastDocIdByLongGroupingAggregatorFunction.INTERMEDIATE_STATE_DESC.size()];
        try (
            GroupingAggregatorFunction lastDoc = new LastDocIdByLongGroupingAggregatorFunction.FunctionSupplier().groupingAggregator(
                driverContext,
                List.of(0, 1)
            )
        ) {
            int rows = between(2, 16);
            Page page = new Page(
                new DocVector(
                    new IndexedByShardIdFromList<>(List.of(shardRef)),
                    blockFactory.newConstantIntVector(0, rows),
                    blockFactory.newConstantIntVector(0, rows),
                    blockFactory.newIntRangeVector(0, rows),
                    DocVector.config()
                ).asBlock(),
                blockFactory.newConstantLongBlockWith(1, rows)
            );
            try (IntVector groups = blockFactory.newIntRangeVector(0, rows)) {
                addRaw(lastDoc, page, groups, rows);
            } finally {
                page.releaseBlocks();
            }
            try (
                IntVector selected = blockFactory.newIntRangeVector(0, rows);
                var ctx = new GroupingAggregatorEvaluationContext(driverContext)
            ) {
                lastDoc.prepareEvaluateIntermediate(selected, ctx).evaluate(out, 0, selected);
            }
        }
        Releasables.close(out);
        shardRef.decRef();
        assertThat(shardRef.hasReferences(), equalTo(false));
    }

    public void testEvaluateIntermediateCircuitBreakerDoesNotLeak() throws Exception {
        AbstractRefCounted shardRef = AbstractRefCounted.of(() -> {});
        try {
            var shardRefs = new IndexedByShardIdFromList<>(List.of(shardRef));
            int rows = between(2, 16);
            ByteSizeValue maxBreakLimit = BreakerTestUtil.findBreakerLimit(
                ByteSizeValue.ofMb(16),
                limit -> runEvaluateIntermediate(limit, shardRefs, shardRef, rows)
            );
            ByteSizeValue breakingLimit = ByteSizeValue.ofBytes(randomLongBetween(0, maxBreakLimit.getBytes()));
            expectThrows(CircuitBreakingException.class, () -> runEvaluateIntermediate(breakingLimit, shardRefs, shardRef, rows));
        } finally {
            shardRef.decRef();
        }
    }

    private void runEvaluateIntermediate(
        ByteSizeValue limit,
        IndexedByShardIdFromList<AbstractRefCounted> shardRefs,
        AbstractRefCounted shardRef,
        int rows
    ) {
        BlockFactory bf = blockFactory(limit);
        DriverContext dc = new DriverContext(bf.bigArrays(), bf, null);
        GroupingAggregatorFunction lastDoc = new LastDocIdByLongGroupingAggregatorFunction.FunctionSupplier().groupingAggregator(
            dc,
            List.of(0, 1)
        );
        try {
            BlockFactory inputBf = blockFactory();
            Block[] inputBlocks = new Block[2];
            inputBlocks[0] = new DocVector(
                shardRefs,
                inputBf.newConstantIntVector(0, rows),
                inputBf.newConstantIntVector(0, rows),
                inputBf.newIntRangeVector(0, rows),
                DocVector.config()
            ).asBlock();
            try (LongBlock.Builder b = inputBf.newLongBlockBuilder(rows)) {
                for (int i = 0; i < rows; i++) {
                    b.appendLong(i);
                }
                inputBlocks[1] = b.build();
            }
            Page page = new Page(inputBlocks);
            IntVector groups = inputBf.newIntRangeVector(0, rows);
            try {
                addRaw(lastDoc, page, groups, rows);
            } finally {
                Releasables.close(groups, page::releaseBlocks);
            }
            try (IntVector selected = inputBf.newIntRangeVector(0, rows)) {
                Block[] out = new Block[LastDocIdByLongGroupingAggregatorFunction.INTERMEDIATE_STATE_DESC.size()];
                try (var ctx = new GroupingAggregatorEvaluationContext(dc)) {
                    lastDoc.prepareEvaluateIntermediate(selected, ctx).evaluate(out, 0, selected);
                } finally {
                    Releasables.close(out);
                }
            }
        } finally {
            Releasables.close(lastDoc);
            assertThat("shardRef leaked at limit " + limit, shardRef.refCount(), equalTo(1));
            assertThat("breaker leaked at limit " + limit, bf.breaker().getUsed(), equalTo(0L));
        }
    }
}
