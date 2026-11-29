/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Packs the children of each parent of a real index into a container column, and expands the column again. The expansion must
 * give the rows that {@link NestedExpandOperator} gives over the index.
 */
public class NestedContainerOperatorTests extends NestedIndexOperatorTestCase {
    private static final List<DataType> TYPES = List.of(DataType.LONG, DataType.TEXT);

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return new NestedContainerPackOperator.Factory(0, children(), TYPES);
    }

    private NestedChildren.Factory children() {
        return NestedChildren.factory(
            new IndexedByShardIdFromSingleton<>(shard),
            "items",
            List.of("price", "note"),
            TYPES,
            Collections.nCopies(2, (UnionTypeEsField) null),
            PlannerSettings.DEFAULTS,
            EsqlTestUtils.TEST_CFG
        );
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        List<Integer> parents = new ArrayList<>();
        for (Page page : input) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                parents.add(parent(page, p));
            }
        }
        List<Boolean> hasChildren = new ArrayList<>();
        for (Page page : results) {
            BytesRefBlock container = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                hasChildren.add(container.isNull(p) == false);
            }
        }
        List<Boolean> expected = parents.stream().map(parent -> parent % 4 != 0).toList();
        assertThat(hasChildren, equalTo(expected));
    }

    public void testExpandingTheContainerGivesTheRowsOfExpandingTheIndex() {
        var context = driverContext();
        List<Page> packed = new TestDriverRunner().builder(context)
            .input(List.of(parents(context.blockFactory(), 0, PARENTS)))
            .run(simple().get(context));
        List<Page> expanded = new TestDriverRunner().builder(context)
            .input(packed)
            .run(new NestedExpandFromContainerOperator.Factory(1, TYPES).get(context));
        List<List<Object>> actual = new ArrayList<>();
        for (Page page : expanded) {
            LongBlock prices = page.getBlock(1);
            BytesRefBlock notes = page.getBlock(2);
            for (int p = 0; p < page.getPositionCount(); p++) {
                actual.add(
                    Arrays.asList(
                        parent(page, p),
                        prices.isNull(p) ? null : prices.getLong(prices.getFirstValueIndex(p)),
                        notes.isNull(p) ? null : notes.getBytesRef(notes.getFirstValueIndex(p), new BytesRef()).utf8ToString()
                    )
                );
            }
        }
        List<List<Object>> expected = new ArrayList<>();
        for (int parent = 0; parent < PARENTS; parent++) {
            if (parent % 4 == 0) {
                expected.add(Arrays.asList(parent, null, null));
            }
            for (int j = 0; j < parent % 4; j++) {
                expected.add(List.of(parent, 10L * parent + j, "n" + j));
            }
        }
        assertThat(actual, equalTo(expected));
        for (Page page : expanded) {
            page.releaseBlocks();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingTripsTheBreakerWithoutLeaking() {
        BlockFactory small = blockFactory(ByteSizeValue.ofBytes(2048));
        DriverContext context = new DriverContext(small.bigArrays(), small, null);
        Page input = parents(blockFactory(), 0, 200);
        try (Operator operator = simple().get(context)) {
            operator.addInput(input);
            expectThrows(CircuitBreakingException.class, operator::getOutput);
        }
        assertThat(small.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingAContainerOverTheLimitFailsWithoutLeaking() {
        var context = driverContext();
        Page input = parents(context.blockFactory(), 0, 200);
        try (Operator operator = new NestedContainerPackOperator.Factory(0, children(), TYPES, 1).get(context)) {
            operator.addInput(input);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), containsString("more than [1] bytes"));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingStopsBeforeEncodingAParentOverTheLimit() {
        var context = driverContext();
        Page input = parents(context.blockFactory(), 3, 1);
        try (Operator operator = new NestedContainerPackOperator.Factory(0, children(), TYPES, 1).get(context)) {
            operator.addInput(input);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, operator::getOutput);
            assertThat(e.getMessage(), containsString("bytes of memory, more than [1] bytes"));
            assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPackingWithACrankyBreakerReleasesEverything() {
        testWithCrankyBlockFactory(factory -> {
            DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
            Page input = parents(blockFactory(), 0, 50);
            try (Operator operator = simple().get(context)) {
                operator.addInput(input);
                Page output = operator.getOutput();
                if (output != null) {
                    output.releaseBlocks();
                }
            }
        });
    }

    public void testExpandingTripsTheBreakerWithoutLeaking() {
        var big = driverContext();
        List<Page> packed = new TestDriverRunner().builder(big).input(List.of(parents(big.blockFactory(), 0, 200))).run(simple().get(big));
        BlockFactory small = blockFactory(ByteSizeValue.ofBytes(2048));
        DriverContext context = new DriverContext(small.bigArrays(), small, null);
        try (Operator operator = new NestedExpandFromContainerOperator.Factory(1, TYPES).get(context)) {
            operator.addInput(packed.get(0));
            expectThrows(CircuitBreakingException.class, operator::getOutput);
        }
        for (int i = 1; i < packed.size(); i++) {
            packed.get(i).releaseBlocks();
        }
        assertThat(small.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingWithACrankyBreakerReleasesEverything() {
        var big = driverContext();
        List<Page> packed = new TestDriverRunner().builder(big).input(List.of(parents(big.blockFactory(), 0, 50))).run(simple().get(big));
        try {
            testWithCrankyBlockFactory(factory -> {
                DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
                Page page = packed.get(0);
                for (int b = 0; b < page.getBlockCount(); b++) {
                    page.getBlock(b).incRef();
                }
                try (Operator operator = new NestedExpandFromContainerOperator.Factory(1, TYPES).get(context)) {
                    operator.addInput(page);
                    Page output = operator.getOutput();
                    if (output != null) {
                        output.releaseBlocks();
                    }
                }
            });
        } finally {
            packed.forEach(Page::releaseBlocks);
        }
        assertThat(big.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingParentsWithManyChildrenDoesNotCopyTheContainerForEachChild() {
        int children = 1000;
        BlockFactory small = blockFactory(ByteSizeValue.ofMb(1));
        BytesRefBlock container;
        try (BytesRefBlock.Builder packed = small.newBytesRefBlockBuilder(2)) {
            for (int parent = 0; parent < 2; parent++) {
                try (
                    LongBlock.Builder prices = small.newLongBlockBuilder(children);
                    BytesRefBlock.Builder notes = small.newBytesRefBlockBuilder(children)
                ) {
                    for (int i = 0; i < children; i++) {
                        prices.appendLong(i);
                        notes.appendBytesRef(new BytesRef("note-" + i));
                    }
                    try (Page page = new Page(children, prices.build(), notes.build())) {
                        NestedContainerCodec.append(packed, page, small, NestedContainerCodec.MAX_ENCODED_BYTES);
                    }
                }
            }
            container = packed.build();
        }
        DriverContext context = new DriverContext(small.bigArrays(), small, null);
        LongBlock ids = small.newLongBlockBuilder(2).appendLong(7L).appendLong(8L).build();
        List<Page> expanded = new TestDriverRunner().builder(context)
            .input(List.of(new Page(ids, container)))
            .run(new NestedExpandFromContainerOperator.Factory(1, TYPES).get(context));
        int rows = 0;
        for (Page page : expanded) {
            assertThat(page.getBlockCount(), equalTo(3));
            rows += page.getPositionCount();
            page.releaseBlocks();
        }
        assertThat(rows, equalTo(2 * children));
        assertThat(small.breaker().getUsed(), equalTo(0L));
    }

    public void testExpandingAConstantNullContainerKeepsEveryParentWithNullChildren() {
        var context = driverContext();
        Page input = new Page(context.blockFactory().newConstantNullBlock(3));
        List<Page> expanded = new TestDriverRunner().builder(context)
            .input(List.of(input))
            .run(new NestedExpandFromContainerOperator.Factory(0, TYPES).get(context));
        assertThat(expanded, hasSize(1));
        Page page = expanded.get(0);
        assertThat(page.getPositionCount(), equalTo(3));
        for (int p = 0; p < 3; p++) {
            assertThat(page.getBlock(0).isNull(p), equalTo(true));
            assertThat(page.getBlock(1).isNull(p), equalTo(true));
        }
        page.releaseBlocks();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPredicateOverAConstantNullContainerIsFalse() {
        var context = driverContext();
        ExpressionEvaluator container = new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                return context.blockFactory().newConstantNullBlock(page.getPositionCount());
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {}
        };
        ExpressionEvaluator predicate = new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                return context.blockFactory().newConstantBooleanBlockWith(true, page.getPositionCount());
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {}
        };
        Page input = new Page(context.blockFactory().newConstantNullBlock(3));
        try (
            ExpressionEvaluator evaluator = new NestedPredicateEvaluator(
                context,
                new ContainerChildPages(context, container, List.of(ElementType.LONG), ContainerChildPages.DEFAULT_PAGE_SIZE),
                predicate,
                new int[] { 1 }
            );
            Block matches = evaluator.eval(input)
        ) {
            assertThat(matches.getPositionCount(), equalTo(3));
            for (int p = 0; p < 3; p++) {
                assertThat(((BooleanBlock) matches).getBoolean(p), equalTo(false));
            }
        }
        input.releaseBlocks();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("NestedContainerPackOperator[columns=2]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo("NestedContainerPackOperator[columns=2]");
    }
}
