/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class ContainerChildPagesTests extends ComputeTestCase {
    private static final int NO_BATCH_LIMIT = Integer.MAX_VALUE;
    private static final String QTY = "qty";
    private static final String FLAG = "flag";

    public void testManyParentsWithFewChildrenAreEvaluatedInOneBatch() {
        BlockFactory factory = blockFactory();
        List<long[]> parents = new ArrayList<>();
        for (int p = 0; p < 100; p++) {
            parents.add(new long[] { 1, p % 3 == 0 ? 10 : 0 });
        }
        Evaluation evaluation = evaluateQuantities(factory, parents, ContainerChildPages.DEFAULT_PAGE_SIZE);
        List<Boolean> expected = new ArrayList<>();
        for (int p = 0; p < 100; p++) {
            expected.add(p % 3 == 0);
        }
        assertThat(evaluation.matches, equalTo(expected));
        assertThat(evaluation.predicateCalls, equalTo(1));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testParentsWithoutAValueOrWithoutChildrenAreFalse() {
        BlockFactory factory = blockFactory();
        try (Page withChildren = quantities(factory, 5, 100); Page noChildren = quantities(factory)) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(3);
            container.appendNull();
            append(container, noChildren, factory);
            append(container, withChildren, factory);
            Evaluation evaluation = evaluate(factory, container.build(), ContainerChildPages.DEFAULT_PAGE_SIZE, false);
            assertThat(evaluation.matches, equalTo(List.of(false, false, true)));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testMultivaluedContainerMatchesWhenAnyValueHasAMatchingChild() {
        BlockFactory factory = blockFactory();
        try (Page first = quantities(factory, 1, 2); Page second = quantities(factory, 1, 50); Page third = quantities(factory, 3)) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(2);
            container.beginPositionEntry();
            append(container, first, factory);
            append(container, second, factory);
            container.endPositionEntry();
            container.beginPositionEntry();
            append(container, first, factory);
            append(container, third, factory);
            container.endPositionEntry();
            Evaluation evaluation = evaluate(factory, container.build(), ContainerChildPages.DEFAULT_PAGE_SIZE, false);
            assertThat(evaluation.matches, equalTo(List.of(true, false)));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testSmallPagesGiveTheSameAnswerAsOnePage() {
        BlockFactory factory = blockFactory();
        List<long[]> parents = new ArrayList<>();
        for (int p = 0; p < 20; p++) {
            parents.add(new long[] { 0, 0, p % 4 == 0 ? 10 : 0 });
        }
        Evaluation split = evaluateQuantities(factory, parents, 5);
        Evaluation whole = evaluateQuantities(factory, parents, NO_BATCH_LIMIT);
        assertThat(split.matches, equalTo(whole.matches));
        assertThat(whole.predicateCalls, equalTo(1));
        assertThat(split.predicateCalls, equalTo(10));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testAMatchedParentsRemainingValuesAreSkipped() {
        BlockFactory factory = blockFactory();
        try (Page matching = quantities(factory, 9)) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(1);
            container.beginPositionEntry();
            for (int value = 0; value < 3; value++) {
                append(container, matching, factory);
            }
            container.endPositionEntry();
            Evaluation evaluation = evaluate(factory, container.build(), 1, false);
            assertThat(evaluation.matches, equalTo(List.of(true)));
            assertThat(evaluation.predicateCalls, equalTo(1));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testPagesCarryTheParentOfEachChildAndEndAtThePageSize() {
        BlockFactory factory = blockFactory();
        try (Page two = quantities(factory, 1, 2); Page one = quantities(factory, 3); Page none = quantities(factory)) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(4);
            append(container, two, factory);
            container.appendNull();
            container.beginPositionEntry();
            append(container, one, factory);
            append(container, none, factory);
            append(container, two, factory);
            container.endPositionEntry();
            DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
            List<List<Integer>> parentsOfPages = new ArrayList<>();
            List<List<Long>> valuesOfPages = new ArrayList<>();
            try (
                Block carried = container.build();
                ContainerChildPages pages = new ContainerChildPages(context, constant(carried), List.of(QTY), List.of(DataType.LONG), 3)
            ) {
                pages.read(new Page(3), position -> true, page -> {
                    IntBlock parents = page.getBlock(0);
                    LongBlock quantities = page.getBlock(1);
                    List<Integer> pageParents = new ArrayList<>();
                    List<Long> pageValues = new ArrayList<>();
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        pageParents.add(parents.getInt(p));
                        pageValues.add(quantities.getLong(p));
                    }
                    parentsOfPages.add(pageParents);
                    valuesOfPages.add(pageValues);
                });
            }
            assertThat(parentsOfPages, equalTo(List.of(List.of(0, 0, 2), List.of(2, 2))));
            assertThat(valuesOfPages, equalTo(List.of(List.of(1L, 2L, 3L), List.of(1L, 2L))));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testNullAndMultivaluedPredicateResultsAreUnknown() {
        BlockFactory factory = blockFactory();
        try (
            Page onlyNull = flags(factory, (Object) null);
            Page multivalued = flags(factory, (Object) new Boolean[] { true, true });
            Page justTrue = flags(factory, true);
            Page mixed = flags(factory, null, false, true)
        ) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(4);
            for (Page page : List.of(onlyNull, multivalued, justTrue, mixed)) {
                NestedContainerCodec.append(
                    container,
                    List.of(FLAG),
                    List.of(DataType.BOOLEAN),
                    page,
                    factory,
                    NestedContainerCodec.MAX_ENCODED_BYTES
                );
            }
            Evaluation evaluation = evaluate(factory, container.build(), 2, true);
            assertThat(evaluation.matches, equalTo(Arrays.asList(null, null, true, true)));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testAParentWhoseChildrenAreAllNullDoesNotTypeTheBatch() {
        BlockFactory factory = blockFactory();
        try (Page allNull = nullQuantities(factory, 2); Page matching = quantities(factory, 9)) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(2);
            append(container, allNull, factory);
            append(container, matching, factory);
            Evaluation evaluation = evaluate(factory, container.build(), ContainerChildPages.DEFAULT_PAGE_SIZE, false);
            assertThat(evaluation.matches, equalTo(Arrays.asList(null, true)));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testAPredicateOverNoFieldsIsTrueForParentsWithAChild() {
        BlockFactory factory = blockFactory();
        try (Page withChildren = quantities(factory, 5); Page noChildren = quantities(factory)) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(2);
            append(container, withChildren, factory);
            append(container, noChildren, factory);
            DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
            try (
                Block carried = container.build();
                ExpressionEvaluator evaluator = evaluator(
                    context,
                    constant(carried),
                    new Stub(page -> factory.newConstantBooleanBlockWith(true, page.getPositionCount())),
                    List.of(),
                    List.of(),
                    ContainerChildPages.DEFAULT_PAGE_SIZE
                );
                Block result = evaluator.eval(new Page(2))
            ) {
                assertThat(result.getPositionCount(), equalTo(2));
                assertThat(((BooleanBlock) result).getBoolean(0), is(true));
                assertThat(((BooleanBlock) result).getBoolean(1), is(false));
            }
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testFieldsAreReadByTheirNameInTheValue() {
        BlockFactory factory = blockFactory();
        LongBlock skus = factory.newLongBlockBuilder(2).appendLong(1).appendLong(2).build();
        LongBlock qtys = factory.newLongBlockBuilder(2).appendLong(9).appendLong(3).build();
        try (Page children = new Page(2, skus, qtys)) {
            BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(1);
            NestedContainerCodec.append(
                container,
                List.of("sku", QTY),
                List.of(DataType.LONG, DataType.LONG),
                children,
                factory,
                NestedContainerCodec.MAX_ENCODED_BYTES
            );
            DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
            List<Long> read = new ArrayList<>();
            try (
                Block carried = container.build();
                ContainerChildPages pages = new ContainerChildPages(
                    context,
                    constant(carried),
                    List.of(QTY, "missing"),
                    List.of(DataType.LONG, DataType.KEYWORD),
                    ContainerChildPages.DEFAULT_PAGE_SIZE
                )
            ) {
                pages.read(new Page(1), position -> true, page -> {
                    LongBlock quantities = page.getBlock(1);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        read.add(quantities.getLong(p));
                        assertTrue(page.getBlock(2).isNull(p));
                    }
                });
            }
            assertThat(read, equalTo(List.of(9L, 3L)));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    public void testEvaluatingWithACrankyBreakerReleasesEverything() {
        List<long[]> parents = new ArrayList<>();
        for (int p = 0; p < 30; p++) {
            parents.add(new long[] { p, 0, 10 });
        }
        BlockFactory encoding = blockFactory();
        BytesRefBlock container = container(encoding, parents);
        try {
            testWithCrankyBlockFactory(factory -> {
                container.incRef();
                evaluate(factory, container, 7, false);
            });
        } finally {
            container.close();
        }
    }

    private Evaluation evaluateQuantities(BlockFactory factory, List<long[]> parents, int batchSize) {
        return evaluate(factory, container(factory, parents), batchSize, false);
    }

    private BytesRefBlock container(BlockFactory factory, List<long[]> parents) {
        try (BytesRefBlock.Builder container = factory.newBytesRefBlockBuilder(parents.size())) {
            for (long[] children : parents) {
                try (Page page = quantities(factory, children)) {
                    append(container, page, factory);
                }
            }
            return container.build();
        }
    }

    private static Evaluation evaluate(BlockFactory factory, BytesRefBlock container, int batchSize, boolean overFlags) {
        DriverContext context = new DriverContext(factory.bigArrays(), factory, null);
        Stub predicate = new Stub(overFlags ? page -> {
            Block flags = page.getBlock(0);
            flags.incRef();
            return flags;
        } : page -> {
            LongBlock quantities = page.getBlock(0);
            try (BooleanBlock.Builder builder = factory.newBooleanBlockBuilder(page.getPositionCount())) {
                for (int p = 0; p < page.getPositionCount(); p++) {
                    if (quantities.isNull(p)) {
                        builder.appendNull();
                    } else {
                        builder.appendBoolean(quantities.getLong(quantities.getFirstValueIndex(p)) > 5);
                    }
                }
                return builder.build();
            }
        });
        int parents = container.getPositionCount();
        try (
            container;
            ExpressionEvaluator evaluator = evaluator(
                context,
                constant(container),
                predicate,
                List.of(overFlags ? FLAG : QTY),
                List.of(overFlags ? DataType.BOOLEAN : DataType.LONG),
                batchSize
            );
            Block result = evaluator.eval(new Page(parents))
        ) {
            List<Boolean> matches = new ArrayList<>();
            for (int p = 0; p < parents; p++) {
                matches.add(result.isNull(p) ? null : ((BooleanBlock) result).getBoolean(p));
            }
            return new Evaluation(matches, predicate.calls.get());
        }
    }

    private static ExpressionEvaluator evaluator(
        DriverContext context,
        ExpressionEvaluator container,
        ExpressionEvaluator predicate,
        List<String> names,
        List<DataType> types,
        int pageSize
    ) {
        return new NestedPredicateEvaluator(
            context,
            new ContainerChildPages(context, container, names, types, pageSize),
            predicate,
            IntStream.rangeClosed(1, types.size()).toArray()
        );
    }

    private static ExpressionEvaluator constant(Block block) {
        return new ExpressionEvaluator() {
            @Override
            public Block eval(Page page) {
                block.incRef();
                return block;
            }

            @Override
            public long baseRamBytesUsed() {
                return 0;
            }

            @Override
            public void close() {}
        };
    }

    private static final class Stub implements ExpressionEvaluator {
        private final Function<Page, Block> eval;
        private final AtomicInteger calls = new AtomicInteger();

        private Stub(Function<Page, Block> eval) {
            this.eval = eval;
        }

        @Override
        public Block eval(Page page) {
            calls.incrementAndGet();
            return eval.apply(page);
        }

        @Override
        public long baseRamBytesUsed() {
            return 0;
        }

        @Override
        public void close() {}
    }

    private record Evaluation(List<Boolean> matches, int predicateCalls) {}

    private static void append(BytesRefBlock.Builder container, Page quantities, BlockFactory factory) {
        NestedContainerCodec.append(
            container,
            List.of(QTY),
            List.of(DataType.LONG),
            quantities,
            factory,
            NestedContainerCodec.MAX_ENCODED_BYTES
        );
    }

    private static Page quantities(BlockFactory factory, long... quantities) {
        try (LongBlock.Builder builder = factory.newLongBlockBuilder(quantities.length)) {
            for (long quantity : quantities) {
                builder.appendLong(quantity);
            }
            return new Page(quantities.length, builder.build());
        }
    }

    private static Page nullQuantities(BlockFactory factory, int count) {
        try (LongBlock.Builder builder = factory.newLongBlockBuilder(count)) {
            for (int i = 0; i < count; i++) {
                builder.appendNull();
            }
            return new Page(count, builder.build());
        }
    }

    /** One child for each argument: null, a {@link Boolean}, or a {@code Boolean[]} for a multivalued child. */
    private static Page flags(BlockFactory factory, Object... children) {
        try (BooleanBlock.Builder builder = factory.newBooleanBlockBuilder(children.length)) {
            for (Object child : children) {
                if (child == null) {
                    builder.appendNull();
                } else if (child instanceof Boolean[] values) {
                    builder.beginPositionEntry();
                    for (Boolean value : values) {
                        builder.appendBoolean(value);
                    }
                    builder.endPositionEntry();
                } else {
                    builder.appendBoolean((Boolean) child);
                }
            }
            return new Page(children.length, builder.build());
        }
    }
}
