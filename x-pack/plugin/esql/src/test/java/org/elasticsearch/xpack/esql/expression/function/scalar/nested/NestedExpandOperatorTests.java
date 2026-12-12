/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AbstractPageMappingToIteratorOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.hamcrest.Matcher;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class NestedExpandOperatorTests extends NestedIndexOperatorTestCase {
    private int pageSize;

    @Before
    public void chooseExpandPageSize() {
        pageSize = randomBoolean() ? between(1, 5) : between(1, 2_000);
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        return factory(pageSize);
    }

    private NestedExpandOperator.Factory factory(int pageSize) {
        return factory(pageSize, PlannerSettings.DEFAULTS);
    }

    private NestedExpandOperator.Factory factory(int pageSize, PlannerSettings settings) {
        return factory(pageSize, settings, List.of("price", "note"), List.of(DataType.LONG, DataType.TEXT));
    }

    private NestedExpandOperator.Factory factory(int pageSize, PlannerSettings settings, List<String> fields, List<DataType> types) {
        NestedChildren.Factory children = NestedChildren.factory(
            shards(),
            "items",
            fields,
            types,
            Collections.nCopies(fields.size(), (UnionTypeEsField) null),
            settings,
            EsqlTestUtils.TEST_CFG
        );
        return new NestedExpandOperator.Factory(0, children, "items", pageSize);
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        List<Integer> parents = new ArrayList<>();
        for (Page page : input) {
            for (int p = 0; p < page.getPositionCount(); p++) {
                parents.add(parent(page, p));
            }
        }
        assertThat(rows(results), equalTo(expectedRows(parents)));
        for (Page page : results) {
            assertThat(page.getPositionCount(), lessThanOrEqualTo(pageSize));
        }
    }

    /** One row per child of each parent, in order, and one null row for a parent without children. */
    private List<List<Object>> expectedRows(List<Integer> parents) {
        List<List<Object>> expected = new ArrayList<>();
        for (int parent : parents) {
            if (parent % 4 == 0) {
                expected.add(Arrays.asList(parent, null, null));
            }
            for (int j = 0; j < parent % 4; j++) {
                expected.add(List.of(parent, price(parent, j), "n" + j));
            }
        }
        return expected;
    }

    private List<List<Object>> rows(List<Page> results) {
        return rows(results, 1);
    }

    /** The rows of {@code results}, whose prices are in channel {@code pricesChannel} and notes in the channel after it. */
    private List<List<Object>> rows(List<Page> results, int pricesChannel) {
        List<List<Object>> actual = new ArrayList<>();
        for (Page page : results) {
            LongBlock prices = page.getBlock(pricesChannel);
            BytesRefBlock notes = page.getBlock(pricesChannel + 1);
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
        return actual;
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("NestedExpandOperator[path=items]");
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo("NestedExpandOperator[path=items]");
    }

    /** Children are counted even when the query kept none of their columns. */
    public void testEnumeratesChildrenWithoutColumns() {
        var context = driverContext();
        NestedChildren.Factory children = childrenWithoutColumns();
        int parents = 20;
        Page input = parents(context.blockFactory(), 0, parents);
        List<Page> results = new TestDriverRunner().builder(context)
            .input(List.of(input))
            .run(new NestedExpandOperator.Factory(0, children, "items", pageSize).get(context));
        int rows = 0;
        for (Page page : results) {
            assertThat(page.getBlockCount(), equalTo(1));
            rows += page.getPositionCount();
            page.releaseBlocks();
        }
        int expected = 0;
        for (int i = 0; i < parents; i++) {
            expected += Math.max(1, i % 4);
        }
        assertThat(rows, equalTo(expected));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testPagesStayWithinPageSize() {
        for (int size : new int[] { 1, 2, 3, 7, 64 }) {
            var context = driverContext();
            List<Page> results = new TestDriverRunner().builder(context)
                .input(List.of(parents(context.blockFactory(), 0, PARENTS)))
                .run(factory(size).get(context));
            for (Page page : results) {
                assertThat(page.getPositionCount(), lessThanOrEqualTo(size));
            }
            assertThat(rows(results), equalTo(expectedRows(range(0, PARENTS))));
            releaseAll(results);
            assertThat(context.breaker().getUsed(), equalTo(0L));
        }
    }

    public void testParentWithMoreChildrenThanPageSizeSpansPages() {
        var context = driverContext();
        List<Page> results = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), 3)))
            .run(factory(2).get(context));
        assertThat(results.stream().map(Page::getPositionCount).toList(), equalTo(List.of(2, 1)));
        assertThat(rows(results), equalTo(expectedRows(List.of(3))));
        releaseAll(results);
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testParentIsNotSplitAcrossPagesWhenItFitsInAnEmptyPage() {
        assertPageSizes(2, new int[] { 5, 2 }, List.of(1, 2));
        assertPageSizes(2, new int[] { 1, 3 }, List.of(1, 2, 1));
    }

    public void testSplitParentSharesItsPagesWithNoOtherParent() {
        assertPageSizes(2, new int[] { 3, 1 }, List.of(2, 1, 1));
        assertPageSizes(2, new int[] { 3, 5, 7 }, List.of(2, 1, 1, 2, 1));
    }

    private void assertPageSizes(int pageSize, int[] parents, List<Integer> expectedSizes) {
        var context = driverContext();
        List<Page> results = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), parents)))
            .run(factory(pageSize).get(context));
        assertThat(results.stream().map(Page::getPositionCount).toList(), equalTo(expectedSizes));
        assertThat(rows(results), equalTo(expectedRows(Arrays.stream(parents).boxed().toList())));
        releaseAll(results);
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testParentsWithoutChildrenAppearOnceAtPageBoundaries() {
        List<List<Integer>> inputs = List.of(List.of(0, 4, 8), List.of(0, 1, 4, 2, 8), List.of(1, 0, 4, 3, 8, 12, 5));
        for (int size : new int[] { 1, 2, 3 }) {
            for (List<Integer> parents : inputs) {
                var context = driverContext();
                List<Page> results = new TestDriverRunner().builder(context)
                    .input(List.of(parentsAt(context.blockFactory(), parents.stream().mapToInt(Integer::intValue).toArray())))
                    .run(factory(size).get(context));
                for (Page page : results) {
                    assertThat(page.getPositionCount(), lessThanOrEqualTo(size));
                }
                assertThat(rows(results), equalTo(expectedRows(parents)));
                releaseAll(results);
                assertThat(context.breaker().getUsed(), equalTo(0L));
            }
        }
    }

    public void testReaderGivingFewChildrenAtATimeStillGivesEveryRowOnce() {
        PlannerSettings oneChildPerReadPage = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));
        for (int size : new int[] { 1, 2, 5, 64 }) {
            var context = driverContext();
            List<Page> results = new TestDriverRunner().builder(context)
                .input(List.of(parents(context.blockFactory(), 0, 200)))
                .run(factory(size, oneChildPerReadPage).get(context));
            for (Page page : results) {
                assertThat(page.getPositionCount(), lessThanOrEqualTo(size));
            }
            assertThat(rows(results), equalTo(expectedRows(range(0, 200))));
            releaseAll(results);
            assertThat(context.breaker().getUsed(), equalTo(0L));
        }
    }

    public void testReaderPagesSpanningParentsWithoutChildrenStillGiveEveryRowOnce() {
        for (long jumboBytes : new long[] { 1, 16, 24, 40, 64, 100, 200, 400 }) {
            PlannerSettings settings = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(jumboBytes));
            for (int size : new int[] { 1, 2, 3, 5, 8, 64 }) {
                var context = driverContext();
                List<Page> results = new TestDriverRunner().builder(context)
                    .input(List.of(parents(context.blockFactory(), 0, 200)))
                    .run(factory(size, settings).get(context));
                for (Page page : results) {
                    assertThat(page.getPositionCount(), lessThanOrEqualTo(size));
                }
                assertThat(rows(results), equalTo(expectedRows(range(0, 200))));
                releaseAll(results);
                assertThat(context.breaker().getUsed(), equalTo(0L));
            }
        }
    }

    public void testRepeatedParentRepeatsItsChildren() {
        int[] parents = { 3, 2, 3, 3, 4, 7, 1, 2 };
        for (int size : new int[] { 1, 2, 4, 64 }) {
            var context = driverContext();
            List<Page> results = new TestDriverRunner().builder(context)
                .input(List.of(parentsAt(context.blockFactory(), parents)))
                .run(factory(size).get(context));
            for (Page page : results) {
                assertThat(page.getPositionCount(), lessThanOrEqualTo(size));
            }
            assertThat(rows(results), equalTo(expectedRows(Arrays.stream(parents).boxed().toList())));
            releaseAll(results);
            assertThat(context.breaker().getUsed(), equalTo(0L));
        }
    }

    /**
     * The children of the index, packed into a dataset column as a reader packs a list of objects, expand to the same rows in the
     * same order, including {@code score}, which some children lack. Page boundaries may differ, because the index reader can split
     * a load by bytes. The dataset input is two pages, the second repeating its first parent.
     */
    public void testDatasetElementsGiveTheSameRowsAsTheIndex() {
        int[] first = randomParents(between(1, 50));
        // Parent 11 has three children and the middle one has no score, so a null element sits between two values.
        first[0] = 11;
        int[] second = randomParents(between(1, 50));
        // The rows of the dataset's second page, filtered as a lookup or MV_EXPAND would, repeat its first parent.
        int[] secondPositions = new int[second.length + 1];
        for (int p = 0; p < second.length; p++) {
            secondPositions[p + 1] = p;
        }
        List<Integer> parents = new ArrayList<>();
        Arrays.stream(first).forEach(parents::add);
        Arrays.stream(secondPositions).forEach(p -> parents.add(second[p]));

        PlannerSettings settings = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(between(1, 400)));
        int size = between(1, 64);
        var context = driverContext();
        List<Page> fromIndex = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory(), parents.stream().mapToInt(Integer::intValue).toArray())))
            .run(
                factory(size, settings, List.of("score", "price", "note"), List.of(DataType.LONG, DataType.LONG, DataType.TEXT)).get(
                    context
                )
            );
        List<List<Object>> indexRows = rowsWithScores(fromIndex, 1);
        releaseAll(fromIndex);

        Page secondPage = datasetPage(context.blockFactory(), second);
        Page repeating = secondPage.filter(true, secondPositions);
        secondPage.releaseBlocks();
        int[] slots = { 0, 2, 1 };
        ElementType[] types = { ElementType.LONG, ElementType.LONG, ElementType.BYTES_REF };
        List<Page> fromDataset = new TestDriverRunner().builder(context)
            .input(List.of(datasetPage(context.blockFactory(), first), repeating))
            .run(new NestedExpandOperator.DatasetFactory(1, "items", slots, types, size).get(context));
        for (Page page : fromDataset) {
            assertThat(page.getPositionCount(), lessThanOrEqualTo(size));
        }
        assertThat(rowsWithScores(fromDataset, 2), equalTo(indexRows));
        assertThat(indexRows, equalTo(expectedRowsWithScores(parents)));
        assertThat(indexRows, hasItem(Arrays.asList(11, null, price(11, 1), "n1")));
        releaseAll(fromDataset);
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    private static int[] randomParents(int count) {
        int[] parents = new int[count];
        for (int i = 0; i < count; i++) {
            parents[i] = between(0, PARENTS - 1);
        }
        return parents;
    }

    /**
     * The parents at {@code parents} and their children packed as a dataset column, with fields score, note and price. The
     * children are built from the same formulas the index fixture writes, not read out of the index.
     */
    private Page datasetPage(BlockFactory blockFactory, int[] parents) {
        List<List<Object[]>> elements = new ArrayList<>();
        for (int parent : parents) {
            List<Object[]> children = new ArrayList<>();
            for (int j = 0; j < parent % 4; j++) {
                children.add(new Object[] { score(parent, j), "n" + j, price(parent, j) });
            }
            elements.add(children);
        }
        ElementType[] packed = { ElementType.LONG, ElementType.BYTES_REF, ElementType.LONG };
        return parentsAt(blockFactory, parents).appendBlock(DatasetNestedChildrenTests.pack(blockFactory, packed, elements));
    }

    /** {@link #expectedRows} with each child's score, {@code null} where it has none, before its price. */
    private List<List<Object>> expectedRowsWithScores(List<Integer> parents) {
        List<List<Object>> expected = new ArrayList<>();
        for (int parent : parents) {
            if (parent % 4 == 0) {
                expected.add(Arrays.asList(parent, null, null, null));
            }
            for (int j = 0; j < parent % 4; j++) {
                expected.add(Arrays.asList(parent, score(parent, j), price(parent, j), "n" + j));
            }
        }
        return expected;
    }

    /** The rows of {@code results}, whose scores are in channel {@code scoresChannel}, then prices, then notes. */
    private List<List<Object>> rowsWithScores(List<Page> results, int scoresChannel) {
        List<List<Object>> actual = new ArrayList<>();
        for (Page page : results) {
            LongBlock scores = page.getBlock(scoresChannel);
            List<List<Object>> rest = rows(List.of(page), scoresChannel + 1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                List<Object> row = new ArrayList<>(rest.get(p));
                row.add(1, scores.isNull(p) ? null : scores.getLong(scores.getFirstValueIndex(p)));
                actual.add(row);
            }
        }
        return actual;
    }

    public void testBuffersAreReservedOncePerOperatorAndCapAtPageSize() {
        long small = breakerUsedWhileOperatorIdle(10);
        long large = breakerUsedWhileOperatorIdle(50);
        assertThat(large - small, equalTo(5L * Integer.BYTES * (16 - 10)));
    }

    /**
     * The bytes the breaker holds once the operator has given back every row of three input pages, which it still holds. It reads
     * no child column, as a reader keeps bytes for each shard and segment it has read from.
     */
    private long breakerUsedWhileOperatorIdle(int size) {
        var context = driverContext();
        long[] used = new long[3];
        try (Operator operator = new NestedExpandOperator.Factory(0, childrenWithoutColumns(), "items", size).get(context)) {
            int[][] ranges = { { 0, 6 }, { 6, 10 }, { 10, 11 } };
            for (int r = 0; r < ranges.length; r++) {
                operator.addInput(parents(context.blockFactory(), ranges[r][0], ranges[r][1] - ranges[r][0]));
                List<Page> results = new ArrayList<>();
                while (operator.canProduceMoreDataWithoutExtraInput()) {
                    results.add(operator.getOutput());
                }
                releaseAll(results);
                used[r] = context.breaker().getUsed();
            }
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
        assertThat(used[1], equalTo(used[0]));
        assertThat(used[2], equalTo(used[0]));
        return used[0];
    }

    public void testBuffersAreNotReservedForPageSizeTheRowsDoNotUse() {
        var context = driverContext();
        Page page = parentsAt(context.blockFactory(), 0);
        try (NestedChildren children = factory(1_000_000).children().get(context)) {
            long before = context.breaker().getUsed();
            try (NestedExpansion expansion = children.at(0).expand(page, 1_000_000)) {
                assertThat(context.breaker().getUsed(), equalTo(before));
                releaseFields(expansion.next());
                assertThat(expansion.hasNext(), is(false));
            }
            assertThat(context.breaker().getUsed() - before, equalTo(5L * Integer.BYTES * 16));
        }
        page.releaseBlocks();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    private static void releaseFields(NestedExpansion.Rows rows) {
        for (Block field : rows.fields()) {
            field.close();
        }
    }

    public void testExpansionsOpenOneAtATimeAndBuffersGrowForLargerPages() {
        var context = driverContext();
        Page page = parents(context.blockFactory(), 0, 4);
        try (NestedChildren children = childrenWithoutColumns().get(context)) {
            long before = context.breaker().getUsed();
            try (NestedExpansion first = children.at(0).expand(page, 2)) {
                expectThrows(IllegalStateException.class, () -> children.at(0).expand(page, 2));
                assertThat(context.breaker().getUsed(), equalTo(before));
                first.next();
                assertThat(first.hasNext(), is(true));
                assertThat(context.breaker().getUsed() - before, equalTo(5L * Integer.BYTES * 2));
            }
            try (NestedExpansion second = children.at(0).expand(page, 2)) {
                second.next();
                assertThat(second.hasNext(), is(true));
                assertThat(context.breaker().getUsed() - before, equalTo(5L * Integer.BYTES * 2));
            }
            try (NestedExpansion third = children.at(0).expand(page, 8)) {
                third.next();
                assertThat(context.breaker().getUsed() - before, equalTo(5L * Integer.BYTES * 8));
            }
        }
        page.releaseBlocks();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testFirstRowsOnlyTakeAPageOfBuffers() {
        var context = driverContext();
        Page page = parents(context.blockFactory(), 0, 200);
        try (NestedChildren children = childrenWithoutColumns().get(context)) {
            long before = context.breaker().getUsed();
            try (NestedExpansion expansion = children.at(0).expand(page, 2)) {
                NestedExpansion.Rows rows = expansion.next();
                assertThat(rows.count(), equalTo(2));
                assertThat(expansion.hasNext(), is(true));
                assertThat(context.breaker().getUsed() - before, equalTo(5L * Integer.BYTES * 2));
            }
        }
        page.releaseBlocks();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    private NestedChildren.Factory childrenWithoutColumns() {
        return NestedChildren.factory(shards(), "items", List.of(), List.of(), List.of(), PlannerSettings.DEFAULTS, EsqlTestUtils.TEST_CFG);
    }

    public void testCancellationIsCheckedWhileOneCallTakesManyRows() {
        var context = driverContext();
        AtomicInteger checks = new AtomicInteger();
        context.initializeEarlyTerminationChecker(() -> {
            if (checks.incrementAndGet() == 2) {
                throw new TaskCancelledException("cancelled");
            }
        });
        Page page = parents(context.blockFactory(), 0, 700);
        try (NestedChildren children = childrenWithoutColumns().get(context)) {
            try (NestedExpansion expansion = children.at(0).expand(page, 100_000)) {
                expectThrows(TaskCancelledException.class, expansion::next);
            }
        }
        page.releaseBlocks();
        assertThat(checks.get(), equalTo(2));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testFactoryRejectsNonPositivePageSize() {
        for (int size : new int[] { 0, -1 }) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> factory(size));
            assertThat(e.getMessage(), equalTo("pageSize must be positive but was [" + size + "]"));
        }
    }

    public void testExpandRejectsNonPositiveRowLimit() {
        var context = driverContext();
        Page page = parentsAt(context.blockFactory(), 3);
        try (NestedChildren children = factory(1).children().get(context)) {
            for (int rows : new int[] { 0, -1 }) {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> children.at(0).expand(page, rows));
                assertThat(e.getMessage(), equalTo("maxRows must be positive but was [" + rows + "]"));
            }
        } finally {
            page.releaseBlocks();
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testEmptyInputPage() {
        var context = driverContext();
        List<Page> results = new TestDriverRunner().builder(context)
            .input(List.of(parentsAt(context.blockFactory())))
            .run(factory(2).get(context));
        assertThat(results, hasSize(0));
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testHoldsInputUntilItIsFullyExpanded() {
        var context = driverContext();
        try (Operator operator = factory(2).get(context)) {
            assertThat(operator.needsInput(), is(true));
            assertThat(operator.canProduceMoreDataWithoutExtraInput(), is(false));
            operator.addInput(parents(context.blockFactory(), 0, 6));
            List<Page> results = new ArrayList<>();
            while (operator.canProduceMoreDataWithoutExtraInput()) {
                assertThat(operator.needsInput(), is(false));
                assertThat(operator.isFinished(), is(false));
                results.add(operator.getOutput());
            }
            assertThat(results.stream().map(Page::getPositionCount).toList(), equalTo(List.of(2, 2, 2, 1, 2)));
            assertThat(rows(results), equalTo(expectedRows(range(0, 6))));
            assertThat(operator.needsInput(), is(true));
            AbstractPageMappingToIteratorOperator.Status status = (AbstractPageMappingToIteratorOperator.Status) operator.status();
            assertThat(status.pagesReceived(), equalTo(1));
            assertThat(status.pagesEmitted(), equalTo(5));
            assertThat(status.rowsEmitted(), equalTo(9L));
            operator.addInput(parents(context.blockFactory(), 6, 2));
            operator.finish();
            assertThat(operator.isFinished(), is(false));
            while (operator.isFinished() == false) {
                results.add(operator.getOutput());
            }
            assertThat(rows(results), equalTo(expectedRows(range(0, 8))));
            releaseAll(results);
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testCloseWithPartiallyConsumedPageReleasesEverything() {
        var context = driverContext();
        Operator operator = factory(2).get(context);
        operator.addInput(parents(context.blockFactory(), 0, 100));
        Page first = operator.getOutput();
        assertThat(first.getPositionCount(), equalTo(2));
        assertThat(operator.canProduceMoreDataWithoutExtraInput(), is(true));
        first.releaseBlocks();
        operator.close();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    /**
     * The reader gives one child per page, so after the first output page it still holds the rest of the children it
     * was asked for. Closing the operator then must release them too.
     */
    public void testCloseWhileReaderHoldsChildrenReleasesEverything() {
        assumeTrue("the reader only splits children of one segment of one shard", parentsPerSegment() >= 100 && shardCount() == 1);
        PlannerSettings oneChildPerReadPage = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));
        var context = driverContext();
        Operator operator = factory(64, oneChildPerReadPage).get(context);
        operator.addInput(parents(context.blockFactory(), 0, 100));
        Page first = operator.getOutput();
        assertThat(first.getPositionCount(), lessThan(64));
        assertThat(operator.canProduceMoreDataWithoutExtraInput(), is(true));
        first.releaseBlocks();
        operator.close();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testBufferGrowthTrippingTheBreakerLeavesNothingReserved() {
        var input = driverContext();
        Page page = parents(input.blockFactory(), 0, 700);
        DriverContext context = limitedContext();
        long before = context.breaker().getUsed();
        try (NestedChildren children = factory(1_024).children().get(context)) {
            expectThrows(CircuitBreakingException.class, () -> {
                try (NestedExpansion expansion = children.at(0).expand(page, 1_024)) {
                    expansion.next();
                }
            });
        }
        assertThat(context.breaker().getUsed(), equalTo(before));
        page.releaseBlocks();
    }

    public void testBufferGrowthChargesTheOldAndNewArraysTogether() {
        var input = driverContext();
        Page page = parents(input.blockFactory(), 0, 13);
        DriverContext measuring = limitedContext(ByteSizeValue.ofMb(1));
        long baseline;
        try (NestedChildren children = factory(32).children().get(measuring)) {
            baseline = measuring.breaker().getUsed();
        }
        long grownBytes = 5L * 32 * Integer.BYTES;
        long peakBytes = grownBytes + 5L * 16 * Integer.BYTES;
        DriverContext context = limitedContext(ByteSizeValue.ofBytes(baseline + (grownBytes + peakBytes) / 2));
        try (NestedChildren children = factory(32).children().get(context)) {
            CircuitBreakingException e = expectThrows(CircuitBreakingException.class, () -> {
                try (NestedExpansion expansion = children.at(0).expand(page, 32)) {
                    expansion.next();
                }
            });
            assertThat(Arrays.stream(e.getStackTrace()).map(StackTraceElement::getMethodName).toList(), hasItem("grow"));
        }
        assertThat(context.breaker().getUsed(), equalTo(0L));
        page.releaseBlocks();
    }

    public void testBufferGrowthTrippingTheBreakerOnOutputReleasesTheInputPage() {
        var input = driverContext();
        DriverContext context = limitedContext();
        Operator operator = factory(1_024).get(context);
        operator.addInput(parents(input.blockFactory(), 0, 700));
        expectThrows(CircuitBreakingException.class, operator::getOutput);
        operator.close();
        assertThat(context.breaker().getUsed(), equalTo(0L));
        assertThat(input.breaker().getUsed(), equalTo(0L));
    }

    /**
     * The reader gives one child per page, so after the first rows it still holds the rest of the children the closed
     * expansion asked for, and no expansion may start on it.
     */
    public void testExpansionOpenedAfterOneClosedWhileReaderHeldChildrenIsRefused() {
        assumeTrue("the reader only splits children of one segment of one shard", parentsPerSegment() >= 100 && shardCount() == 1);
        PlannerSettings oneChildPerReadPage = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));
        var context = driverContext();
        Page page = parents(context.blockFactory(), 0, 100);
        try (NestedChildren children = factory(64, oneChildPerReadPage).children().get(context)) {
            try (NestedExpansion first = children.at(0).expand(page, 64)) {
                NestedExpansion.Rows rows = first.next();
                assertThat(rows.count(), lessThan(64));
                releaseFields(rows);
                assertThat(first.hasNext(), is(true));
            }
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> children.at(0).expand(page, 64));
            assertThat(e.getMessage(), equalTo("the previous expansion was closed before the reader gave all its children"));
        }
        page.releaseBlocks();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    public void testParentColumnsAreRepeatedForEveryChildAcrossPages() {
        PlannerSettings oneChildPerReadPage = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));
        for (PlannerSettings settings : new PlannerSettings[] { PlannerSettings.DEFAULTS, oneChildPerReadPage }) {
            for (int size : new int[] { 1, 2, 3, 5, 64 }) {
                var context = driverContext();
                Page input = withParentColumns(context.blockFactory(), parents(context.blockFactory(), 0, 40));
                List<Page> results = new TestDriverRunner().builder(context)
                    .input(List.of(input))
                    .run(factory(size, settings).get(context));
                List<List<Object>> actual = new ArrayList<>();
                for (Page page : results) {
                    assertThat(page.getPositionCount(), lessThanOrEqualTo(size));
                    assertThat(page.getBlockCount(), equalTo(5));
                    LongBlock marks = page.getBlock(1);
                    BytesRefBlock names = page.getBlock(2);
                    LongBlock prices = page.getBlock(3);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        actual.add(
                            Arrays.asList(
                                parent(page, p),
                                longs(marks, p),
                                names.getBytesRef(p, new BytesRef()).utf8ToString(),
                                longs(prices, p)
                            )
                        );
                    }
                }
                List<List<Object>> expected = new ArrayList<>();
                for (List<Object> row : expectedRows(range(0, 40))) {
                    int parent = (Integer) row.get(0);
                    expected.add(Arrays.asList(parent, expectedMarks(parent), "p" + parent, row.get(1)));
                }
                assertThat(actual, equalTo(expected));
                releaseAll(results);
                assertThat(context.breaker().getUsed(), equalTo(0L));
            }
        }
    }

    public void testCancellationWhileReaderHoldsChildrenReleasesEverything() {
        PlannerSettings oneChildPerReadPage = PlannerSettings.DEFAULTS.valuesLoadingJumboSize(ByteSizeValue.ofBytes(1));
        var context = driverContext();
        AtomicBoolean cancelled = new AtomicBoolean();
        context.initializeEarlyTerminationChecker(() -> {
            if (cancelled.get()) {
                throw new TaskCancelledException("cancelled");
            }
        });
        Operator operator = factory(64, oneChildPerReadPage).get(context);
        operator.addInput(parents(context.blockFactory(), 0, 100));
        operator.getOutput().releaseBlocks();
        assertThat(operator.canProduceMoreDataWithoutExtraInput(), is(true));
        cancelled.set(true);
        expectThrows(TaskCancelledException.class, operator::getOutput);
        operator.close();
        assertThat(context.breaker().getUsed(), equalTo(0L));
    }

    private DriverContext limitedContext() {
        return limitedContext(ByteSizeValue.ofKb(8));
    }

    private DriverContext limitedContext(ByteSizeValue limit) {
        BlockFactory limited = blockFactory(limit);
        return new DriverContext(limited.bigArrays(), limited, null);
    }

    /** Appends a multivalued, nullable long column and a keyword column that name each parent. */
    private Page withParentColumns(BlockFactory blockFactory, Page parents) {
        int count = parents.getPositionCount();
        try (
            LongBlock.Builder marks = blockFactory.newLongBlockBuilder(count);
            BytesRefBlock.Builder names = blockFactory.newBytesRefBlockBuilder(count)
        ) {
            for (int p = 0; p < count; p++) {
                int parent = parent(parents, p);
                switch (parent % 3) {
                    case 0 -> marks.appendNull();
                    case 1 -> marks.appendLong(100L + parent);
                    case 2 -> marks.beginPositionEntry().appendLong(parent).appendLong(-parent).endPositionEntry();
                    default -> throw new IllegalStateException();
                }
                names.appendBytesRef(new BytesRef("p" + parent));
            }
            return parents.appendBlocks(new Block[] { marks.build(), names.build() });
        }
    }

    private static Object expectedMarks(int parent) {
        return switch (parent % 3) {
            case 0 -> null;
            case 1 -> 100L + parent;
            case 2 -> List.of((long) parent, (long) -parent);
            default -> throw new IllegalStateException();
        };
    }

    private static Object longs(LongBlock block, int position) {
        if (block.isNull(position)) {
            return null;
        }
        int first = block.getFirstValueIndex(position);
        if (block.getValueCount(position) == 1) {
            return block.getLong(first);
        }
        List<Long> values = new ArrayList<>();
        for (int i = 0; i < block.getValueCount(position); i++) {
            values.add(block.getLong(first + i));
        }
        return values;
    }

    private static List<Integer> range(int from, int to) {
        List<Integer> parents = new ArrayList<>();
        for (int i = from; i < to; i++) {
            parents.add(i);
        }
        return parents;
    }

    private static void releaseAll(List<Page> pages) {
        for (Page page : pages) {
            page.releaseBlocks();
        }
    }
}
