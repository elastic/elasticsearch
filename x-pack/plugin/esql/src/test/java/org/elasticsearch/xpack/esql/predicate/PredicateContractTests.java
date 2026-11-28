/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.predicate;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.predicate.PredicateExpr.FieldEquals;
import static org.elasticsearch.xpack.esql.predicate.PredicateExpr.ProductGreaterThan;
import static org.elasticsearch.xpack.esql.predicate.PredicateTestBlocks.all;
import static org.elasticsearch.xpack.esql.predicate.PredicateTestBlocks.tri;
import static org.elasticsearch.xpack.esql.predicate.PredicateTestBlocks.values;
import static org.hamcrest.Matchers.equalTo;

/**
 * The engine's Boolean contract over an in-memory batch. Every loaded column is a {@code Block}, every result is a
 * three-valued {@code BooleanBlock}, and the base class fails a test that leaves a block unreleased.
 */
public class PredicateContractTests extends ComputeTestCase {

    private static final PredicateExpr CATEGORY = new FieldEquals("category", "electronics");
    private static final PredicateExpr EXPENSIVE = new ProductGreaterThan("price", "quantity", 100);
    private static final PredicateExpr MIXED = new PredicateExpr.And(CATEGORY, EXPENSIVE);

    private BlockFactory factory;
    private DriverContext context;

    @Before
    public void createContext() {
        factory = blockFactory();
        context = new DriverContext(nonBreakingBigArrays(), factory, null);
    }

    public void testEqualsKeepsFalseAndNullRows() {
        MemoryBatch batch = MemoryBatch.of(
            factory,
            new int[] { 0, 1, 2 },
            Map.of("category", new Object[] { "electronics", null, "books" }),
            new ArrayList<>()
        );
        try (RowPredicate predicate = Predicates.compile(CATEGORY, context); BooleanBlock result = predicate.evaluate(batch, all(3))) {
            assertThat(values(result), equalTo(tri(true, null, false)));
        }
        assertThat(batch.positionCount(), equalTo(3));
    }

    public void testNotPreservesNull() {
        MemoryBatch batch = MemoryBatch.of(
            factory,
            new int[] { 0, 1, 2 },
            Map.of("category", new Object[] { "electronics", null, "books" }),
            new ArrayList<>()
        );
        try (
            RowPredicate predicate = Predicates.compile(new PredicateExpr.Not(CATEGORY), context);
            BooleanBlock result = predicate.evaluate(batch, all(3))
        ) {
            assertThat(values(result), equalTo(tri(false, null, true)));
        }
    }

    public void testAndNullStillEvaluatesTheRightSide() {
        MemoryBatch batch = MemoryBatch.of(
            factory,
            new int[] { 0 },
            Map.of("category", new Object[] { null }, "price", new Object[] { 1L }, "quantity", new Object[] { 1L }),
            new ArrayList<>()
        );
        try (RowPredicate predicate = Predicates.compile(MIXED, context); BooleanBlock result = predicate.evaluate(batch, all(1))) {
            assertThat(values(result), equalTo(tri(false)));
        }
        assertThat(batch.loads, equalTo(List.of("category:0", "price:0", "quantity:0")));
    }

    public void testNullProductIsNullNotTrue() {
        MemoryBatch batch = MemoryBatch.of(
            factory,
            new int[] { 0, 1 },
            Map.of(
                "category",
                new Object[] { "electronics", "books" },
                "price",
                new Object[] { null, null },
                "quantity",
                new Object[] { 10L, 10L }
            ),
            new ArrayList<>()
        );
        try (RowPredicate predicate = Predicates.compile(MIXED, context); BooleanBlock result = predicate.evaluate(batch, all(2))) {
            assertThat(values(result), equalTo(tri(null, false)));
        }
    }

    public void testNestedAnyKeepsSameChildAcrossBatches() {
        // Parent 0 has the sku on one child and the expensive product on another. Parent 1's match arrives in a later batch.
        MemoryBatch first = sameChildBatchOne();
        MemoryBatch second = sameChildBatchTwo();
        AnyReduction reduction = new AnyReduction(factory, 2);
        try (RowPredicate child = Predicates.compile(sameChild(), context)) {
            add(reduction, first, child);
            try (BooleanBlock known = reduction.knownTrues()) {
                assertThat(values(known), equalTo(tri(false, false)));
            }
            add(reduction, second, child);
            try (BooleanBlock known = reduction.knownTrues()) {
                assertThat(values(known), equalTo(tri(false, true)));
            }
            try (BooleanBlock parents = reduction.seal()) {
                assertThat(values(parents), equalTo(tri(false, true)));
            }
        }
    }

    public void testNestedPlanSealsWhenTheChildStreamEnds() {
        try (
            RowPredicate child = Predicates.compile(sameChild(), context);
            BooleanBlock parents = NestedAnyPlan.evaluate(factory, 2, pages(sameChildBatchOne(), sameChildBatchTwo()), child)
        ) {
            assertThat(values(parents), equalTo(tri(false, true)));
        }
    }

    public void testOrKeepsNullWhenTheRightSideIsFalse() {
        MemoryBatch batch = MemoryBatch.of(
            factory,
            new int[] { 0, 1, 2 },
            Map.of(
                "category",
                new Object[] { "electronics", null, "books" },
                "price",
                new Object[] { 1L, 1L, 1L },
                "quantity",
                new Object[] { 1L, 1L, 1L }
            ),
            new ArrayList<>()
        );
        try (
            RowPredicate predicate = Predicates.compile(new PredicateExpr.Or(CATEGORY, EXPENSIVE), context);
            BooleanBlock result = predicate.evaluate(batch, all(3))
        ) {
            assertThat(values(result), equalTo(tri(true, null, false)));
        }
        assertThat(
            batch.loads,
            equalTo(List.of("category:0", "category:1", "category:2", "price:1", "price:2", "quantity:1", "quantity:2"))
        );
    }

    public void testASelectionOnlyReadsItsOwnPositions() {
        MemoryBatch batch = MemoryBatch.of(
            factory,
            new int[] { 10, 11, 12, 13 },
            Map.of("category", new Object[] { "electronics", "electronics", null, "books" }),
            new ArrayList<>()
        );
        try (
            RowPredicate predicate = Predicates.compile(CATEGORY, context);
            BooleanBlock result = predicate.evaluate(batch, new int[] { 1, 2 })
        ) {
            assertThat(values(result), equalTo(tri(true, null)));
        }
        assertThat(batch.loads, equalTo(List.of("category:11", "category:12")));
    }

    private static void add(AnyReduction reduction, ChildBatch batch, RowPredicate predicate) {
        int[] selection = batch.candidates();
        try (BooleanBlock result = predicate.evaluate(batch, selection)) {
            reduction.add(batch, selection, result);
        }
    }

    private static PredicateExpr sameChild() {
        return new PredicateExpr.And(new FieldEquals("sku", "a"), new ProductGreaterThan("qty", "price", 100));
    }

    private MemoryBatch sameChildBatchOne() {
        return MemoryBatch.children(
            factory,
            new int[] { 0, 1, 2 },
            new int[] { 0, 0, 1 },
            Map.of("sku", new Object[] { "a", "b", "a" }, "qty", new Object[] { 1L, 50L, 1L }, "price", new Object[] { 10L, 50L, 1L })
        );
    }

    private MemoryBatch sameChildBatchTwo() {
        return MemoryBatch.children(
            factory,
            new int[] { 3 },
            new int[] { 1 },
            Map.of("sku", new Object[] { "a" }, "qty", new Object[] { 10L }, "price", new Object[] { 20L })
        );
    }

    private static Iterator<ChildBatch> pages(ChildBatch... batches) {
        return List.of(batches).iterator();
    }

    private static final class MemoryBatch implements ChildBatch {
        private final BlockFactory factory;
        private final RowSpace space;
        private final int[] rowIds;
        private final int[] parents;
        private final Map<String, Object[]> values;
        private final List<String> loads;

        private MemoryBatch(
            BlockFactory factory,
            RowSpace space,
            int[] rowIds,
            int[] parents,
            Map<String, Object[]> values,
            List<String> loads
        ) {
            this.factory = factory;
            this.space = space;
            this.rowIds = rowIds;
            this.parents = parents;
            this.values = values;
            this.loads = loads;
        }

        private static MemoryBatch of(BlockFactory factory, int[] rowIds, Map<String, Object[]> values, List<String> loads) {
            return new MemoryBatch(factory, new RowSpace("batch"), rowIds, null, values, loads);
        }

        private static MemoryBatch children(BlockFactory factory, int[] rowIds, int[] parents, Map<String, Object[]> values) {
            return new MemoryBatch(factory, new RowSpace("children"), rowIds, parents, values, new ArrayList<>());
        }

        @Override
        public int positionCount() {
            return rowIds.length;
        }

        @Override
        public int[] candidates() {
            return all(rowIds.length);
        }

        @Override
        public Block load(FieldRef field, int[] selection) {
            for (int position : selection) {
                loads.add(field.name() + ":" + rowIds[position]);
            }
            return PredicateTestBlocks.column(factory, field, values.get(field.name()), selection);
        }

        @Override
        public RowSpace rowSpace() {
            return space;
        }

        @Override
        public SourceRow sourceRow(int position) {
            return new SourceRow(space, rowIds[position]);
        }

        @Override
        public int parentPosition(int position) {
            return parents[position];
        }
    }
}
