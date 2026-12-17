/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.function.Consumer;

import static org.elasticsearch.compute.operator.topn.TopNEncoder.DEFAULT_SORTABLE;
import static org.elasticsearch.compute.operator.topn.TopNEncoder.DEFAULT_UNSORTABLE;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * What the operators do when their {@link TopNQueue} is full at its current capacity and the
 * breaker refuses the memory to grow it: the query fails, no row is lost or released twice, and
 * no other structure learns of the row that didn't get in.
 */
public class TopNOperatorQueueGrowthTests extends ESTestCase {
    private final FailQueueGrowthBreaker breaker = new FailQueueGrowthBreaker(newLimitedBreaker(ByteSizeValue.ofGb(1)));
    private final BlockFactory blockFactory = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);

    public void testTopNOperator() {
        TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
            5 * TopNQueue.INITIAL_CAPACITY,
            List.of(ElementType.LONG),
            List.of(DEFAULT_UNSORTABLE),
            List.of(new TopNOperator.SortOrder(0, true, false)),
            1000,
            Long.MAX_VALUE,
            TopNOperator.InputOrdering.NOT_SORTED,
            null
        );
        try (TopNOperator op = factory.get(driverContext())) {
            fillQueue(op::addInput, false);
            assertThat(op.inputQueue.size(), equalTo(TopNQueue.INITIAL_CAPACITY));
            breaker.failNextQueueCharge = true;
            expectThrows(CircuitBreakingException.class, () -> op.addInput(page(TopNQueue.INITIAL_CAPACITY, 1000, false)));
            assertThat(op.inputQueue.size(), equalTo(TopNQueue.INITIAL_CAPACITY));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testGroupedTopNOperator() {
        GroupedTopNOperator.GroupedTopNOperatorFactory factory = new GroupedTopNOperator.GroupedTopNOperatorFactory(
            5 * TopNQueue.INITIAL_CAPACITY,
            List.of(ElementType.LONG, ElementType.LONG),
            List.of(DEFAULT_UNSORTABLE, DEFAULT_UNSORTABLE),
            List.of(new TopNOperator.SortOrder(0, true, false)),
            List.of(1),
            1000,
            Long.MAX_VALUE,
            GroupedTopNOperator.OutputOrdering.NOT_SORTED
        );
        try (GroupedTopNOperator op = factory.get(driverContext())) {
            fillQueue(op::addInput, true);
            breaker.failNextQueueCharge = true;
            expectThrows(CircuitBreakingException.class, () -> op.addInput(page(TopNQueue.INITIAL_CAPACITY, 1000, true)));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A row whose key reached the shared global heap but not the local queue would let the
     * global heap fill with keys no operator holds, and publish a bound that drops real rows.
     */
    public void testRowThatFailsToEnterIsNotSharedWithGlobalTopK() {
        int limit = TopNQueue.INITIAL_CAPACITY + 1;
        // The planner's breaker in production, not the driver's.
        CircuitBreaker globalBreaker = newLimitedBreaker(ByteSizeValue.ofGb(1));
        SharedMinCompetitive.Supplier minCompetitiveSupplier = new SharedMinCompetitive.Supplier(
            globalBreaker,
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.LONG, DEFAULT_SORTABLE.toSortable(false), false, false))
        );
        SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(globalBreaker, limit, minCompetitiveSupplier);
        TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
            limit,
            List.of(ElementType.LONG),
            List.of(DEFAULT_SORTABLE),
            List.of(new TopNOperator.SortOrder(0, false, false)),
            1000,
            Long.MAX_VALUE,
            TopNOperator.InputOrdering.NOT_SORTED,
            minCompetitiveSupplier,
            new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 1, 1_000_000),
            null
        );
        try (
            SharedMinCompetitive minCompetitive = minCompetitiveSupplier.get();
            SharedGlobalTopK globalTopK = globalTopKSupplier.get();
            TopNOperator op = factory.get(driverContext())
        ) {
            fillQueue(op::addInput, false);
            breaker.failNextQueueCharge = true;
            expectThrows(CircuitBreakingException.class, () -> op.addInput(page(10 * TopNQueue.INITIAL_CAPACITY, 1, false)));
            assertThat(op.inputQueue.size(), equalTo(TopNQueue.INITIAL_CAPACITY));
            assertThat(globalTopK.publishCount(), equalTo(0));
            assertThat(minCompetitive.rawBound(), nullValue());
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        assertThat(globalBreaker.getUsed(), equalTo(0L));
    }

    /**
     * Adds exactly {@link TopNQueue#INITIAL_CAPACITY} distinct rows, all in one group if grouped.
     */
    private void fillQueue(Consumer<Page> addInput, boolean grouped) {
        for (int p = 0; p < TopNQueue.INITIAL_CAPACITY / 1000; p++) {
            addInput.accept(page(p * 1000L, 1000, grouped));
        }
    }

    /**
     * {@code count} rows whose key counts up from {@code from}; if grouped, a second column puts
     * them all in the same group.
     */
    private Page page(long from, int count, boolean grouped) {
        try (
            LongBlock.Builder keys = blockFactory.newLongBlockBuilder(count);
            LongBlock.Builder groups = blockFactory.newLongBlockBuilder(count)
        ) {
            for (int i = 0; i < count; i++) {
                keys.appendLong(from + i);
                groups.appendLong(7);
            }
            return grouped ? new Page(keys.build(), groups.build()) : new Page(keys.build());
        }
    }

    private DriverContext driverContext() {
        return new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
    }

    /**
     * Fails the next reservation {@link TopNQueue} makes for itself once armed. A real breaker
     * can't be sized to refuse exactly the queue's growth: the pages and rows charge it too.
     */
    private static class FailQueueGrowthBreaker implements CircuitBreaker {
        private final CircuitBreaker delegate;
        boolean failNextQueueCharge;

        FailQueueGrowthBreaker(CircuitBreaker delegate) {
            this.delegate = delegate;
        }

        @Override
        public void circuitBreak(String fieldName, long bytesNeeded) {
            delegate.circuitBreak(fieldName, bytesNeeded);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (failNextQueueCharge && label.equals("esql engine topn")) {
                failNextQueueCharge = false;
                throw new CircuitBreakingException("queue growth refused", bytes, getLimit(), Durability.TRANSIENT);
            }
            delegate.addEstimateBytesAndMaybeBreak(bytes, label);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            delegate.addWithoutBreaking(bytes);
        }

        @Override
        public long getUsed() {
            return delegate.getUsed();
        }

        @Override
        public long getLimit() {
            return delegate.getLimit();
        }

        @Override
        public double getOverhead() {
            return delegate.getOverhead();
        }

        @Override
        public long getTrippedCount() {
            return delegate.getTrippedCount();
        }

        @Override
        public String getName() {
            return delegate.getName();
        }

        @Override
        public Durability getDurability() {
            return delegate.getDurability();
        }

        @Override
        public void setLimitAndOverhead(long limit, double overhead) {
            delegate.setLimitAndOverhead(limit, overhead);
        }
    }
}
