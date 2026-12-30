/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.LimitOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.PageConsumerOperator;
import org.elasticsearch.compute.operator.SinkOperator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.spill.CreditBreaker;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner.DriverSupplier;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner.PhysicalOperation;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Which drivers of a compute that may spill get a credit breaker: those with an operator whose factory says it reserves.
 * Every other driver allocates on the query's factory and arrays, exactly as it does without spilling, and only carries
 * the scope.
 */
public class DriverSupplierScopeTests extends ComputeTestCase {

    private static final Layout NO_COLUMNS = new Layout.Builder().build();

    private static final SourceOperator.SourceOperatorFactory NO_PAGES = new SourceOperator.SourceOperatorFactory() {
        @Override
        public SourceOperator get(DriverContext driverContext) {
            return new CannedSourceOperator(Collections.emptyIterator());
        }

        @Override
        public String describe() {
            return "NoPages";
        }
    };

    private static final SinkOperator.SinkOperatorFactory DISCARD = new SinkOperator.SinkOperatorFactory() {
        @Override
        public SinkOperator get(DriverContext driverContext) {
            return new PageConsumerOperator(Page::releaseBlocks);
        }

        @Override
        public String describe() {
            return "Discard";
        }
    };

    private static Operator.OperatorFactory aggregation(AggregatorMode mode) {
        return new HashAggregationOperator.Builder().groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
            .mode(mode)
            .aggregators(List.of())
            .build();
    }

    private static Driver driver(BlockFactory queryFactory, @Nullable QueryScope scope, Operator.OperatorFactory operator) {
        PhysicalOperation operation = PhysicalOperation.fromSource(NO_PAGES, NO_COLUMNS)
            .with(operator, NO_COLUMNS)
            .withSink(DISCARD, NO_COLUMNS);
        return new DriverSupplier(
            "test",
            "cluster",
            "node",
            queryFactory.bigArrays(),
            queryFactory,
            scope,
            EmptyIndexedByShardId.instance(),
            operation,
            TimeValue.timeValueSeconds(1),
            Settings.EMPTY,
            // no exchange; looked up by plan node ids that are null here, as the planner's own map allows
            new HashMap<>()
        ).apply("session");
    }

    /**
     * The driver's local breaker sits directly on the query's breaker and its arrays are the query's.
     */
    private static void assertAllocatesOnTheQuery(DriverContext context, BlockFactory queryFactory) {
        assertNull(context.queryView());
        assertThat(context.blockFactory().parent(), sameInstance(queryFactory));
        assertThat(context.bigArrays(), sameInstance(queryFactory.bigArrays()));
        assertThat(context.blockFactory().breaker(), instanceOf(LocalCircuitBreaker.class));
        LocalCircuitBreaker local = (LocalCircuitBreaker) context.blockFactory().breaker();
        assertThat(local.parentBreaker(), sameInstance(queryFactory.breaker()));
    }

    public void testWithoutAScopeEveryDriverAllocatesOnTheQuery() {
        BlockFactory queryFactory = blockFactory();
        try (Driver driver = driver(queryFactory, null, aggregation(AggregatorMode.FINAL))) {
            assertNull(driver.driverContext().queryScope());
            assertAllocatesOnTheQuery(driver.driverContext(), queryFactory);
        }
    }

    public void testOnlyADriverThatReservesGetsACreditBreaker() throws Exception {
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            QueryScope scope = spillingDriverContext(ByteSizeValue.ofMb(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE).queryScope();
            BlockFactory queryFactory = scope.blockFactory();
            assertFalse(new LimitOperator.Factory(10).reservesMemory());
            assertFalse("an aggregation over rows never freezes", aggregation(AggregatorMode.INITIAL).reservesMemory());
            assertTrue(aggregation(AggregatorMode.FINAL).reservesMemory());
            try (
                Driver limit = driver(queryFactory, scope, new LimitOperator.Factory(10));
                Driver initial = driver(queryFactory, scope, aggregation(AggregatorMode.INITIAL));
                Driver last = driver(queryFactory, scope, aggregation(AggregatorMode.FINAL))
            ) {
                for (Driver plain : List.of(limit, initial)) {
                    assertThat(plain.driverContext().queryScope(), sameInstance(scope));
                    assertAllocatesOnTheQuery(plain.driverContext(), queryFactory);
                }
                DriverContext reserving = last.driverContext();
                assertThat(reserving.queryScope(), sameInstance(scope));
                CreditBreaker credit = reserving.queryView();
                assertNotNull("the operator that may freeze has a credit breaker to reserve on", credit);
                assertThat(credit.parentBreaker(), sameInstance(queryFactory.breaker()));
                assertThat(reserving.blockFactory().parent(), sameInstance(queryFactory));
                assertThat(
                    "its arrays consume the reservation too",
                    reserving.bigArrays().breakerService(),
                    sameInstance(credit.service())
                );
            }
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }
}
