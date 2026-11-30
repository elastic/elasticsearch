/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.document.LongPoint;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.pass.SourcePass;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * A native leaf of a pass that matches through a point range charges the request circuit breaker for the memory its scorer needs.
 * That charge belongs to the scope the operator holds while it builds the pass of a segment, and is released with it; one charged
 * outside any scope stays on the breaker until the searcher closes. Whatever the windows and however often the driver moves
 * between threads and rebuilds the pass, closing the operator must leave the breaker where it was.
 */
public class NativeLeafBreakerTests extends ComputeTestCase {
    private SourcePassFixture index;
    private MockShardContext shard;
    private CircuitBreaker searcherBreaker;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        shard = new MockShardContext(index.reader, 0);
        searcherBreaker = new LimitedBreaker("searcher", ByteSizeValue.ofMb(100));
        ((ContextIndexSearcher) shard.searcher()).setCircuitBreaker(searcherBreaker);
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testClosingTheOperatorReleasesWhatANativePointRangeCharged() throws Exception {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = PassOperators.factory(
            shard,
            LongPoint.newRangeQuery("price", 1, 30),
            new PassSource(
                (driver, shardIndex) -> SourcePass.of(index.expensive(factory), new SourcePassFixture.Columns(factory)),
                randomFrom(37, 64, 128)
            ),
            DataPartitioning.SEGMENT,
            between(8, 32),
            LuceneOperator.NO_LIMIT,
            1
        ).get(driverContext);

        long mostCharged = 0;
        try {
            while (operator.isFinished() == false) {
                Page[] page = new Page[1];
                AtomicReference<Throwable> failure = new AtomicReference<>();
                Thread thread = new Thread(() -> {
                    try {
                        page[0] = operator.getOutput();
                    } catch (Throwable t) {
                        failure.set(t);
                    }
                });
                thread.start();
                thread.join();
                if (failure.get() != null) {
                    throw new AssertionError(failure.get());
                }
                if (page[0] != null) {
                    page[0].releaseBlocks();
                }
                mostCharged = Math.max(mostCharged, searcherBreaker.getUsed());
            }
        } finally {
            operator.close();
        }

        assertThat(mostCharged, greaterThan(0L));
        assertThat(searcherBreaker.getUsed(), equalTo(0L));
    }
}
