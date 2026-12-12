/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneCountOperator;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntPredicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * {@link LuceneCountOperator} counts what a source pass accepts without building a page of doc ids: each window hands the
 * operator the docs that passed and the operator adds them up. The count must be the number of docs the pass accepts, whatever
 * the partitioning, the window size, the deleted docs and the limit.
 */
public class SourcePassCountTests extends ComputeTestCase {
    private SourcePassFixture index;
    private MockShardContext shard;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        shard = new MockShardContext(index.reader, 0);
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testItCountsTheDocsThePassAccepts() throws IOException {
        IntPredicate keep = doc -> index.category[doc].equals("a") && index.expensive(doc);
        long expected = index.expected(keep).size();
        assertThat(expected, greaterThan(0L));

        assertThat(count(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, 1), equalTo(expected));
    }

    public void testAPassIsCountedEvenWhenTheQueryCouldBeCountedFromTheIndex() throws IOException {
        index.close();
        index = new SourcePassFixture(false);
        shard = new MockShardContext(index.reader, 0);
        IntPredicate keep = doc -> index.category[doc].equals("a") && index.expensive(doc);
        long expected = index.expected(keep).size();
        long matchingTheQuery = index.expected(doc -> index.category[doc].equals("a")).size();
        assertThat(expected, greaterThan(0L));
        assertThat(expected, lessThan(matchingTheQuery));

        assertThat(count(blockFactory(), DataPartitioning.SHARD, LuceneOperator.NO_LIMIT, 1), equalTo(expected));
    }

    public void testSeveralDriversTogetherCountEachAcceptedDocOnce() throws IOException {
        IntPredicate keep = doc -> index.category[doc].equals("a") && index.expensive(doc);
        long expected = index.expected(keep).size();

        assertThat(
            count(blockFactory(), randomFrom(DataPartitioning.SEGMENT, DataPartitioning.DOC), LuceneOperator.NO_LIMIT, 3),
            equalTo(expected)
        );
    }

    public void testALimitCapsTheCount() throws IOException {
        IntPredicate keep = doc -> index.category[doc].equals("a") && index.expensive(doc);
        long total = index.expected(keep).size();
        int limit = between(1, (int) total - 1);

        assertThat(count(blockFactory(), DataPartitioning.SHARD, limit, 1), equalTo((long) limit));
    }

    public void testAPassThatAcceptsNothingCountsZero() throws IOException {
        assertThat(count(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, 1, "none"), equalTo(0L));
    }

    public void testACrankyBreakerNeverLeaks() {
        for (int attempt = 0; attempt < 30; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try {
                    count(cranky, randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, 1);
                } catch (IOException e) {
                    throw new AssertionError(e);
                } catch (RuntimeException e) {
                    CircuitBreakingException breaker = (CircuitBreakingException) ExceptionsHelper.unwrap(
                        e,
                        CircuitBreakingException.class
                    );
                    if (breaker == null) {
                        throw e;
                    }
                    throw breaker;
                }
            });
        }
    }

    private long count(BlockFactory factory, DataPartitioning partitioning, int limit, int drivers) throws IOException {
        return count(factory, partitioning, limit, drivers, "a");
    }

    private long count(BlockFactory factory, DataPartitioning partitioning, int limit, int drivers, String category) throws IOException {
        PassSource pass = new PassSource((driver, shardIndex) -> {
            DocColumns columns = new SourcePassFixture.Columns(factory);
            return SourcePass.of("a".equals(category) ? new AndStage(index.expensive(factory)) : new AndStage(), columns);
        }, randomFrom(37, 64, 128, 4096), "count");
        LuceneCountOperator.Factory operator = new LuceneCountOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(PassOperators.category(category), List.of())),
            partitioning,
            1,
            drivers,
            List.of(),
            limit,
            () -> 0L,
            randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            QueryWarnings.EMIT
        ).runPass(pass);
        List<Page> pages = new ArrayList<>();
        List<Driver> runners = new ArrayList<>();
        for (int i = 0; i < drivers; i++) {
            DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
            SourceOperator source = operator.get(driverContext);
            runners.add(TestDriverFactory.create(driverContext, source, List.of(), new TestResultPageSinkOperator(pages::add)));
        }
        new TestDriverRunner().run(runners);
        long total = 0;
        for (Page page : pages) {
            LongBlock counts = page.getBlock(0);
            for (int position = 0; position < page.getPositionCount(); position++) {
                total += counts.getLong(counts.getFirstValueIndex(position));
            }
            page.releaseBlocks();
        }
        return total;
    }
}
