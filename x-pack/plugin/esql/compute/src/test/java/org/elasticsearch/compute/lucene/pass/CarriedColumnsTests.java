/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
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
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/**
 * A tree that carries columns hands the columns it loaded for the docs that pass to the page the source emits, so a field the
 * filter read is not read again for the output. Each row of a page must carry the value of its own doc, whatever the
 * partitioning, page size, limit or deleted docs.
 */
public class CarriedColumnsTests extends ComputeTestCase {
    private SourcePassFixture index;
    private MockShardContext shard;
    private Weight categoryA;
    private final List<SourcePassFixture.Columns> recordings = new ArrayList<>();

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        shard = new MockShardContext(index.reader, 0);
        categoryA = NativeStage.weight(shard.searcher(), new TermQuery(new Term("category", "a")));
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testEveryRowCarriesTheValuesOfItsOwnDoc() throws IOException {
        IntPredicate keep = doc -> index.category[doc].equals("a") && index.expensive(doc);
        List<Row> rows = run(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 1024));

        assertThat(rows.stream().map(Row::doc).collect(Collectors.toCollection(TreeSet::new)), equalTo(index.expected(keep)));
        assertThat(rows, hasSize(index.expected(keep).size()));
        for (Row row : rows) {
            assertThat(row.quantity, equalTo(index.quantity[row.doc]));
            assertThat(row.price, equalTo(index.price[row.doc]));
        }
    }

    public void testALimitTrimsTheCarriedColumnsWithTheDocs() throws IOException {
        IntPredicate keep = doc -> index.category[doc].equals("a") && index.expensive(doc);
        int limit = between(1, index.expected(keep).size() - 1);
        List<Row> rows = run(blockFactory(), DataPartitioning.SHARD, limit, between(16, 128));

        assertThat(rows, hasSize(limit));
        for (Row row : rows) {
            assertThat(row.quantity, equalTo(index.quantity[row.doc]));
            assertThat(row.price, equalTo(index.price[row.doc]));
        }
    }

    public void testEveryPageHasTheCarriedBlocksEvenWhenNoDocPasses() throws IOException {
        List<Page> pages = new ArrayList<>();
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = operator(
            DataPartitioning.SEGMENT,
            LuceneOperator.NO_LIMIT,
            64,
            () -> new SourcePass(
                category(factory, "none"),
                new SourcePassFixture.Columns(factory),
                List.of("quantity", "price"),
                List.of(ElementType.LONG, ElementType.LONG)
            )
        ).get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        for (Page page : pages) {
            assertThat(page.getBlockCount(), equalTo(3));
            assertThat(page.getPositionCount(), equalTo(0));
            page.releaseBlocks();
        }
    }

    public void testAFieldTheFilterReadAndTheOutputCarriesIsLoadedOnce() throws IOException {
        List<Row> rows = run(blockFactory(), DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, 256);

        long inPlayAtTheFirstNode = 0;
        for (int doc = 0; doc < index.category.length; doc++) {
            if (index.deleted[doc] == false && index.category[doc].equals("a")) {
                inPlayAtTheFirstNode++;
            }
        }
        assertThat(rows.size(), greaterThan(0));
        assertThat((long) recordings.stream().mapToInt(columns -> columns.loaded.size()).sum(), equalTo(inPlayAtTheFirstNode));
    }

    public void testAnUnfinishedScorerReleasesTheCarriedColumns() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = operator(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, 16, () -> tree(factory)).get(driverContext);
        try {
            Page page = operator.getOutput();
            while (page == null) {
                page = operator.getOutput();
            }
            assertThat(page.getBlockCount(), equalTo(3));
            page.releaseBlocks();
        } finally {
            operator.close();
        }
    }

    public void testACrankyBreakerReleasesEverything() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try {
                    run(cranky, randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 256));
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

    public void testCarriedColumnsSurviveTheDriverMovingBetweenThreads() throws Exception {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        SourceOperator operator = operator(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, 64, () -> tree(factory)).get(driverContext);
        List<Page> pages = new ArrayList<>();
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
                    pages.add(page[0]);
                }
            }
        } finally {
            operator.close();
        }
        IntPredicate keep = doc -> index.category[doc].equals("a") && index.expensive(doc);
        List<LeafReaderContext> leaves = index.reader.leaves();
        int rows = 0;
        for (Page page : pages) {
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            LongBlock quantity = page.getBlock(1);
            assertThat(quantity.getPositionCount(), equalTo(page.getPositionCount()));
            for (int position = 0; position < page.getPositionCount(); position++) {
                int doc = leaves.get(docs.segments().getInt(position)).docBase + docs.docs().getInt(position);
                assertThat(quantity.getLong(quantity.getFirstValueIndex(position)), equalTo(index.quantity[doc]));
                rows++;
            }
            page.releaseBlocks();
        }
        assertThat(rows, equalTo(index.expected(keep).size()));
    }

    private PassStage category(BlockFactory factory, String value) {
        try {
            Weight weight = NativeStage.weight(shard.searcher(), new TermQuery(new Term("category", value)));
            return NativeStage.of(weight);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private SourcePass tree(BlockFactory factory) {
        SourcePassFixture.Columns recording = new SourcePassFixture.Columns(factory);
        recordings.add(recording);
        PassStage root = new AndStage(NativeStage.of(categoryA), index.expensive(factory));
        return new SourcePass(root, recording, List.of("quantity", "price"), List.of(ElementType.LONG, ElementType.LONG));
    }

    private LuceneSourceOperator.Factory operator(DataPartitioning partitioning, int limit, int maxPageSize, Supplier<SourcePass> tree) {
        SourcePassQuery query = new SourcePassQuery(driver -> tree.get(), randomFrom(37, 64, 128, 4096), "carry");
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            maxPageSize,
            limit,
            false,
            () -> 0L,
            randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            QueryWarnings.EMIT
        );
    }

    private record Row(int doc, Long quantity, Long price) {}

    private List<Row> run(BlockFactory factory, DataPartitioning partitioning, int limit, int maxPageSize) throws IOException {
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> pages = new ArrayList<>();
        SourceOperator operator = operator(partitioning, limit, maxPageSize, () -> tree(factory)).get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        List<LeafReaderContext> leaves = index.reader.leaves();
        List<Row> rows = new ArrayList<>();
        for (Page page : pages) {
            assertThat(page.getBlockCount(), is(3));
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            LongBlock quantity = page.getBlock(1);
            LongBlock price = page.getBlock(2);
            assertThat(quantity.getPositionCount(), equalTo(page.getPositionCount()));
            assertThat(price.getPositionCount(), equalTo(page.getPositionCount()));
            for (int position = 0; position < page.getPositionCount(); position++) {
                int doc = leaves.get(docs.segments().getInt(position)).docBase + docs.docs().getInt(position);
                rows.add(
                    new Row(
                        doc,
                        quantity.isNull(position) ? null : quantity.getLong(quantity.getFirstValueIndex(position)),
                        price.isNull(position) ? null : price.getLong(price.getFirstValueIndex(position))
                    )
                );
            }
            page.releaseBlocks();
        }
        return rows;
    }
}
