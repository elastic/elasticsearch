/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import static org.elasticsearch.compute.lucene.pass.PassOperators.category;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/** A source operator whose pass keeps the docs of a native branch or of an expression branch, run through the whole operator. */
public class OrPassTests extends ComputeTestCase {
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

    public void testTheOperatorEmitsTheUnionOfTheBranchesOnceEach() throws IOException {
        IntPredicate keep = doc -> index.category[doc].equals("a") || index.expensive(doc);

        List<Row> rows = run(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 1024));

        TreeSet<Integer> docs = new TreeSet<>(rows.stream().map(Row::doc).toList());
        assertThat(docs, equalTo(index.expected(keep)));
        assertThat(rows, hasSize(index.expected(keep).size()));
    }

    public void testEveryRowCarriesTheValuesOfItsOwnDoc() throws IOException {
        for (Row row : run(blockFactory(), randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 1024))) {
            assertThat(row.quantity, equalTo(index.quantity[row.doc]));
            assertThat(row.price, equalTo(index.price[row.doc]));
        }
    }

    public void testALimitCutsTheStreamAndKeepsTheCarriedColumnsAligned() throws IOException {
        IntPredicate keep = doc -> index.category[doc].equals("a") || index.expensive(doc);
        int limit = between(1, index.expected(keep).size() - 1);

        List<Row> rows = run(blockFactory(), DataPartitioning.SHARD, limit, between(16, 128));

        assertThat(rows, hasSize(limit));
        for (Row row : rows) {
            assertThat(keep.test(row.doc), is(true));
            assertThat(row.quantity, equalTo(index.quantity[row.doc]));
        }
    }

    public void testACrankyBreakerReleasesEverything() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try {
                    run(cranky, randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 256));
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    public void testAFailingBranchLeavesThePassClosedOnceByTheOperator() throws IOException {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        AtomicInteger closes = new AtomicInteger();
        SourceOperator operator = PassOperators.factory(shard, Queries.ALL_DOCS_INSTANCE, new PassSource((driver, shardIndex) -> {
            PassStage failing = new PassStage() {
                @Override
                public void run(Batch batch) {
                    throw new IllegalStateException("branch failed");
                }

                @Override
                public void close() {
                    closes.incrementAndGet();
                }
            };
            return SourcePass.of(new OrStage(failing));
        }, 64), DataPartitioning.SEGMENT, 16, LuceneOperator.NO_LIMIT, 1).get(driverContext);
        try {
            expectThrows(IllegalStateException.class, () -> {
                Page page = operator.getOutput();
                while (page == null) {
                    page = operator.getOutput();
                }
            });
            assertThat(closes.get(), is(0));
        } finally {
            operator.close();
        }
        assertThat(closes.get(), is(1));
    }

    private record Row(int doc, Long quantity, Long price) {}

    private List<Row> run(BlockFactory factory, DataPartitioning partitioning, int limit, int maxPageSize) throws IOException {
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> pages = new ArrayList<>();
        SourceOperator operator = PassOperators.factory(shard, Queries.ALL_DOCS_INSTANCE, new PassSource((driver, shardIndex) -> {
            try {
                return new SourcePass(
                    new OrStage(PassOperators.nativeStage(shard.searcher(), category("a")), index.expensive(factory)),
                    new SourcePassFixture.Columns(factory),
                    List.of("quantity", "price"),
                    List.of(ElementType.LONG, ElementType.LONG)
                );
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }, randomFrom(37, 64, 128, 4096)), partitioning, maxPageSize, limit, randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE))
            .get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        List<LeafReaderContext> leaves = index.reader.leaves();
        List<Row> rows = new ArrayList<>();
        for (Page page : pages) {
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            LongBlock quantity = page.getBlock(1);
            LongBlock price = page.getBlock(2);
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
