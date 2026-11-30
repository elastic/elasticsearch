/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.index.LeafReaderContext;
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
import org.elasticsearch.compute.lucene.query.MinCompetitiveQuery;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitiveTests;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.compute.pass.AndStage;
import org.elasticsearch.compute.pass.PassStage;
import org.elasticsearch.compute.pass.SourcePass;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.IntPredicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;

/**
 * A source operator that runs a pass while a {@link MinCompetitiveQuery} narrows what it collects, as it does under a top-n: the pass
 * has to evaluate and emit only the docs that are still competitive.
 */
public class CompetitivePassOperatorTests extends ComputeTestCase {
    private static final long BOUND = 30;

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

    public void testThePassEvaluatesAndEmitsOnlyTheCompetitiveDocs() throws IOException {
        List<Integer> evaluated = new CopyOnWriteArrayList<>();
        IntPredicate competitive = doc -> index.category[doc].equals("a") && index.quantity[doc] >= BOUND;

        Run run = run(DataPartitioning.SHARD, LuceneOperator.NO_LIMIT, evaluated);

        TreeSet<Integer> expected = index.expected(competitive);
        assertThat(expected.size(), greaterThan(0));
        assertThat(new TreeSet<>(run.emitted), equalTo(expected));
        assertThat(run.emitted.size(), equalTo(expected.size()));
        assertThat(new TreeSet<>(evaluated), equalTo(expected));
        assertThat(evaluated.size(), equalTo(expected.size()));
        MinCompetitiveQuery.Status minCompetitive = run.status.minCompetitive();
        assertThat(minCompetitive, notNullValue());
        assertThat(minCompetitive.updateInvocations(), greaterThan(0));
    }

    public void testALimitStopsThePassAmongTheCompetitiveDocs() throws IOException {
        int limit = between(1, 20);
        IntPredicate competitive = doc -> index.category[doc].equals("a") && index.quantity[doc] >= BOUND;

        Run run = run(DataPartitioning.SHARD, limit, new CopyOnWriteArrayList<>());

        TreeSet<Integer> expected = index.expected(competitive);
        assertThat(run.emitted.size(), equalTo(Math.min(limit, expected.size())));
        assertTrue(expected.containsAll(run.emitted));
    }

    private Run run(DataPartitioning partitioning, int limit, List<Integer> evaluated) throws IOException {
        BlockFactory blockFactory = blockFactory();
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(
            blockFactory.breaker(),
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE, false, false))
        );
        SharedMinCompetitiveTests.offerLongDesc(blockFactory, supplier, BOUND);
        MinCompetitiveQuery.Factory minCompetitive = new MinCompetitiveQuery.Factory(supplier, (ignored, page) -> {
            LongBlock block = page.getBlock(0);
            return SortedNumericDocValuesField.newSlowRangeQuery("quantity", block.getLong(0), Long.MAX_VALUE);
        });
        PassStage recorder = batch -> {
            DocWindow window = DocWindow.of(batch);
            for (int doc : batch.selection().docs()) {
                evaluated.add(window.leaf().docBase + doc);
            }
        };
        LuceneSourceOperator.Factory factory = new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(PassOperators.category("a"), List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            between(16, 64),
            limit,
            false,
            () -> 0L,
            LuceneSliceQueue.MIN_DOCS_PER_SLICE,
            QueryWarnings.EMIT,
            minCompetitive
        ).runPass(new PassSource((driver, shardIndex) -> SourcePass.of(new AndStage(recorder)), randomFrom(37, 64, 128)));

        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), blockFactory, null);
        LuceneSourceOperator operator = (LuceneSourceOperator) factory.get(driverContext);
        List<Page> pages = new ArrayList<>();
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        OperatorTestCase.assertDriverContext(driverContext);

        List<Integer> emitted = new ArrayList<>();
        List<LeafReaderContext> leaves = index.reader.leaves();
        for (Page page : pages) {
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            for (int position = 0; position < page.getPositionCount(); position++) {
                emitted.add(leaves.get(docs.segments().getInt(position)).docBase + docs.docs().getInt(position));
            }
            page.releaseBlocks();
        }
        SharedMinCompetitive channel = supplier.get();
        channel.close();
        channel.close();
        return new Run(emitted, (LuceneSourceOperator.Status) operator.status());
    }

    private record Run(List<Integer> emitted, LuceneSourceOperator.Status status) {}
}
