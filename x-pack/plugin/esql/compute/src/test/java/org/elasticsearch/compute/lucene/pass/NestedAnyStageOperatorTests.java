/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.pass.NestedPassFixture.Child;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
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

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/**
 * A {@link NestedAnyStage} in the pass of a {@link LuceneSourceOperator}: the operator emits exactly the parents the stage keeps, and
 * whatever the stage holds is released once when the operator is closed, whether it read to the end, stopped at a limit or failed.
 */
public class NestedAnyStageOperatorTests extends ComputeTestCase {
    private BlockFactory factory;
    private NestedPassFixture index;
    private MockShardContext shard;
    private List<NestedPassFixture.Columns> columns;

    @Before
    public void buildIndex() throws IOException {
        factory = blockFactory();
        index = NestedPassFixture.random(120, 12, 200);
        shard = new MockShardContext(index.reader, 0);
        columns = new ArrayList<>();
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testTheOperatorEmitsTheParentsTheStageKeeps() throws IOException {
        boolean negated = randomBoolean();
        DataPartitioning partitioning = randomFrom(DataPartitioning.values());

        List<Integer> docs = run(partitioning, LuceneOperator.NO_LIMIT, negated, false);

        assertThat(
            new TreeSet<>(docs),
            equalTo(negated ? index.expectedAllFalse("items", Child::expensiveState) : index.expected("items", Child::expensive, false))
        );
        assertThat(docs, hasSize(new TreeSet<>(docs).size()));
        for (NestedPassFixture.Columns used : columns) {
            assertThat(used.closed, is(1));
        }
    }

    public void testALimitStopsTheOperatorAndClosesTheStage() throws IOException {
        TreeSet<Integer> all = index.expectedAllFalse("items", Child::expensiveState);

        List<Integer> docs = run(DataPartitioning.SHARD, 3, true, false);

        assertThat(docs, hasSize(3));
        assertThat(all.containsAll(docs), is(true));
        assertThat(columns.isEmpty(), is(false));
        for (NestedPassFixture.Columns used : columns) {
            assertThat(used.closed, is(1));
        }
    }

    public void testAFailingChildStageLeavesTheStageToBeClosedExactlyOnceByTheOperator() {
        DriverContext driverContext = driverContext();
        Operator operator = operatorFactory(DataPartitioning.SEGMENT, LuceneOperator.NO_LIMIT, false, true).get(driverContext);
        try {
            expectThrows(IllegalStateException.class, () -> {
                Page page = operator.getOutput();
                while (page == null) {
                    page = operator.getOutput();
                }
                page.releaseBlocks();
            });
            assertThat(columns, hasSize(1));
            assertThat(columns.get(0).closed, is(0));
        } finally {
            operator.close();
        }
        assertThat(columns.get(0).closed, is(1));
    }

    private DriverContext driverContext() {
        return new DriverContext(nonBreakingBigArrays(), factory, null);
    }

    private LuceneSourceOperator.Factory operatorFactory(DataPartitioning partitioning, int limit, boolean negated, boolean failing) {
        return PassOperators.factory(shard, NestedPassFixture.rootQuery(), new PassSource((driverContext, shardIndex) -> {
            NestedPassFixture.Columns used = new NestedPassFixture.Columns(factory);
            synchronized (columns) {
                columns.add(used);
            }
            PassStage child = failing ? new Failing()
                : negated ? NestedPassFixture.expensiveKeepingUnknown(factory)
                : NestedPassFixture.expensive(factory);
            NestedAnyStage stage = new NestedAnyStage(
                index.roots,
                index.children("items"),
                child,
                used,
                between(1, 32),
                negated,
                driverContext::checkForEarlyTermination
            );
            return SourcePass.of(stage);
        }, randomFrom(37, 64, 128)), partitioning, 16, limit, randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE));
    }

    private List<Integer> run(DataPartitioning partitioning, int limit, boolean negated, boolean failing) throws IOException {
        DriverContext driverContext = driverContext();
        List<Page> pages = new ArrayList<>();
        new TestDriverRunner().run(
            TestDriverFactory.create(
                driverContext,
                operatorFactory(partitioning, limit, negated, failing).get(driverContext),
                List.of(),
                new TestResultPageSinkOperator(pages::add)
            )
        );
        OperatorTestCase.assertDriverContext(driverContext);
        List<Integer> docs = new ArrayList<>();
        for (Page page : pages) {
            DocVector vector = ((DocBlock) page.getBlock(0)).asVector();
            for (int i = 0; i < vector.getPositionCount(); i++) {
                docs.add(index.reader.leaves().get(vector.segments().getInt(i)).docBase + vector.docs().getInt(i));
            }
            page.releaseBlocks();
        }
        return docs;
    }

    private static final class Failing implements PassStage {
        @Override
        public void run(Batch batch) {
            throw new IllegalStateException("run failed");
        }
    }
}
