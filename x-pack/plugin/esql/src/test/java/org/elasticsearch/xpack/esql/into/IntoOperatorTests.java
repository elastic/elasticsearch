/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.junit.After;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.into.IntoPageWriter.Factory.Indexing.DISCARD;
import static org.elasticsearch.xpack.esql.into.IntoPageWriter.Factory.Indexing.INDEX;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.CREATED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.Outcome.REFUSED;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.bulks;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.mockBigArrays;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.noFailures;
import static org.elasticsearch.xpack.esql.into.IntoTestUtils.stats;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class IntoOperatorTests extends ComputeTestCase {
    private static final List<Attribute> COLUMNS = List.of(new ReferenceAttribute(Source.EMPTY, "h", DataType.KEYWORD));

    @SuppressWarnings("this-escape")
    private final ThreadPool threadPool = new TestThreadPool(getTestName());
    private final IntoTestUtils.CapturingClient client = new IntoTestUtils.CapturingClient(threadPool);
    @SuppressWarnings("this-escape")
    private final BlockFactory factory = blockFactory();
    private final DriverContext driverContext = new DriverContext(mockBigArrays(), factory, null);
    private final IntoPageWriter.Factory sink = IntoPageWriter.Factory.createFactory(
        bulks(),
        client,
        factory.breaker(),
        IntoTestUtils.DEST,
        COLUMNS,
        INDEX,
        IntoOptions.DEFAULT,
        false,
        Set.of()
    );

    @After
    public void tearDownOperator() throws Exception {
        while (client.listeners.isEmpty() == false) {
            client.fail(new RuntimeException("test cleanup"));
        }
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    public void testStatsRowWaitsForBulks() {
        Operator op = new IntoOperator.Factory(sink, Function.identity()).get(driverContext);
        op.addInput(page("h1", "h2"));
        op.finish();
        assertThat(op.getOutput(), nullValue());
        assertFalse(op.isBlocked().listener().isDone());

        client.answer(CREATED, CREATED);
        assertThat(stats(op.getOutput()), equalTo(noFailures(2, 2)));
        assertTrue(op.isFinished());
    }

    public void testZeroPagesEmitsZeroZero() {
        Operator op = new IntoOperator.Factory(sink, Function.identity()).get(driverContext);
        op.finish();
        assertTrue(op.canProduceMoreDataWithoutExtraInput());
        assertThat(stats(op.getOutput()), equalTo(noFailures(0, 0)));
        assertTrue(op.isFinished());
    }

    public void testRecordedFailureIsRethrown() {
        Operator op = new IntoOperator.Factory(sink, Function.identity()).get(driverContext);
        op.addInput(page("ok", "bad"));
        op.finish();
        client.answer(CREATED, REFUSED);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, op::getOutput);
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testKeepGoingEmitsFailureColumns() {
        IntoOptions opts = IntoOptions.builder().keepGoing(true).build();
        var ipwFactory = IntoPageWriter.Factory.createFactory(
            bulks(),
            client,
            factory.breaker(),
            IntoTestUtils.DEST,
            COLUMNS,
            INDEX,
            opts,
            false,
            Set.of()
        );
        Operator op = new IntoOperator.Factory(ipwFactory, Function.identity()).get(driverContext);
        op.addInput(page("ok", "bad"));
        op.finish();
        client.answer(CREATED, REFUSED);
        assertThat(
            stats(op.getOutput()),
            equalTo(
                IntoStats.builder().total(2).created(1).failures(1).failureDetails(List.of("[400] mapper_parsing_exception[1]")).build()
            )
        );
        assertTrue(op.isFinished());
    }

    public void testFailureFastAtAddInput() {
        Operator op = new IntoOperator.Factory(sink, Function.identity()).get(driverContext);
        op.addInput(page("bad"));
        client.answer(REFUSED);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> op.addInput(page("next")));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(client.bulks, empty());
    }

    public void testSiblingDriverFailsFastWhenSharedSinkFails() {
        IntoOperator.Factory factory = new IntoOperator.Factory(sink, Function.identity());
        Operator first = factory.get(driverContext);
        Operator sibling = factory.get(driverContext);
        first.addInput(page("bad"));
        client.answer(REFUSED);

        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> sibling.addInput(page("sibling")));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(client.bulks, empty());
    }

    public void testCheckedExceptionSurfacesAsElasticsearchException() {
        Operator op = new IntoOperator.Factory(sink, Function.identity()).get(driverContext);
        op.addInput(page("h1"));
        op.finish();
        client.fail(new IOException("simulated IO failure"));
        ElasticsearchException e = expectThrows(ElasticsearchException.class, op::getOutput);
        assertThat(e.getMessage(), containsString("simulated IO failure"));
    }

    public void testDiscardModeDiscardsPages() {
        IntoPageWriter.Factory discardSink = IntoPageWriter.Factory.createFactory(
            bulks(),
            client,
            factory.breaker(),
            IntoTestUtils.DEST,
            COLUMNS,
            DISCARD,
            IntoOptions.DEFAULT,
            false,
            Set.of()
        );
        Operator op = new IntoOperator.Factory(discardSink, Function.identity()).get(driverContext);
        op.addInput(page("discarded"));
        op.finish();
        assertThat(client.bulks, empty());
        assertThat(stats(op.getOutput()), equalTo(noFailures(0, 0)));
        assertTrue(op.isFinished());
    }

    private Page page(String... values) {
        try (BytesRefBlock.Builder builder = factory.newBytesRefBlockBuilder(values.length)) {
            for (String value : values) {
                builder.appendBytesRef(new BytesRef(value));
            }
            return new Page(builder.build());
        }
    }
}
