/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.tasks.TaskCancelledException;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * {@link NestedAnyStage} loads child columns, evaluates them and builds results through the block factory, in a loop over windows
 * of child docs. A breaker that trips at any of those steps, or a cancellation between two windows, must leave nothing charged and
 * everything the stage holds released.
 */
public class NestedAnyStageBreakerTests extends ComputeTestCase {
    private NestedPassFixture index;

    @Before
    public void buildIndex() throws IOException {
        index = NestedPassFixture.random(60, 12, 10_000);
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testATrippedBreakerLeavesNothingCharged() throws IOException {
        int tripped = 0;
        for (long limit : new long[] { 1, 64, 512, 2048, 4096, 8192, 16384, 32768 }) {
            BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(limit));
            NestedPassFixture.Columns columns = new NestedPassFixture.Columns(limited);
            try (Batch batch = parentBatch(); NestedAnyStage stage = stage(limited, columns, () -> {})) {
                stage.run(batch);
            } catch (CircuitBreakingException e) {
                tripped++;
            }
            assertThat("breaker after limit [" + limit + "]", limited.breaker().getUsed(), equalTo(0L));
            assertThat("columns closed after limit [" + limit + "]", columns.closed, equalTo(1));
        }
        assertThat(tripped, greaterThan(0));
    }

    public void testACrankyBreakerNeverLeaks() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try (Batch batch = parentBatch(); NestedAnyStage stage = stage(cranky, new NestedPassFixture.Columns(cranky), () -> {})) {
                    stage.run(batch);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    public void testACancellationBetweenTwoWindowsReleasesEverything() throws IOException {
        BlockFactory factory = blockFactory();
        NestedPassFixture.Columns columns = new NestedPassFixture.Columns(factory);
        AtomicInteger checks = new AtomicInteger();
        int cancelAt = between(2, 5);
        try (Batch batch = parentBatch(); NestedAnyStage stage = stage(factory, columns, () -> {
            if (checks.incrementAndGet() == cancelAt) {
                throw new TaskCancelledException("cancelled");
            }
        })) {
            expectThrows(TaskCancelledException.class, () -> stage.run(batch));
            assertThat(checks.get(), equalTo(cancelAt));
            assertThat(batch.selection().count() > 0, equalTo(true));
        }
        assertThat(factory.breaker().getUsed(), equalTo(0L));
        assertThat(columns.closed, equalTo(1));
    }

    public void testEveryWindowChecksForCancellation() throws IOException {
        BlockFactory factory = blockFactory();
        AtomicInteger checks = new AtomicInteger();
        try (
            Batch batch = parentBatch();
            NestedAnyStage stage = stage(factory, new NestedPassFixture.Columns(factory), checks::incrementAndGet)
        ) {
            stage.run(batch);
        }
        assertThat(checks.get(), greaterThan(1));
    }

    private Batch parentBatch() throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        Batch batch = new Batch(leaf.reader().maxDoc(), new NestedPassFixture.Columns(blockFactory()));
        batch.reset(new DocWindow(leaf, 0, leaf.reader().maxDoc()), leaf.reader().getLiveDocs());
        index.rootsOnly().run(batch);
        return batch;
    }

    private NestedAnyStage stage(BlockFactory factory, NestedPassFixture.Columns columns, Runnable checkForEarlyTermination)
        throws IOException {
        return new NestedAnyStage(
            index.roots,
            index.children("items"),
            NestedPassFixture.both(factory, index.tag("a")),
            columns,
            between(1, 16),
            false,
            checkForEarlyTermination
        );
    }
}
