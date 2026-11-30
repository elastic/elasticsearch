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
import org.elasticsearch.compute.pass.Batch;
import org.elasticsearch.compute.pass.BatchColumns;
import org.elasticsearch.compute.pass.ExpressionStage;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * {@link ExpressionStage} loads columns, evaluates them and builds a result, all through the block factory. A breaker
 * that trips at any of those steps must leave nothing charged and nothing unreleased.
 */
public class ExpressionStageBreakerTests extends ComputeTestCase {
    private SourcePassFixture index;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testATrippedBreakerLeavesNothingCharged() throws IOException {
        int tripped = 0;
        for (long limit : new long[] { 1, 64, 512, 2048, 4096, 8192, 16384, 32768 }) {
            BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(limit));
            try (Batch batch = batch(new SourcePassFixture.Columns(limited)); ExpressionStage filter = index.expensive(limited)) {
                filter(filter, batch);
            } catch (CircuitBreakingException e) {
                tripped++;
            }
            assertThat("breaker after limit [" + limit + "]", limited.breaker().getUsed(), equalTo(0L));
        }
        assertThat(tripped, greaterThan(0));
    }

    public void testACrankyBreakerNeverLeaks() {
        for (int attempt = 0; attempt < 40; attempt++) {
            testWithCrankyBlockFactory(cranky -> {
                try (Batch batch = batch(new SourcePassFixture.Columns(cranky)); ExpressionStage filter = index.expensive(cranky)) {
                    filter(filter, batch);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    private Batch batch(BatchColumns columns) {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        Batch batch = new Batch(500, columns);
        batch.reset(new DocWindow(leaf, 0, Math.min(leaf.reader().maxDoc(), 500)), null);
        return batch;
    }

    private void filter(ExpressionStage filter, Batch batch) throws IOException {
        filter.run(batch);
    }
}
