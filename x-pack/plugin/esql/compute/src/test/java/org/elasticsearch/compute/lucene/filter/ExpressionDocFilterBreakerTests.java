/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.filter;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * {@link ExpressionDocFilter} loads columns, evaluates them and builds a result, all through the block factory. A breaker
 * that trips at any of those steps must leave nothing charged and nothing unreleased.
 */
public class ExpressionDocFilterBreakerTests extends ComputeTestCase {
    private DocFilterFixture index;

    @Before
    public void buildIndex() throws IOException {
        index = new DocFilterFixture();
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testATrippedBreakerLeavesNothingCharged() throws IOException {
        int tripped = 0;
        for (long limit : new long[] { 1, 64, 512, 2048, 4096, 8192, 16384, 32768 }) {
            BlockFactory limited = blockFactory(ByteSizeValue.ofBytes(limit));
            try (ExpressionDocFilter filter = index.expensive(new DocFilterFixture.Columns(limited), limited)) {
                filter(filter);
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
                try (ExpressionDocFilter filter = index.expensive(new DocFilterFixture.Columns(cranky), cranky)) {
                    filter(filter);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    private void filter(ExpressionDocFilter filter) throws IOException {
        LeafReaderContext leaf = index.reader.leaves().get(0);
        int to = Math.min(leaf.reader().maxDoc(), 500);
        FixedBitSet inPlay = new FixedBitSet(to);
        inPlay.set(0, to);
        filter.filter(new DocWindow(leaf, 0, to), inPlay);
    }
}
