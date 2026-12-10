/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;

public class SharedDictionaryReleasesTests extends ESTestCase {

    private static final class TestRefCounted extends AbstractBlockRefCounted {
        private final AtomicInteger closeCount = new AtomicInteger();

        @Override
        protected void closeInternal() {
            closeCount.incrementAndGet();
        }
    }

    public void testRecordsUntilFlushInterval() {
        TestRefCounted counted = refs(SharedDictionaryReleases.FLUSH_INTERVAL);
        SharedDictionaryReleases buffer = new SharedDictionaryReleases();
        SharedDictionaryReleases.activate(buffer);
        try {
            for (int i = 0; i < SharedDictionaryReleases.FLUSH_INTERVAL - 1; i++) {
                buffer.release(counted);
            }
            assertThat(counted.closeCount.get(), equalTo(0));
            assertTrue(counted.hasReferences());
            buffer.release(counted);
            assertThat(counted.closeCount.get(), equalTo(1));
            assertFalse(counted.hasReferences());
        } finally {
            SharedDictionaryReleases.deactivate();
        }
    }

    public void testDeactivateFlushesRemainder() {
        TestRefCounted counted = refs(3);
        SharedDictionaryReleases buffer = new SharedDictionaryReleases();
        SharedDictionaryReleases.activate(buffer);
        try {
            buffer.release(counted);
            buffer.release(counted);
            assertThat(counted.closeCount.get(), equalTo(0));
        } finally {
            SharedDictionaryReleases.deactivate();
        }
        assertThat(counted.closeCount.get(), equalTo(0));
        assertTrue(counted.decRef());
        assertThat(counted.closeCount.get(), equalTo(1));
    }

    public void testSecondFlushIsANoOp() {
        TestRefCounted counted = refs(2);
        SharedDictionaryReleases buffer = new SharedDictionaryReleases();
        buffer.release(counted);
        buffer.release(counted);
        buffer.flush();
        assertThat(counted.closeCount.get(), equalTo(1));
        buffer.flush();
        assertThat(counted.closeCount.get(), equalTo(1));
    }

    public void testTwoBuffersCloseOnce() {
        int perBuffer = randomIntBetween(1, SharedDictionaryReleases.FLUSH_INTERVAL + 5);
        TestRefCounted counted = refs(perBuffer * 2);
        SharedDictionaryReleases first = new SharedDictionaryReleases();
        SharedDictionaryReleases second = new SharedDictionaryReleases();
        startInParallel(2, i -> {
            SharedDictionaryReleases buffer = i == 0 ? first : second;
            for (int r = 0; r < perBuffer; r++) {
                buffer.release(counted);
            }
            buffer.flush();
        });
        assertThat(counted.closeCount.get(), equalTo(1));
        assertFalse(counted.hasReferences());
    }

    public void testNestedActivationFlushesOnlyTheInnerBuffer() {
        TestRefCounted outer = refs(1);
        TestRefCounted inner = refs(1);
        SharedDictionaryReleases outerBuffer = new SharedDictionaryReleases();
        SharedDictionaryReleases innerBuffer = new SharedDictionaryReleases();
        SharedDictionaryReleases.activate(outerBuffer);
        try {
            outerBuffer.release(outer);
            SharedDictionaryReleases.activate(innerBuffer);
            try {
                innerBuffer.release(inner);
                assertThat(inner.closeCount.get(), equalTo(0));
            } finally {
                SharedDictionaryReleases.deactivate();
            }
            assertThat(inner.closeCount.get(), equalTo(1));
            assertThat(outer.closeCount.get(), equalTo(0));
        } finally {
            SharedDictionaryReleases.deactivate();
        }
        assertThat(outer.closeCount.get(), equalTo(1));
    }

    public void testOrdinalBlockDefersSharedDictionaryUntilFlush() {
        BlockFactory factory = newBlockFactory();
        BytesRefArray values = new BytesRefArray(1, factory.bigArrays());
        values.append(new BytesRef("a"));
        BytesRefVector dictionary = factory.newBytesRefArrayVector(values, 1);
        ((AbstractBlockRefCounted) dictionary).enableBatchedReleases();
        OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(factory.newIntArrayVector(new int[] { 0 }, 1).asBlock(), dictionary);

        SharedDictionaryReleases buffer = new SharedDictionaryReleases();
        SharedDictionaryReleases.activate(buffer);
        try {
            block.close();
            assertFalse("page close records the dictionary release", dictionary.isReleased());
        } finally {
            SharedDictionaryReleases.deactivate();
        }
        assertTrue(dictionary.isReleased());
    }

    public void testOrdinalBlockWithoutBufferReleasesImmediately() {
        BlockFactory factory = newBlockFactory();
        BytesRefArray values = new BytesRefArray(1, factory.bigArrays());
        values.append(new BytesRef("b"));
        BytesRefVector dictionary = factory.newBytesRefArrayVector(values, 1);
        ((AbstractBlockRefCounted) dictionary).enableBatchedReleases();
        OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(factory.newIntArrayVector(new int[] { 0 }, 1).asBlock(), dictionary);
        block.close();
        assertTrue(dictionary.isReleased());
    }

    private static BlockFactory newBlockFactory() {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, new NoneCircuitBreakerService())
            .withCircuitBreaking();
        return BlockFactory.builder(bigArrays).breaker(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST)).build();
    }

    /** {@code refs} references, including the initial one, with batched releases enabled. */
    private static TestRefCounted refs(int refs) {
        TestRefCounted counted = new TestRefCounted();
        for (int i = 0; i < refs - 1; i++) {
            counted.incRef();
        }
        counted.enableBatchedReleases();
        return counted;
    }
}
