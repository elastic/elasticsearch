/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.data;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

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
        BlockFactory factory = newBlockFactory(ByteSizeValue.ofMb(1));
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
        BlockFactory factory = newBlockFactory(ByteSizeValue.ofMb(1));
        BytesRefArray values = new BytesRefArray(1, factory.bigArrays());
        values.append(new BytesRef("b"));
        BytesRefVector dictionary = factory.newBytesRefArrayVector(values, 1);
        ((AbstractBlockRefCounted) dictionary).enableBatchedReleases();
        OrdinalBytesRefBlock block = new OrdinalBytesRefBlock(factory.newIntArrayVector(new int[] { 0 }, 1).asBlock(), dictionary);
        block.close();
        assertTrue(dictionary.isReleased());
    }

    /**
     * Each page holds the last reference to its dictionary (the reader already released its own).
     * Without the byte cap all of them would stay charged until the
     * {@link SharedDictionaryReleases#FLUSH_INTERVAL} flush, well over the breaker limit, so building
     * a later dictionary in the loop would trip it.
     */
    public void testPendingBytesCapKeepsBreakerHeadroom() {
        ByteSizeValue limit = ByteSizeValue.ofKb(16);
        long cap = ByteSizeValue.ofKb(4).getBytes();
        BlockFactory factory = newBlockFactory(limit);
        long uncapped = 0;

        SharedDictionaryReleases.activate(new SharedDictionaryReleases(cap));
        try {
            for (int i = 0; i < SharedDictionaryReleases.FLUSH_INTERVAL - 1; i++) {
                BytesRefVector dictionary = batchedDictionary(factory);
                uncapped += dictionary.ramBytesUsed();
                Block page = pageOf(factory, dictionary);
                ((AbstractBlockRefCounted) dictionary).releaseOwnerReference();
                page.close();
                assertThat(factory.breaker().getUsed(), lessThan(cap));
            }
        } finally {
            SharedDictionaryReleases.deactivate();
        }
        assertThat("uncapped retention must exceed the limit", uncapped, greaterThan(limit.getBytes()));
        assertThat(factory.breaker().getUsed(), equalTo(0L));
    }

    /**
     * A dictionary its owner still holds does not count towards the cap: flushing it would free nothing.
     * Once the owner releases it, the next recorded release counts it, even for another dictionary.
     */
    public void testOwnerReleaseAfterRecordCountsAtNextRecord() {
        BlockFactory factory = newBlockFactory(ByteSizeValue.ofMb(1));
        BytesRefVector first = batchedDictionary(factory);
        BytesRefVector second = batchedDictionary(factory);
        SharedDictionaryReleases.activate(new SharedDictionaryReleases(1));
        try {
            pageOf(factory, first).close();
            ((AbstractBlockRefCounted) first).releaseOwnerReference();
            assertFalse("owned when recorded, so not counted yet", first.isReleased());
            pageOf(factory, second).close();
            assertTrue("the next record counts the released owner and flushes", first.isReleased());
            assertFalse(second.isReleased());
        } finally {
            SharedDictionaryReleases.deactivate();
        }
        ((AbstractBlockRefCounted) second).releaseOwnerReference();
        assertTrue(second.isReleased());
    }

    /** Several records of one owner-released dictionary count its bytes once. */
    public void testOwnerReleasedDictionaryCountedOnce() {
        BlockFactory factory = newBlockFactory(ByteSizeValue.ofMb(1));
        BytesRefVector dictionary = batchedDictionary(factory);
        BytesRefVector owned = batchedDictionary(factory);
        Block first = pageOf(factory, dictionary);
        Block second = pageOf(factory, dictionary);
        ((AbstractBlockRefCounted) dictionary).releaseOwnerReference();
        SharedDictionaryReleases.activate(new SharedDictionaryReleases(dictionary.ramBytesUsed() + 1));
        try {
            first.close();
            second.close();
            pageOf(factory, owned).close();
            assertFalse("counted once, below the cap", dictionary.isReleased());
        } finally {
            SharedDictionaryReleases.deactivate();
        }
        assertTrue(dictionary.isReleased());
        ((AbstractBlockRefCounted) owned).releaseOwnerReference();
        assertTrue(owned.isReleased());
    }

    private static BytesRefVector batchedDictionary(BlockFactory factory) {
        BytesRefArray values = new BytesRefArray(1, factory.bigArrays());
        values.append(new BytesRef(new byte[256]));
        BytesRefVector dictionary = factory.newBytesRefArrayVector(values, 1);
        ((AbstractBlockRefCounted) dictionary).enableBatchedReleases();
        return dictionary;
    }

    /** An ordinal page holding its own reference to {@code dictionary}. */
    private static Block pageOf(BlockFactory factory, BytesRefVector dictionary) {
        dictionary.incRef();
        return new OrdinalBytesRefBlock(factory.newIntArrayVector(new int[] { 0 }, 1).asBlock(), dictionary);
    }

    private static BlockFactory newBlockFactory(ByteSizeValue limit) {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, limit).withCircuitBreaking();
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
