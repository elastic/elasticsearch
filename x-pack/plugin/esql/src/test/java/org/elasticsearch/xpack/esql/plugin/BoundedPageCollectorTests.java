/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.session.SubPlanResultLimit;
import org.junit.After;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class BoundedPageCollectorTests extends ESTestCase {
    private final CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();

    @After
    public void assertAllReleased() {
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testNoLimitCollectsEverything() {
        BoundedPageCollector collector = new BoundedPageCollector(null);
        int pages = between(1, 20);
        for (int i = 0; i < pages; i++) {
            collector.accept(page(between(1, 1000)));
        }
        assertThat(collector.pages(), hasSize(pages));
        release(collector);
    }

    public void testAtLimitCollectsEverything() {
        Page first = page(between(1, 100));
        Page second = page(between(1, 100));
        long total = first.ramBytesUsedByBlocks() + second.ramBytesUsedByBlocks();
        BoundedPageCollector collector = new BoundedPageCollector(new SubPlanResultLimit(ByteSizeValue.ofBytes(total), Source.EMPTY));
        collector.accept(first);
        collector.accept(second);
        assertThat(collector.pages(), hasSize(2));
        release(collector);
    }

    /**
     * The page that crosses the limit fails {@code accept} but stays in {@link BoundedPageCollector#pages()}, so the
     * caller's failure path, which releases those pages, does not leak it.
     */
    public void testCrossingLimitFailsAndKeepsPageForRelease() {
        Page first = page(between(1, 100));
        var maxSize = ByteSizeValue.ofBytes(first.ramBytesUsedByBlocks());
        var origin = new Source(2, 2, "INLINE STATS c = COUNT(*) BY foo").withViewName("counts");
        BoundedPageCollector collector = new BoundedPageCollector(new SubPlanResultLimit(maxSize, origin));
        collector.accept(first);
        Page second = page(between(1, 100));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> collector.accept(second));
        var total = ByteSizeValue.ofBytes(first.ramBytesUsedByBlocks() + second.ramBytesUsedByBlocks());
        assertThat(
            e.getMessage(),
            equalTo(
                "line 2:3 (in view [counts]): The intermediate results for [INLINE STATS c = COUNT(*) BY foo] do not fit in memory. "
                    + "They require at least ["
                    + total
                    + "], but [esql.intermediate_local_relation_max_size] limits them to ["
                    + maxSize
                    + "]."
            )
        );
        assertThat(collector.pages(), hasSize(2));
        release(collector);
    }

    public void testCompactOnlyOnOverflow() {
        Page first = bytesPage(512);
        Page second = bytesPage(PageCacheRecycler.BYTE_PAGE_SIZE + 512);
        BytesRefBlock multiPage = second.getBlock(0);
        long firstBytes = first.ramBytesUsedByBlocks();
        long secondBytes = second.ramBytesUsedByBlocks();
        long savings = PageCacheRecycler.BYTE_PAGE_SIZE - 512;
        long limit = firstBytes + secondBytes - savings;
        var resultLimit = new SubPlanResultLimit(ByteSizeValue.ofBytes(limit), Source.EMPTY);
        var collector = new BoundedPageCollector(resultLimit);
        try {
            collector.accept(first);
            assertSame(first, collector.pages().get(0));
            assertEquals(firstBytes, first.ramBytesUsedByBlocks());
            collector.accept(second);
            assertNotSame(first, collector.pages().get(0));
            assertNotSame(second, collector.pages().get(1));
            assertEquals(firstBytes - savings, collector.pages().get(0).ramBytesUsedByBlocks());
            assertSame(multiPage, collector.pages().get(1).getBlock(0));
            assertEquals(secondBytes, collector.pages().get(1).ramBytesUsedByBlocks());
            assertEquals(limit, collector.pages().stream().mapToLong(Page::ramBytesUsedByBlocks).sum());

            // The next overflow must include only the new page's savings.
            Page third = bytesPage(512);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> collector.accept(third));
            long total = limit + firstBytes - savings;
            assertEquals(firstBytes - savings, collector.pages().get(2).ramBytesUsedByBlocks());
            assertEquals(resultLimit.exceededMessage(total, true), e.getMessage());
            assertThat(collector.pages(), hasSize(3));
        } finally {
            release(collector);
        }
    }

    public void testConcurrentCompaction() {
        int count = 32;
        long retained;
        try (Page sample = bytesPage(512)) {
            retained = sample.ramBytesUsedByBlocks() - (PageCacheRecycler.BYTE_PAGE_SIZE - 512);
        }
        long limit = count * retained;
        var collector = new BoundedPageCollector(new SubPlanResultLimit(ByteSizeValue.ofBytes(limit), Source.EMPTY));
        try {
            startInParallel(4, driver -> {
                for (int i = 0; i < count / 4; i++) {
                    Page page = bytesPage(512);
                    page.allowPassingToDifferentDriver();
                    collector.accept(page);
                }
            });
            assertThat(collector.pages(), hasSize(count));
            assertEquals(limit, collector.pages().stream().mapToLong(Page::ramBytesUsedByBlocks).sum());
        } finally {
            release(collector);
        }
    }

    private Page bytesPage(int payload) {
        int byteHint = Math.max(PageCacheRecycler.BYTE_PAGE_SIZE, payload);
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(2, byteHint)) {
            BytesRef value = new BytesRef(new byte[payload / 2]);
            builder.appendBytesRef(value).appendBytesRef(value);
            return new Page(builder.build());
        }
    }

    private Page page(int positions) {
        int[] values = new int[positions];
        for (int i = 0; i < positions; i++) {
            values[i] = randomInt();
        }
        return new Page(blockFactory.newIntArrayVector(values, positions).asBlock());
    }

    private static void release(BoundedPageCollector collector) {
        collector.pages().forEach(Page::releaseBlocks);
    }
}
