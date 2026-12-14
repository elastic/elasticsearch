/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BatchMetadata;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.MockBlockFactory;
import org.elasticsearch.compute.test.RandomBlock;
import org.elasticsearch.test.ESTestCase;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;

public class ExchangeBufferTests extends ESTestCase {

    public void testDrainPages() throws Exception {
        ExchangeBuffer buffer = new ExchangeBuffer(randomIntBetween(10, 1000));
        var blockFactory = blockFactory();
        CountDownLatch latch = new CountDownLatch(1);
        Thread[] producers = new Thread[between(1, 4)];
        AtomicBoolean stopped = new AtomicBoolean();
        AtomicInteger addedPages = new AtomicInteger();
        for (int t = 0; t < producers.length; t++) {
            producers[t] = new Thread(() -> {
                safeAwait(latch);
                while (stopped.get() == false && addedPages.incrementAndGet() < 10_000) {
                    buffer.addPage(randomBoolean() ? randomPage(blockFactory) : randomBatchPage(blockFactory));
                }
            });
            producers[t].start();
        }
        latch.countDown();
        try {
            int minPage = between(10, 100);
            int receivedPage = 0;
            while (receivedPage < minPage) {
                Page p = buffer.pollPage();
                if (p != null) {
                    p.releaseBlocks();
                    ++receivedPage;
                }
            }
        } finally {
            buffer.finish(true);
            stopped.set(true);
        }
        for (Thread t : producers) {
            t.join();
        }
        assertThat(buffer.size(), equalTo(0));
        blockFactory.ensureAllBlocksAreReleased();
    }

    public void testOutstandingPages() throws Exception {
        ExchangeBuffer buffer = new ExchangeBuffer(randomIntBetween(1000, 10000));
        var blockFactory = blockFactory();
        Page p1 = randomPage(blockFactory);
        Page p2 = randomPage(blockFactory);
        buffer.addPage(p1);
        buffer.addPage(p2);
        buffer.finish(false);
        buffer.addPage(randomPage(blockFactory));
        assertThat(buffer.size(), equalTo(2));
        assertSame(buffer.pollPage(), p1);
        p1.releaseBlocks();
        assertSame(buffer.pollPage(), p2);
        p2.releaseBlocks();
        assertNull(buffer.pollPage());
        assertTrue(buffer.isFinished());
        blockFactory.ensureAllBlocksAreReleased();
    }

    /**
     * A batch page added after a finish that keeps the pages stays for its reader, which still needs every page of the batch.
     */
    public void testBatchPageOutlivesFinish() {
        ExchangeBuffer buffer = new ExchangeBuffer(randomIntBetween(1, 1000));
        var blockFactory = blockFactory();
        Page page = randomPage(blockFactory);
        buffer.addPage(page);
        buffer.finish(false);
        Page batchPage = randomBatchPage(blockFactory);
        buffer.addPage(batchPage);
        assertThat(buffer.size(), equalTo(2));
        assertSame(page, buffer.pollPage());
        page.releaseBlocks();
        assertSame(batchPage, buffer.pollPage());
        batchPage.releaseBlocks();
        assertFalse(buffer.isFinished());
        assertNull(buffer.pollPage());
        assertTrue(buffer.isFinished());
        blockFactory.ensureAllBlocksAreReleased();
    }

    /**
     * A drained buffer has no reader left, so it releases a batch page that is added later, as it does any other page.
     */
    public void testDrainedBufferReleasesBatchPage() {
        ExchangeBuffer buffer = new ExchangeBuffer(randomIntBetween(1, 1000));
        var blockFactory = blockFactory();
        if (randomBoolean()) {
            buffer.finish(false);
        }
        buffer.finish(true);
        buffer.addPage(randomBatchPage(blockFactory));
        assertThat(buffer.size(), equalTo(0));
        assertTrue(buffer.isFinished());
        blockFactory.ensureAllBlocksAreReleased();
    }

    /**
     * A sink adds pages while its reader finishes the buffer and discards the pages. A page that the sink adds right after
     * the drain of the finish can be taken by the reader before the sink sees the finish. The reader then discards it too.
     * So the buffer hands out no page once the finish started, and reports every page it doesn't hand out as discarded.
     */
    public void testHandsOutNoPageOnceFinishedDiscarding() throws Exception {
        var blockFactory = blockFactory();
        for (int round = 0; round < 50; round++) {
            AtomicInteger discarded = new AtomicInteger();
            ExchangeBuffer buffer = new ExchangeBuffer(randomIntBetween(1, 1000), page -> discarded.incrementAndGet());
            Page[] pages = new Page[between(100, 2000)];
            for (int p = 0; p < pages.length; p++) {
                pages[p] = new Page(blockFactory.newConstantIntBlockWith(p, 1));
            }
            CountDownLatch started = new CountDownLatch(1);
            Thread sink = new Thread(() -> {
                started.countDown();
                for (Page page : pages) {
                    buffer.addPage(page);
                }
            });
            sink.start();
            safeAwait(started);
            int handedOut = 0;
            int readBeforeFinish = between(0, 10);
            while (handedOut < readBeforeFinish && sink.isAlive()) {
                Page page = buffer.pollPage();
                if (page != null) {
                    page.releaseBlocks();
                    handedOut++;
                }
            }
            buffer.finish(true);
            int handedOutAfterFinish = 0;
            while (sink.isAlive()) {
                Page page = buffer.pollPage();
                if (page != null) {
                    page.releaseBlocks();
                    handedOutAfterFinish++;
                }
            }
            sink.join();
            assertThat("pages handed out after the buffer finished discarding", handedOutAfterFinish, equalTo(0));
            assertNull(buffer.pollPage());
            assertThat(buffer.size(), equalTo(0));
            assertTrue(buffer.isFinished());
            assertThat(handedOut + discarded.get(), equalTo(pages.length));
        }
        blockFactory.ensureAllBlocksAreReleased();
    }

    private static MockBlockFactory blockFactory() {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking();
        return new MockBlockFactory(BlockFactory.builder(bigArrays));
    }

    private static Page randomPage(BlockFactory blockFactory) {
        Block block = RandomBlock.randomBlock(
            blockFactory,
            randomFrom(ElementType.LONG, ElementType.BYTES_REF, ElementType.BOOLEAN),
            randomIntBetween(1, 100),
            randomBoolean(),
            0,
            between(1, 2),
            0,
            between(1, 2)
        ).block();
        return new Page(block);
    }

    private static Page randomBatchPage(BlockFactory blockFactory) {
        Page page = randomPage(blockFactory);
        Page batchPage = page.withBatchMetadata(new BatchMetadata(randomNonNegativeLong(), between(0, 10), randomBoolean()));
        page.releaseBlocks();
        return batchPage;
    }
}
