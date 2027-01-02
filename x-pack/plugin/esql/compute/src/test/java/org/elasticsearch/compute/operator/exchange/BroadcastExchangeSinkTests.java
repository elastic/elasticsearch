/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.MockBlockFactory;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.equalTo;

public class BroadcastExchangeSinkTests extends ESTestCase {

    private static MockBlockFactory blockFactory() {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking();
        return new MockBlockFactory(BlockFactory.builder(bigArrays));
    }

    private static Page page(BlockFactory blockFactory, long first, int count) {
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(count)) {
            for (int i = 0; i < count; i++) {
                builder.appendLong(first + i);
            }
            Page page = new Page(builder.build());
            // what SinkOperator does before it hands a page to an exchange: the page is read by other threads from here on
            page.allowPassingToDifferentDriver();
            return page;
        }
    }

    private static long firstValue(Page page) {
        return ((LongBlock) page.getBlock(0)).getLong(0);
    }

    /**
     * Every consumer gets every page, in order, and the blocks are freed only when the last of them has released its page.
     */
    public void testEveryConsumerGetsEveryPage() {
        var blockFactory = blockFactory();
        int consumers = between(1, 5);
        List<LocalExchange> exchanges = new ArrayList<>();
        List<ExchangeSink> sinks = new ArrayList<>();
        List<ExchangeSource> sources = new ArrayList<>();
        for (int i = 0; i < consumers; i++) {
            LocalExchange exchange = new LocalExchange(100);
            exchanges.add(exchange);
            sinks.add(exchange.exchangeSink(() -> {}));
            sources.add(exchange.exchangeSource());
        }
        BroadcastExchangeSink broadcast = new BroadcastExchangeSink(sinks);
        int pages = between(1, 20);
        for (int p = 0; p < pages; p++) {
            broadcast.addPage(page(blockFactory, p * 10L, between(1, 10)));
        }
        broadcast.finish();
        assertTrue(broadcast.waitForWriting().listener().isDone());

        // the pages are all still held: nobody has released one yet, so nothing may have been freed
        assertThat(blockFactory.breaker().getUsed() > 0, equalTo(true));
        for (int c = 0; c < consumers; c++) {
            for (int p = 0; p < pages; p++) {
                Page received = sources.get(c).pollPage();
                assertNotNull("consumer " + c + " page " + p, received);
                assertThat(firstValue(received), equalTo(p * 10L));
                received.releaseBlocks();
            }
            assertNull(sources.get(c).pollPage());
            assertTrue(sources.get(c).isFinished());
        }
        blockFactory.ensureAllBlocksAreReleased();
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    /**
     * The producer waits for the slowest consumer and goes on when that one drains.
     */
    public void testSlowConsumerBlocksProducer() {
        var blockFactory = blockFactory();
        LocalExchange fast = new LocalExchange(2);
        LocalExchange slow = new LocalExchange(2);
        BroadcastExchangeSink broadcast = new BroadcastExchangeSink(List.of(fast.exchangeSink(() -> {}), slow.exchangeSink(() -> {})));
        ExchangeSource fastSource = fast.exchangeSource();
        ExchangeSource slowSource = slow.exchangeSource();
        for (int p = 0; p < 2; p++) {
            assertTrue(broadcast.waitForWriting().listener().isDone());
            broadcast.addPage(page(blockFactory, p, 1));
        }
        // the fast consumer drains, the slow one does not: the broadcast stays blocked
        for (int p = 0; p < 2; p++) {
            fastSource.pollPage().releaseBlocks();
        }
        var blocked = broadcast.waitForWriting();
        assertFalse(blocked.listener().isDone());
        AtomicBoolean unblocked = new AtomicBoolean();
        blocked.listener().addListener(ActionListener.running(() -> unblocked.set(true)));
        assertFalse(unblocked.get());

        slowSource.pollPage().releaseBlocks();
        assertTrue(unblocked.get());
        assertTrue(broadcast.waitForWriting().listener().isDone());

        slowSource.pollPage().releaseBlocks();
        broadcast.finish();
        fastSource.finish();
        slowSource.finish();
        blockFactory.ensureAllBlocksAreReleased();
    }

    /**
     * A consumer that stops reading must not hold the producer back, nor stop it while others read.
     */
    public void testConsumerThatFinishesEarlyDoesNotStallOthers() {
        var blockFactory = blockFactory();
        LocalExchange gone = new LocalExchange(1);
        LocalExchange reading = new LocalExchange(100);
        BroadcastExchangeSink broadcast = new BroadcastExchangeSink(List.of(gone.exchangeSink(() -> {}), reading.exchangeSink(() -> {})));
        ExchangeSource goneSource = gone.exchangeSource();
        ExchangeSource readingSource = reading.exchangeSource();

        broadcast.addPage(page(blockFactory, 0, 3));
        // the consumer that is gone: it finishes, and the pages it has not read are dropped
        goneSource.finish();
        assertFalse("one consumer still reads", broadcast.isFinished());
        for (int p = 1; p < 5; p++) {
            assertTrue("a gone consumer does not block", broadcast.waitForWriting().listener().isDone());
            broadcast.addPage(page(blockFactory, p, 3));
        }
        for (int p = 0; p < 5; p++) {
            Page received = readingSource.pollPage();
            assertThat(firstValue(received), equalTo((long) p));
            received.releaseBlocks();
        }
        // once every consumer is gone the producer can stop
        readingSource.finish();
        assertTrue(broadcast.isFinished());
        broadcast.finish();
        blockFactory.ensureAllBlocksAreReleased();
    }

    public void testCompletionWaitsForAllConsumers() {
        var blockFactory = blockFactory();
        LocalExchange first = new LocalExchange(10);
        LocalExchange second = new LocalExchange(10);
        BroadcastExchangeSink broadcast = new BroadcastExchangeSink(List.of(first.exchangeSink(() -> {}), second.exchangeSink(() -> {})));
        ExchangeSource firstSource = first.exchangeSource();
        ExchangeSource secondSource = second.exchangeSource();
        PlainActionFuture<Void> completed = new PlainActionFuture<>();
        broadcast.addCompletionListener(completed);

        broadcast.addPage(page(blockFactory, 0, 2));
        broadcast.finish();
        firstSource.pollPage().releaseBlocks();
        assertNull(firstSource.pollPage());
        assertFalse("the second consumer has not read its page", completed.isDone());
        secondSource.pollPage().releaseBlocks();
        assertNull(secondSource.pollPage());
        assertTrue(completed.isDone());
        blockFactory.ensureAllBlocksAreReleased();
    }

    /**
     * Producer and consumers on their own threads, as in a query: nothing is lost, duplicated or leaked.
     */
    public void testConcurrentProducerAndConsumers() throws Exception {
        var blockFactory = blockFactory();
        int consumers = between(2, 4);
        int pages = between(200, 1000);
        List<ExchangeSink> sinks = new ArrayList<>();
        List<ExchangeSource> sources = new ArrayList<>();
        for (int i = 0; i < consumers; i++) {
            LocalExchange exchange = new LocalExchange(between(1, 8));
            sinks.add(exchange.exchangeSink(() -> {}));
            sources.add(exchange.exchangeSource());
        }
        BroadcastExchangeSink broadcast = new BroadcastExchangeSink(sinks);
        CountDownLatch start = new CountDownLatch(1);
        long[] sums = new long[consumers];
        Thread[] threads = new Thread[consumers + 1];
        for (int c = 0; c < consumers; c++) {
            final int consumer = c;
            threads[c] = new Thread(() -> {
                safeAwait(start);
                ExchangeSource source = sources.get(consumer);
                while (source.isFinished() == false) {
                    Page received = source.pollPage();
                    if (received == null) {
                        Thread.yield();
                        continue;
                    }
                    sums[consumer] += firstValue(received);
                    received.releaseBlocks();
                }
            });
            threads[c].start();
        }
        threads[consumers] = new Thread(() -> {
            safeAwait(start);
            for (int p = 0; p < pages; p++) {
                while (broadcast.waitForWriting().listener().isDone() == false) {
                    Thread.yield();
                }
                broadcast.addPage(page(blockFactory, p, 1));
            }
            broadcast.finish();
        });
        threads[consumers].start();
        start.countDown();
        for (Thread t : threads) {
            t.join();
        }
        long expected = (long) pages * (pages - 1) / 2;
        for (int c = 0; c < consumers; c++) {
            assertThat("consumer " + c, sums[c], equalTo(expected));
        }
        blockFactory.ensureAllBlocksAreReleased();
    }

    public void testNeedsASink() {
        expectThrows(IllegalArgumentException.class, () -> new BroadcastExchangeSink(List.of()));
    }

    public void testAllSinksFinishedReleasesPageWithoutLeak() {
        var blockFactory = blockFactory();
        LocalExchange first = new LocalExchange(4);
        LocalExchange second = new LocalExchange(4);
        BroadcastExchangeSink broadcast = new BroadcastExchangeSink(List.of(first.exchangeSink(() -> {}), second.exchangeSink(() -> {})));
        first.exchangeSource().finish();
        second.exchangeSource().finish();
        assertTrue(broadcast.isFinished());
        // Adding a page after every sink finished must release its blocks cleanly.
        broadcast.addPage(page(blockFactory, 0, 5));
        broadcast.finish();
        blockFactory.ensureAllBlocksAreReleased();
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }
}
