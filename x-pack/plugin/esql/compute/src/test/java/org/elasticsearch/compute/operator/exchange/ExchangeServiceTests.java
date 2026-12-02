/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterModule;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.EsqlRefCountingListener;
import org.elasticsearch.compute.data.BatchMetadata;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.DriverRunner;
import org.elasticsearch.compute.operator.SinkOperator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.MockBlockFactory;
import org.elasticsearch.core.ReleasableRef;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskAwareRequest;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.test.transport.StubbableTransport;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.transport.AbstractSimpleTransportTestCase;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;

public class ExchangeServiceTests extends ESTestCase {

    private TestThreadPool threadPool;

    private static final String ESQL_TEST_EXECUTOR = "esql_test_executor";

    @Before
    public void setThreadPool() {
        int numThreads = randomBoolean() ? 1 : between(2, 16);
        threadPool = new TestThreadPool(
            "test",
            new FixedExecutorBuilder(Settings.EMPTY, ESQL_TEST_EXECUTOR, numThreads, 1024, "esql", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
    }

    @After
    public void shutdownThreadPool() {
        terminate(threadPool);
    }

    public void testBasic() throws Exception {
        BlockFactory blockFactory = blockFactory();
        Page[] pages = new Page[7];
        for (int i = 0; i < pages.length; i++) {
            pages[i] = new Page(blockFactory.newConstantIntBlockWith(i, 2));
        }
        ExchangeSinkHandler sinkExchanger = new ExchangeSinkHandler(2, threadPool.relativeTimeInMillisSupplier());
        AtomicInteger pagesAddedToSink = new AtomicInteger();
        ExchangeSink sink1 = sinkExchanger.createExchangeSink(pagesAddedToSink::incrementAndGet);
        ExchangeSink sink2 = sinkExchanger.createExchangeSink(pagesAddedToSink::incrementAndGet);
        ExchangeSourceHandler sourceExchanger = new ExchangeSourceHandler(3, threadPool.executor(ESQL_TEST_EXECUTOR));
        ExchangeSource source = sourceExchanger.createExchangeSource();
        AtomicInteger pagesAddedToSource = new AtomicInteger();
        PlainActionFuture<Void> remoteSinkFuture = new PlainActionFuture<>();
        sourceExchanger.addRemoteSink(
            sinkExchanger::fetchPageAsync,
            randomBoolean(),
            pagesAddedToSource::incrementAndGet,
            1,
            remoteSinkFuture
        );
        SubscribableListener<Void> waitForReading = source.waitForReading().listener();
        assertFalse(waitForReading.isDone());
        assertNull(source.pollPage());
        assertTrue(sink1.waitForWriting().listener().isDone());
        randomFrom(sink1, sink2).addPage(pages[0]);
        assertThat(pagesAddedToSink.get(), equalTo(1));
        randomFrom(sink1, sink2).addPage(pages[1]);
        assertThat(pagesAddedToSink.get(), equalTo(2));
        assertBusy(() -> assertThat(pagesAddedToSource.get(), equalTo(2)));
        // source and sink buffers can store 5 pages
        for (Page p : List.of(pages[2], pages[3], pages[4])) {
            ExchangeSink sink = randomFrom(sink1, sink2);
            assertBusy(() -> assertTrue(sink.waitForWriting().listener().isDone()));
            sink.addPage(p);
        }
        assertThat(pagesAddedToSink.get(), equalTo(5));
        assertBusy(() -> assertThat(pagesAddedToSource.get(), equalTo(3)));
        // sink buffer is full
        assertFalse(randomFrom(sink1, sink2).waitForWriting().listener().isDone());
        assertBusy(() -> assertTrue(source.waitForReading().listener().isDone()));
        assertEquals(pages[0], source.pollPage());
        assertBusy(() -> assertTrue(source.waitForReading().listener().isDone()));
        assertEquals(pages[1], source.pollPage());
        assertBusy(() -> assertThat(pagesAddedToSource.get(), equalTo(5)));
        // sink can write again
        assertBusy(() -> assertTrue(randomFrom(sink1, sink2).waitForWriting().listener().isDone()));
        randomFrom(sink1, sink2).addPage(pages[5]);
        assertBusy(() -> assertTrue(randomFrom(sink1, sink2).waitForWriting().listener().isDone()));
        randomFrom(sink1, sink2).addPage(pages[6]);
        assertThat(pagesAddedToSink.get(), equalTo(7));
        // sink buffer is full
        assertFalse(randomFrom(sink1, sink2).waitForWriting().listener().isDone());
        sink1.finish();
        assertTrue(sink1.isFinished());
        for (int i = 0; i < 5; i++) {
            assertBusy(() -> assertTrue(source.waitForReading().listener().isDone()));
            assertEquals(pages[2 + i], source.pollPage());
        }
        assertBusy(() -> assertThat(pagesAddedToSource.get(), equalTo(7)));
        // source buffer is empty
        assertFalse(source.waitForReading().listener().isDone());
        assertBusy(() -> assertTrue(sink2.waitForWriting().listener().isDone()));
        sink2.finish();
        assertTrue(sink2.isFinished());
        assertBusy(() -> assertTrue(source.isFinished()));
        source.finish();
        ESTestCase.terminate(threadPool);
        for (Page page : pages) {
            page.releaseBlocks();
        }
        safeGet(remoteSinkFuture);
    }

    public void testLocalExchangeBasic() {
        BlockFactory blockFactory = blockFactory();
        Page[] pages = new Page[] {
            new Page(blockFactory.newConstantIntBlockWith(0, 1)),
            new Page(blockFactory.newConstantIntBlockWith(1, 1)),
            new Page(blockFactory.newConstantIntBlockWith(2, 1)) };
        LocalExchange exchange = new LocalExchange(2);
        ExchangeSource source = exchange.exchangeSource();
        AtomicInteger pagesAdded = new AtomicInteger();
        ExchangeSink sink1 = exchange.exchangeSink(pagesAdded::incrementAndGet);
        ExchangeSink sink2 = exchange.exchangeSink(pagesAdded::incrementAndGet);

        assertFalse(source.waitForReading().listener().isDone());
        sink1.addPage(pages[0]);
        sink2.addPage(pages[1]);
        assertThat(pagesAdded.get(), equalTo(2));
        assertFalse(sink1.waitForWriting().listener().isDone());

        assertSame(pages[0], source.pollPage());
        assertTrue(sink1.waitForWriting().listener().isDone());
        sink1.finish();
        assertTrue(sink1.isFinished());
        assertFalse(source.isFinished());

        sink2.addPage(pages[2]);
        sink2.finish();
        assertSame(pages[1], source.pollPage());
        assertSame(pages[2], source.pollPage());
        assertNull(source.pollPage());
        assertTrue(source.isFinished());
        source.finish();

        for (Page page : pages) {
            page.releaseBlocks();
        }
    }

    /**
     * Generates sequence numbers up to the {@code maxInputSeqNo} (exclusive)
     */
    static class SeqNoGenerator implements SourceOperator.SourceOperatorFactory {
        final AtomicInteger nextSeqNo = new AtomicInteger(-1);
        final int maxInputSeqNo;

        SeqNoGenerator(int maxInputSeqNo) {
            this.maxInputSeqNo = maxInputSeqNo;
        }

        @Override
        public String describe() {
            return "SeqNoGenerator(maxInputSeqNo=" + maxInputSeqNo + ")";
        }

        @Override
        public SourceOperator get(DriverContext driverContext) {
            return new SourceOperator() {
                @Override
                public void finish() {

                }

                @Override
                public boolean isFinished() {
                    return nextSeqNo.get() >= maxInputSeqNo;
                }

                @Override
                public Page getOutput() {
                    if (randomInt(100) < 5) {
                        return null;
                    }
                    int size = randomIntBetween(1, 10);
                    try (IntBlock.Builder builder = driverContext.blockFactory().newIntBlockBuilder(size)) {
                        for (int i = 0; i < size; i++) {
                            int seqNo = nextSeqNo.incrementAndGet();
                            if (seqNo < maxInputSeqNo) {
                                builder.appendInt(seqNo);
                            }
                        }
                        return new Page(builder.build());
                    }
                }

                @Override
                public void close() {

                }
            };
        }
    }

    /**
     * Collects the received sequence numbers that are less than {@code maxOutputSeqNo}.
     */
    static final class SeqNoCollector implements SinkOperator.SinkOperatorFactory {
        final long maxOutputSeqNo;
        final Set<Integer> receivedSeqNos = ConcurrentCollections.newConcurrentSet();

        SeqNoCollector(long maxOutputSeqNo) {
            this.maxOutputSeqNo = maxOutputSeqNo;
        }

        @Override
        public String describe() {
            return "SeqNoCollector(maxOutputSeqNo=" + maxOutputSeqNo + ")";
        }

        @Override
        public SinkOperator get(DriverContext driverContext) {
            return new SinkOperator() {
                private boolean finished = false;

                @Override
                public boolean needsInput() {
                    return isFinished() == false;
                }

                @Override
                protected void doAddInput(Page page) {
                    try {
                        assertFalse("already finished", finished);
                        IntBlock block = page.getBlock(0);
                        for (int i = 0; i < block.getPositionCount(); i++) {
                            int v = block.getInt(i);
                            if (v < maxOutputSeqNo) {
                                assertTrue(receivedSeqNos.add(v));
                                // Early termination
                                if (receivedSeqNos.size() >= maxOutputSeqNo && randomBoolean()) {
                                    finished = true;
                                }
                            }
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                }

                @Override
                public void finish() {
                    finished = true;
                }

                @Override
                public boolean isFinished() {
                    return finished;
                }

                @Override
                public void close() {

                }
            };
        }
    }

    Set<Integer> runConcurrentTest(
        int maxInputSeqNo,
        int maxOutputSeqNo,
        Supplier<ExchangeSource> exchangeSource,
        Supplier<ExchangeSink> exchangeSink
    ) {
        final SeqNoCollector seqNoCollector = new SeqNoCollector(maxOutputSeqNo);
        final SeqNoGenerator seqNoGenerator = new SeqNoGenerator(maxInputSeqNo);
        int numSinks = randomIntBetween(1, 8);
        int numSources = randomIntBetween(1, 8);
        List<Driver> drivers = new ArrayList<>(numSinks + numSources);
        for (int i = 0; i < numSinks; i++) {
            DriverContext dc = driverContext();
            Driver d = createDriver(
                "test-session:1",
                "sink-" + i,
                dc,
                seqNoGenerator.get(dc),
                new ExchangeSinkOperator(exchangeSink.get())
            );
            drivers.add(d);
        }
        for (int i = 0; i < numSources; i++) {
            DriverContext dc = driverContext();
            Driver d = createDriver(
                "test-session:2",
                "source-" + i,
                dc,
                new ExchangeSourceOperator(exchangeSource.get()),
                seqNoCollector.get(dc)
            );
            drivers.add(d);
        }
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        new DriverRunner(threadPool.getThreadContext()) {
            @Override
            protected void start(Driver driver, ActionListener<Void> listener) {
                Driver.start(threadPool.getThreadContext(), threadPool.executor(ESQL_TEST_EXECUTOR), driver, between(1, 10000), listener);
            }
        }.runToCompletion(drivers, future);
        future.actionGet(TimeValue.timeValueMinutes(1));
        return seqNoCollector.receivedSeqNos;
    }

    private static Driver createDriver(
        String sessionId,
        String description,
        DriverContext dc,
        SourceOperator sourceOperator,
        SinkOperator sinkOperator
    ) {
        return new Driver(
            sessionId,
            "test",
            "unset",
            "unset",
            0,
            0,
            dc,
            () -> description,
            sourceOperator,
            List.of(),
            sinkOperator,
            Driver.DEFAULT_STATUS_INTERVAL,
            () -> {}
        );
    }

    public void testConcurrentWithHandlers() {
        var sourceExchanger = new ExchangeSourceHandler(randomExchangeBuffer(), threadPool.executor(ESQL_TEST_EXECUTOR));
        PlainActionFuture<Void> remoteSinksFuture = new PlainActionFuture<>();
        try (RefCountingListener refs = new RefCountingListener(remoteSinksFuture)) {
            List<ExchangeSinkHandler> sinkHandlers = new ArrayList<>();
            Supplier<ExchangeSink> exchangeSink = () -> {
                final ExchangeSinkHandler sinkHandler;
                if (sinkHandlers.isEmpty() == false && randomBoolean()) {
                    sinkHandler = randomFrom(sinkHandlers);
                } else {
                    sinkHandler = new ExchangeSinkHandler(randomExchangeBuffer(), threadPool.relativeTimeInMillisSupplier());
                    sourceExchanger.addRemoteSink(
                        sinkHandler::fetchPageAsync,
                        randomBoolean(),
                        () -> {},
                        randomIntBetween(1, 3),
                        refs.acquire()
                    );
                    sinkHandlers.add(sinkHandler);
                }
                return sinkHandler.createExchangeSink(() -> {});
            };
            final int maxInputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
            final int maxOutputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
            Set<Integer> actualSeqNos = runConcurrentTest(
                maxInputSeqNo,
                maxOutputSeqNo,
                sourceExchanger::createExchangeSource,
                exchangeSink
            );
            var expectedSeqNos = IntStream.range(0, Math.min(maxInputSeqNo, maxOutputSeqNo)).boxed().collect(Collectors.toSet());
            assertThat(actualSeqNos, hasSize(expectedSeqNos.size()));
            assertThat(actualSeqNos, equalTo(expectedSeqNos));
        }
        safeGet(remoteSinksFuture);
    }

    public void testExchangeSourceContinueOnFailure() {
        var exchangeSourceHandler = new ExchangeSourceHandler(randomExchangeBuffer(), threadPool.executor(ESQL_TEST_EXECUTOR));
        final int maxInputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
        final int maxOutputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
        Set<Integer> expectedSeqNos = ConcurrentCollections.newConcurrentSet();
        AtomicInteger failedRequests = new AtomicInteger();
        AtomicInteger totalSinks = new AtomicInteger();
        AtomicInteger failedSinks = new AtomicInteger();
        AtomicInteger completedSinks = new AtomicInteger();
        PlainActionFuture<Void> remoteSinksFuture = new PlainActionFuture<>();
        try (RefCountingListener refs = new RefCountingListener(remoteSinksFuture)) {
            Supplier<ExchangeSink> exchangeSink = () -> {
                var sinkHandler = new ExchangeSinkHandler(randomExchangeBuffer(), threadPool.relativeTimeInMillisSupplier());
                int failAfter = randomBoolean() ? Integer.MAX_VALUE : randomIntBetween(0, 100);
                AtomicInteger fetched = new AtomicInteger();
                int instance = randomIntBetween(1, 3);
                totalSinks.incrementAndGet();
                AtomicBoolean sinkFailed = new AtomicBoolean();
                ActionListener<Void> oneSinkListener = refs.acquire();
                exchangeSourceHandler.addRemoteSink((allSourcesFinished, listener) -> {
                    // Don't simulate failure when allSourcesFinished - the exchange source might have
                    // already completed, and the failure can be ignored in the completion listener
                    if (fetched.incrementAndGet() > failAfter && allSourcesFinished == false) {
                        sinkHandler.fetchPageAsync(true, listener.delegateFailure((l, r) -> {
                            failedRequests.incrementAndGet();
                            sinkFailed.set(true);
                            listener.onFailure(new CircuitBreakingException("simulated", CircuitBreaker.Durability.PERMANENT));
                        }));
                    } else {
                        sinkHandler.fetchPageAsync(allSourcesFinished, listener.delegateFailure((l, r) -> {
                            Page page = r.takePage();
                            if (page != null) {
                                IntBlock block = page.getBlock(0);
                                for (int i = 0; i < block.getPositionCount(); i++) {
                                    int v = block.getInt(i);
                                    if (v < maxOutputSeqNo) {
                                        expectedSeqNos.add(v);
                                    }
                                }
                            }
                            l.onResponse(new ExchangeResponse(page, r.finished()));
                        }));
                    }
                }, false, () -> {}, instance, ActionListener.wrap(r -> {
                    assertFalse(sinkFailed.get());
                    completedSinks.incrementAndGet();
                    oneSinkListener.onResponse(null);
                }, e -> {
                    assertTrue(sinkFailed.get());
                    failedSinks.incrementAndGet();
                    oneSinkListener.onFailure(e);
                }));
                return sinkHandler.createExchangeSink(() -> {});
            };
            Set<Integer> actualSeqNos = runConcurrentTest(
                maxInputSeqNo,
                maxOutputSeqNo,
                exchangeSourceHandler::createExchangeSource,
                exchangeSink
            );
            assertThat(actualSeqNos, equalTo(expectedSeqNos));
        }
        if (failedRequests.get() > 0) {
            expectThrows(CircuitBreakingException.class, () -> remoteSinksFuture.actionGet(1, TimeUnit.MINUTES));
            assertThat(failedSinks.get(), greaterThan(0));
            assertThat(completedSinks.get() + failedSinks.get(), equalTo(totalSinks.get()));
        } else {
            safeGet(remoteSinksFuture);
            assertThat(failedSinks.get(), equalTo(0));
            assertThat(completedSinks.get(), equalTo(totalSinks.get()));
        }
    }

    public void testClosingSinks() {
        BlockFactory blockFactory = blockFactory();
        IntBlock block1 = blockFactory.newConstantIntBlockWith(1, 2);
        IntBlock block2 = blockFactory.newConstantIntBlockWith(1, 2);
        Page p1 = new Page(block1);
        Page p2 = new Page(block2);
        ExchangeSinkHandler sinkExchanger = new ExchangeSinkHandler(2, threadPool.relativeTimeInMillisSupplier());
        ExchangeSink sink = sinkExchanger.createExchangeSink(() -> {});
        sink.addPage(p1);
        sink.addPage(p2);
        assertFalse(sink.waitForWriting().listener().isDone());
        PlainActionFuture<ExchangeResponse> future = new PlainActionFuture<>();
        sinkExchanger.fetchPageAsync(true, future);
        ExchangeResponse resp = safeGet(future);
        assertTrue(resp.finished());
        assertNull(resp.takePage());
        assertTrue(sink.waitForWriting().listener().isDone());
        assertTrue(sink.isFinished());
    }

    /**
     * The sink handler reports each page it drops instead of sending it: the pages it still buffers when its source finishes
     * early or it fails, and the pages its sinks add after that. It doesn't report the pages it sends.
     */
    public void testOnPageDiscardedSeesEveryDroppedPage() {
        ExchangeSinkHandler sinkHandler = new ExchangeSinkHandler(100, threadPool.relativeTimeInMillisSupplier());
        List<Integer> discarded = Collections.synchronizedList(new ArrayList<>());
        sinkHandler.setOnPageDiscarded(page -> discarded.add(page.<IntBlock>getBlock(0).getInt(0)));
        ExchangeSink sink = sinkHandler.createExchangeSink(() -> {});
        BlockFactory blockFactory = blockFactory();
        int sent = between(0, 5);
        int buffered = between(1, 5);
        int late = between(0, 5);
        for (int n = 0; n < sent + buffered; n++) {
            sink.addPage(new Page(blockFactory.newConstantIntBlockWith(n, 1)));
        }
        for (int n = 0; n < sent; n++) {
            PlainActionFuture<Page> future = new PlainActionFuture<>();
            sinkHandler.fetchPageAsync(false, future.map(ExchangeResponse::takePage));
            Page page = safeGet(future);
            assertThat(page.<IntBlock>getBlock(0).getInt(0), equalTo(n));
            page.releaseBlocks();
        }
        assertThat(discarded, empty());

        if (randomBoolean()) {
            // the source has enough pages, like after a stop
            PlainActionFuture<Boolean> future = new PlainActionFuture<>();
            sinkHandler.fetchPageAsync(true, future.map(response -> {
                assertNull(response.takePage());
                return response.finished();
            }));
            assertTrue(safeGet(future));
        } else {
            // like a cancellation or a failure of the request
            sinkHandler.onFailure(new IOException("simulated"));
        }
        for (int n = sent + buffered; n < sent + buffered + late; n++) {
            sink.addPage(new Page(blockFactory.newConstantIntBlockWith(n, 1)));
        }

        assertThat(discarded, equalTo(IntStream.range(sent, sent + buffered + late).boxed().toList()));
        sink.finish();
        assertTrue(sinkHandler.isFinished());
    }

    public void testFinishEarly() {
        ExchangeSourceHandler sourceHandler = new ExchangeSourceHandler(20, threadPool.generic());
        Semaphore permits = new Semaphore(between(1, 5));
        BlockFactory blockFactory = blockFactory();
        Queue<Page> pages = ConcurrentCollections.newQueue();
        ExchangeSource exchangeSource = sourceHandler.createExchangeSource();
        AtomicBoolean sinkClosed = new AtomicBoolean();
        PlainActionFuture<Void> sinkCompleted = new PlainActionFuture<>();
        sourceHandler.addRemoteSink((allSourcesFinished, listener) -> {
            if (allSourcesFinished) {
                sinkClosed.set(true);
                permits.release(10);
                listener.onResponse(new ExchangeResponse(null, sinkClosed.get()));
            } else {
                try {
                    if (permits.tryAcquire(between(0, 100), TimeUnit.MICROSECONDS)) {
                        boolean closed = sinkClosed.get();
                        final Page page;
                        if (closed) {
                            page = new Page(blockFactory.newConstantIntBlockWith(1, 1));
                            pages.add(page);
                        } else {
                            page = null;
                        }
                        listener.onResponse(new ExchangeResponse(page, closed));
                    } else {
                        listener.onResponse(new ExchangeResponse(null, sinkClosed.get()));
                    }
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }
        }, false, () -> {}, between(1, 3), sinkCompleted);
        threadPool.schedule(
            () -> sourceHandler.finishEarly(randomBoolean(), ActionListener.noop()),
            TimeValue.timeValueMillis(between(0, 10)),
            threadPool.generic()
        );
        sinkCompleted.actionGet();
        Page p;
        while ((p = exchangeSource.pollPage()) != null) {
            assertSame(p, pages.poll());
            p.releaseBlocks();
        }
        while ((p = pages.poll()) != null) {
            p.releaseBlocks();
        }
        assertTrue(exchangeSource.isFinished());
        exchangeSource.finish();
    }

    /**
     * The page callback of a remote sink sees every page that arrives, before the buffer takes it. That includes the pages
     * that the buffer discards because the source already finished, which no driver reads.
     */
    public void testOnPageFetchedSeesEveryArrivingPage() throws Exception {
        ExchangeSourceHandler sourceHandler = new ExchangeSourceHandler(100, threadPool.generic());
        ExchangeSource exchangeSource = sourceHandler.createExchangeSource();
        BlockFactory blockFactory = blockFactory();
        int pages = between(1, 20);
        boolean sourceFinishes = randomBoolean();
        AtomicInteger sent = new AtomicInteger();
        List<Integer> seen = Collections.synchronizedList(new ArrayList<>());
        PlainActionFuture<Void> sinkCompleted = new PlainActionFuture<>();
        sourceHandler.addRemoteSink((allSourcesFinished, listener) -> {
            if (allSourcesFinished) {
                // like a real sink, which drops its pages once its source finished
                listener.onResponse(new ExchangeResponse(null, true));
                return;
            }
            int n = sent.getAndIncrement();
            if (sourceFinishes && n == 0) {
                // the source needs no more pages, so the buffer discards the page on its way
                exchangeSource.finish();
            }
            Page page = new Page(blockFactory.newConstantIntBlockWith(n, 1));
            listener.onResponse(new ExchangeResponse(page, n == pages - 1));
        }, randomBoolean(), page -> seen.add(page.<IntBlock>getBlock(0).getInt(0)), 1, sinkCompleted);
        sinkCompleted.actionGet(TimeValue.timeValueSeconds(10));

        assertThat(seen, equalTo(IntStream.range(0, sent.get()).boxed().toList()));
        List<Integer> read = new ArrayList<>();
        assertBusy(() -> {
            Page polled;
            while ((polled = exchangeSource.pollPage()) != null) {
                read.add(polled.<IntBlock>getBlock(0).getInt(0));
                polled.releaseBlocks();
            }
            assertTrue(exchangeSource.isFinished());
        });
        if (sourceFinishes) {
            assertThat(read, empty());
        } else {
            assertThat(sent.get(), equalTo(pages));
            assertThat(read, equalTo(seen));
        }
        exchangeSource.finish();
    }

    public void testConcurrentWithTransportActions() {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        Set<String> finishingRequests = ConcurrentCollections.newConcurrentSet();
        node1.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            final ExchangeRequest exchangeRequest = (ExchangeRequest) request;
            if (exchangeRequest.sourcesFinished()) {
                String exchangeId = exchangeRequest.exchangeId();
                assertTrue("tried to finish [" + exchangeId + "] twice", finishingRequests.add(exchangeId));
            }
            handler.messageReceived(request, channel, task);
        });

        try (exchange0; exchange1; node0; node1) {
            String exchangeId = "exchange";
            Task task = new Task(1, "", "", "", null, Collections.emptyMap());
            var sourceHandler = new ExchangeSourceHandler(randomExchangeBuffer(), threadPool.executor(ESQL_TEST_EXECUTOR));
            ExchangeSinkHandler sinkHandler = exchange1.createSinkHandler(exchangeId, randomExchangeBuffer());
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            sourceHandler.addRemoteSink(
                exchange0.newRemoteSink(task, exchangeId, node0, connection),
                randomBoolean(),
                () -> {},
                randomIntBetween(1, 5),
                ActionListener.noop()
            );
            final int maxInputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
            final int maxOutputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
            Set<Integer> actualSeqNos = runConcurrentTest(
                maxInputSeqNo,
                maxOutputSeqNo,
                sourceHandler::createExchangeSource,
                () -> sinkHandler.createExchangeSink(() -> {})
            );
            var expectedSeqNos = IntStream.range(0, Math.min(maxInputSeqNo, maxOutputSeqNo)).boxed().collect(Collectors.toSet());
            assertThat(actualSeqNos, hasSize(expectedSeqNos.size()));
            assertThat(actualSeqNos, equalTo(expectedSeqNos));
        }
    }

    public void testFailToRespondPage() throws Exception {
        Settings settings = Settings.builder().build();
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(settings, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(settings, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        final int maxSeqNo = randomIntBetween(1000, 5000);
        final int disconnectOnSeqNo = randomIntBetween(100, 500);
        node1.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, new StubbableTransport.RequestHandlingBehavior<>() {
            @Override
            public void messageReceived(
                TransportRequestHandler<TransportRequest> handler,
                TransportRequest request,
                TransportChannel channel,
                Task task
            ) throws Exception {
                FilterTransportChannel filterChannel = new FilterTransportChannel(channel) {
                    @Override
                    public void sendResponse(TransportResponse transportResponse) {
                        ExchangeResponse origResp = (ExchangeResponse) transportResponse;
                        Page page = origResp.takePage();
                        if (page != null) {
                            IntBlock block = page.getBlock(0);
                            for (int i = 0; i < block.getPositionCount(); i++) {
                                if (block.getInt(i) == disconnectOnSeqNo) {
                                    page.releaseBlocks();
                                    sendResponse(new IOException("page is too large"));
                                    return;
                                }
                            }
                        }
                        try (var newRespRef = ReleasableRef.of(new ExchangeResponse(page, origResp.finished()))) {
                            super.sendResponse(newRespRef.get());
                        }
                    }
                };
                handler.messageReceived(request, filterChannel, task);
            }
        });
        try (exchange0; exchange1; node0; node1) {
            String exchangeId = "exchange";
            Task task = new Task(1, "", "", "", null, Collections.emptyMap());
            var sourceHandler = new ExchangeSourceHandler(randomIntBetween(1, 128), threadPool.executor(ESQL_TEST_EXECUTOR));
            ExchangeSinkHandler sinkHandler = exchange1.createSinkHandler(exchangeId, randomIntBetween(1, 128));
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> remoteSinkFuture = new PlainActionFuture<>();
            sourceHandler.addRemoteSink(
                exchange0.newRemoteSink(task, exchangeId, node0, connection),
                true,
                () -> {},
                randomIntBetween(1, 5),
                remoteSinkFuture
            );
            Exception driverException = expectThrows(
                Exception.class,
                () -> runConcurrentTest(
                    maxSeqNo,
                    maxSeqNo,
                    sourceHandler::createExchangeSource,
                    () -> sinkHandler.createExchangeSink(() -> {})
                )
            );
            assertThat(driverException, instanceOf(TaskCancelledException.class));
            var sinkException = expectThrows(Exception.class, remoteSinkFuture::actionGet);
            Throwable cause = ExceptionsHelper.unwrap(sinkException, IOException.class);
            assertNotNull(cause);
            assertThat(cause.getMessage(), equalTo("page is too large"));
            PlainActionFuture<Void> sinkCompletionFuture = new PlainActionFuture<>();
            sinkHandler.addCompletionListener(sinkCompletionFuture);
            safeGet(sinkCompletionFuture);
        }
    }

    /**
     * A remote sink reserves no estimate before its first fetch, so the coordinator charges the first page while it arrives, on top of
     * the blocks it reads from it.
     */
    public void testCoordinatorChargesFirstPageWhileItArrives() throws Exception {
        TrackingCircuitBreaker coordinatorBreaker = new TrackingCircuitBreaker();
        BlockFactory dataNodeFactory = blockFactory();
        Page page = intPage(dataNodeFactory, 10_000);
        long blockBytes = page.ramBytesUsedByBlocks();
        long serializedBytes = serializedSize(page);
        try (Page ignored = fetchFirstPage(trackingBlockFactory(coordinatorBreaker), dataNodeFactory, page).actionGet()) {
            assertThat(coordinatorBreaker.peak(), greaterThanOrEqualTo(blockBytes + serializedBytes));
            assertThat(coordinatorBreaker.getUsed(), equalTo(blockBytes));
        }
        assertThat(coordinatorBreaker.getUsed(), equalTo(0L));
    }

    /**
     * After the first page, each fetch reserves an estimate of the page before it is sent, so only the bytes beyond it are charged as
     * they arrive. The second page is much larger than the first, whose size is the estimate, and arrives in several pieces.
     */
    public void testCoordinatorChargesOnlyBytesBeyondTheEstimate() throws Exception {
        TrackingCircuitBreaker coordinatorBreaker = new TrackingCircuitBreaker();
        BlockFactory dataNodeFactory = blockFactory();
        // Both pages stay below the size at which blocks move to big arrays, so their blocks are charged to the breaker too.
        Page first = intPage(dataNodeFactory, 30_000);
        Page second = intPage(dataNodeFactory, 120_000);
        long estimate = first.ramBytesUsedByBlocks();
        long secondBlockBytes = second.ramBytesUsedByBlocks();
        long secondSerializedBytes = serializedSize(second);
        List<PlainActionFuture<Page>> fetched = fetchPages(trackingBlockFactory(coordinatorBreaker), dataNodeFactory, true, first, second);
        // Rethrows a failed fetch. The pages were released as they arrived.
        for (PlainActionFuture<Page> future : fetched) {
            future.actionGet();
        }
        assertThat(fetched, hasSize(2));
        // While the second page is read, its blocks are charged, and its wire bytes, partly as the estimate reserved before the fetch.
        assertThat(coordinatorBreaker.peak(), greaterThanOrEqualTo(secondBlockBytes + secondSerializedBytes));
        // Charging every byte that arrives on top of the estimate would count the estimate twice.
        assertThat(coordinatorBreaker.peak(), lessThan(secondBlockBytes + secondSerializedBytes + estimate / 2));
        // The estimate is refunded after the response listener returns, which can be after the future completes.
        assertBusy(() -> assertThat(coordinatorBreaker.getUsed(), equalTo(0L)));
    }

    public void testCoordinatorRejectsFirstPageWhileItArrives() throws Exception {
        TrackingCircuitBreaker coordinatorBreaker = new TrackingCircuitBreaker(ByteSizeValue.ofKb(1).getBytes());
        BlockFactory dataNodeFactory = blockFactory();
        Page page = intPage(dataNodeFactory, 10_000);
        PlainActionFuture<Page> fetched = fetchFirstPage(trackingBlockFactory(coordinatorBreaker), dataNodeFactory, page);
        Exception e = expectThrows(Exception.class, fetched::actionGet);
        CircuitBreakingException trip = (CircuitBreakingException) ExceptionsHelper.unwrap(e, CircuitBreakingException.class);
        assertNotNull(e.toString(), trip);
        assertThat(trip.getMessage(), containsString("fetch page"));
        assertThat(coordinatorBreaker.getUsed(), equalTo(0L));
    }

    /**
     * The data node charges the page it sends as it serializes it, through the channel, to the breaker of its blocks, which is the
     * breaker of its query. A page that does not fit is rejected there.
     */
    public void testDataNodeChargesPageWhileSendingIt() throws Exception {
        Page sized = intPage(blockFactory(), 10_000);
        long blockBytes = sized.ramBytesUsedByBlocks();
        long serializedBytes = serializedSize(sized);
        sized.releaseBlocks();
        // Room for the blocks, but not for the serialized page on top of them.
        long queryLimit = blockBytes + serializedBytes / 2;
        TrackingCircuitBreaker queryBreaker = new TrackingCircuitBreaker(queryLimit);
        Page page = intPage(trackingBlockFactory(queryBreaker), 10_000);
        TrackingCircuitBreaker dataNodeBreaker = new TrackingCircuitBreaker();
        PlainActionFuture<Page> fetched = fetchFirstPage(blockFactory(), trackingBlockFactory(dataNodeBreaker), page);
        Exception e = expectThrows(Exception.class, fetched::actionGet);
        CircuitBreakingException trip = (CircuitBreakingException) ExceptionsHelper.unwrap(e, CircuitBreakingException.class);
        assertNotNull(e.toString(), trip);
        assertThat(trip.getMessage(), containsString("RecyclerBytesStreamOutput"));
        assertThat(trip.getByteLimit(), equalTo(queryLimit));
        assertBusy(() -> assertThat(queryBreaker.getUsed(), equalTo(0L)));
        assertBusy(() -> assertThat(dataNodeBreaker.getUsed(), equalTo(0L)));
    }

    /**
     * A remote sink created with the block factory of a query charges the page to it while it arrives and reads it, and nothing to the
     * factory of the exchange service.
     */
    public void testRemoteSinkChargesItsOwnFactory() throws Exception {
        TrackingCircuitBreaker coordinatorBreaker = new TrackingCircuitBreaker();
        TrackingCircuitBreaker queryBreaker = new TrackingCircuitBreaker();
        BlockFactory dataNodeFactory = blockFactory();
        Page page = intPage(dataNodeFactory, 10_000);
        long blockBytes = page.ramBytesUsedByBlocks();
        long serializedBytes = serializedSize(page);
        BlockFactory coordinatorFactory = trackingBlockFactory(coordinatorBreaker);
        BlockFactory queryFactory = trackingBlockFactory(queryBreaker);
        try (Page ignored = fetchPages(coordinatorFactory, queryFactory, dataNodeFactory, false, page).getFirst().actionGet()) {
            assertThat(queryBreaker.peak(), greaterThanOrEqualTo(blockBytes + serializedBytes));
            assertThat(queryBreaker.getUsed(), equalTo(blockBytes));
        }
        assertThat(queryBreaker.getUsed(), equalTo(0L));
        assertThat(coordinatorBreaker.peak(), equalTo(0L));
        assertThat(coordinatorBreaker.getUsed(), equalTo(0L));
    }

    /**
     * Starts a coordinator and a data node, adds {@code page} to a sink on the data node and fetches it from the coordinator.
     */
    private PlainActionFuture<Page> fetchFirstPage(BlockFactory coordinatorFactory, BlockFactory dataNodeFactory, Page page)
        throws Exception {
        return fetchPages(coordinatorFactory, dataNodeFactory, false, page).getFirst();
    }

    private List<PlainActionFuture<Page>> fetchPages(
        BlockFactory coordinatorFactory,
        BlockFactory dataNodeFactory,
        boolean releaseEach,
        Page... pages
    ) throws Exception {
        return fetchPages(coordinatorFactory, coordinatorFactory, dataNodeFactory, releaseEach, pages);
    }

    /**
     * Starts a coordinator and a data node, adds {@code pages} to a sink on the data node and fetches them one after another from the
     * coordinator through a remote sink that reads them with {@code remoteSinkFactory}. If {@code releaseEach}, each page is released as
     * soon as it arrives.
     */
    private List<PlainActionFuture<Page>> fetchPages(
        BlockFactory coordinatorFactory,
        BlockFactory remoteSinkFactory,
        BlockFactory dataNodeFactory,
        boolean releaseEach,
        Page... pages
    ) throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, coordinatorFactory);
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, dataNodeFactory);
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        List<PlainActionFuture<Page>> fetched = new ArrayList<>();
        try (exchange0; exchange1; node0; node1) {
            String exchangeId = "exchange";
            ExchangeSinkHandler sinkHandler = exchange1.createSinkHandler(exchangeId, pages.length);
            ExchangeSink sink = sinkHandler.createExchangeSink(() -> {});
            for (Page page : pages) {
                sink.addPage(page);
            }
            Task task = new Task(1, "", "", "", null, Collections.emptyMap());
            RemoteSink remoteSink = exchange0.newRemoteSink(
                task,
                exchangeId,
                node0,
                node0.getConnection(node1.getLocalNode()),
                remoteSinkFactory
            );
            for (Page ignored : pages) {
                PlainActionFuture<Page> future = new PlainActionFuture<>();
                fetched.add(future);
                // The response is released once the listener returns, so take its page as the exchange source does.
                remoteSink.fetchPageAsync(false, future.map(response -> {
                    Page page = response.takePage();
                    if (releaseEach && page != null) {
                        page.releaseBlocks();
                    }
                    return page;
                }));
                try {
                    future.get(30, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    // The fetch failed, which the caller checks on the future. Stop fetching further pages.
                    break;
                }
            }
            sink.finish();
            exchange1.finishSinkHandler(exchangeId, null);
        }
        return fetched;
    }

    private static Page intPage(BlockFactory blockFactory, int positions) {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(positions)) {
            for (int i = 0; i < positions; i++) {
                builder.appendInt(i);
            }
            return new Page(builder.build());
        }
    }

    private static long serializedSize(Page page) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            page.writeTo(out);
            return out.size();
        }
    }

    private static BlockFactory trackingBlockFactory(CircuitBreaker breaker) {
        return BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    }

    public void testNoCyclicException() throws Exception {
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        try (EsqlRefCountingListener refs = new EsqlRefCountingListener(future)) {
            var exchangeSourceHandler = new ExchangeSourceHandler(between(10, 100), threadPool.generic());
            int numSinks = between(5, 10);
            for (int i = 0; i < numSinks; i++) {
                RemoteSink remoteSink = (allSourcesFinished, listener) -> threadPool.schedule(
                    () -> listener.onFailure(new IOException("simulated")),
                    TimeValue.timeValueMillis(1),
                    threadPool.generic()
                );
                exchangeSourceHandler.addRemoteSink(remoteSink, randomBoolean(), () -> {}, between(1, 3), refs.acquire());
            }
        }
        Exception err = expectThrows(Exception.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(ExceptionsHelper.unwrap(err, IOException.class).getMessage(), equalTo("simulated"));
        try (BytesStreamOutput output = new BytesStreamOutput()) {
            // ensure no cyclic exception
            ElasticsearchException.writeException(err, output);
        }
    }

    public void testLocalExchangeConcurrentRuns() {
        LocalExchange localExchange = new LocalExchange(between(1, 100));
        final int maxInputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
        final int maxOutputSeqNo = rarely() ? -1 : randomIntBetween(0, 50_000);
        Set<Integer> actualSeqNos = runConcurrentTest(
            maxInputSeqNo,
            maxOutputSeqNo,
            localExchange::exchangeSource,
            () -> localExchange.exchangeSink(() -> {})
        );
        var expectedSeqNos = IntStream.range(0, Math.min(maxInputSeqNo, maxOutputSeqNo)).boxed().collect(Collectors.toSet());
        assertThat(actualSeqNos, hasSize(expectedSeqNos.size()));
        assertThat(actualSeqNos, equalTo(expectedSeqNos));
    }

    /**
     * A {@code sourcesFinished} fetch is the coordinator closing the exchange. The sink must leave
     * {@link ExchangeService#isEmpty()} immediately, a completion listener that also finishes the sink must still
     * run, and the next compute lookup must observe the close instead of a missing exchange. A second close is a
     * finished response.
     */
    public void testSourcesFinishedUnregistersSink() {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        try (exchange0; exchange1; node0; node1) {
            String exchangeId = "exchange-" + randomAlphaOfLength(8);
            Task task = new Task(1, "", "", "", null, Collections.emptyMap());
            ExchangeSinkHandler created = exchange1.createSinkHandler(exchangeId, randomExchangeBuffer());
            AtomicBoolean completionRan = new AtomicBoolean();
            created.addCompletionListener(ActionListener.running(() -> {
                completionRan.set(true);
                exchange1.finishSinkHandler(exchangeId, null);
            }));
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> closed = new PlainActionFuture<>();
            exchange0.newRemoteSink(task, exchangeId, node0, connection).close(closed);
            closed.actionGet(10, TimeUnit.SECONDS);
            assertTrue(completionRan.get());
            assertTrue(exchange1.isEmpty());
            // The marker stays until it expires, so a retried compute request also sees the close.
            assertNull(exchange1.getSinkHandlerIfOpen(exchangeId));
            assertNull(exchange1.getSinkHandlerIfOpen(exchangeId));

            PlainActionFuture<Void> closedAgain = new PlainActionFuture<>();
            exchange0.newRemoteSink(task, exchangeId, node0, connection).close(closedAgain);
            closedAgain.actionGet(10, TimeUnit.SECONDS);
            assertTrue(exchange1.isEmpty());

            // No completion listener: the transport handler itself must drop the sink after sourcesFinished.
            String bareId = "exchange-bare-" + randomAlphaOfLength(8);
            exchange1.createSinkHandler(bareId, randomExchangeBuffer());
            PlainActionFuture<Void> bareClosed = new PlainActionFuture<>();
            exchange0.newRemoteSink(task, bareId, node0, connection).close(bareClosed);
            bareClosed.actionGet(10, TimeUnit.SECONDS);
            assertTrue("sink with no completion listener must be unregistered", exchange1.isEmpty());
            assertNull(exchange1.getSinkHandlerIfOpen(bareId));
        }
    }

    /**
     * The coordinator opens the sink on the target before it sends the compute request, and starts fetching from it. When the
     * query fails before the target registered the compute request, the ban that cancels the query refuses that request, so no
     * compute on the target removes the sink. The ban also cancels the fetch waiting on the sink, which answers it as finished,
     * and a finished remote sink sends no close. The cancelled fetch must unregister the sink, or it stays on the target until
     * the inactive-sinks reaper removes it minutes later. The same holds when only the fetch is cancelled, as
     * {@code _tasks/_cancel} does with a task it matches, and then the query still runs: a compute request that looks the sink
     * up afterwards must fail as cancelled rather than complete empty and drop the node's rows.
     */
    public void testCancelledFetchUnregistersSinkWithoutCompute() throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        try (exchange0; exchange1; node0; node1) {
            AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
            AtomicInteger closesReceived = new AtomicInteger();
            node1.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                if (((ExchangeRequest) request).sourcesFinished()) {
                    closesReceived.incrementAndGet();
                }
                handler.messageReceived(request, channel, task);
            });
            String exchangeId = "exchange-" + randomAlphaOfLength(8);
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> opened = new PlainActionFuture<>();
            ExchangeService.openExchange(
                node0,
                connection,
                exchangeId,
                randomExchangeBuffer(),
                threadPool.executor(ESQL_TEST_EXECUTOR),
                opened
            );
            opened.actionGet(10, TimeUnit.SECONDS);
            assertFalse(exchange1.isEmpty());

            CancellableTask queryTask = registerQueryTask(node0);
            try {
                RemoteSink remoteSink = exchange0.newRemoteSink(queryTask, exchangeId, node0, connection);
                PlainActionFuture<Boolean> fetchedFinished = new PlainActionFuture<>();
                remoteSink.fetchPageAsync(false, fetchedFinished.map(ExchangeResponse::finished));
                ExchangeSinkHandler sink = exchange1.getSinkHandler(exchangeId);
                assertBusy(() -> assertTrue("the fetch must wait on the sink", sink.hasListeners()));

                boolean cancelQuery = randomBoolean();
                PlainActionFuture<Void> cancelled = new PlainActionFuture<>();
                if (cancelQuery) {
                    node0.getTaskManager().cancelTaskAndDescendants(queryTask, "query failed", false, cancelled);
                } else {
                    CancellableTask fetchTask = node1.getTaskManager()
                        .getCancellableTasks()
                        .values()
                        .stream()
                        .filter(t -> t.getAction().equals(ExchangeService.EXCHANGE_ACTION_NAME))
                        .findFirst()
                        .orElseThrow();
                    node1.getTaskManager().cancelTaskAndDescendants(fetchTask, "cancelled by user", false, cancelled);
                }
                cancelled.actionGet(10, TimeUnit.SECONDS);
                assertTrue("the cancelled fetch is answered as finished", fetchedFinished.actionGet(10, TimeUnit.SECONDS));
                assertThat(queryTask.isCancelled(), equalTo(cancelQuery));

                // A close after the fetch was answered as finished, such as finishRemoteSinkIfNotSent sends, reaches nothing.
                PlainActionFuture<Void> closed = new PlainActionFuture<>();
                remoteSink.close(closed);
                closed.actionGet(10, TimeUnit.SECONDS);
                assertThat(closesReceived.get(), equalTo(0));
                assertBusy(() -> assertTrue("the sink must not outlive the cancelled fetch", exchange1.isEmpty()));
                // A compute request that looks the sink up only now fails as cancelled: not with a missing exchange, which
                // would replace the query's own error, and not empty, which would drop the node's rows.
                expectThrows(TaskCancelledException.class, () -> exchange1.getSinkHandlerIfOpen(exchangeId));
            } finally {
                node0.getTaskManager().unregister(queryTask);
            }
        }
    }

    /** The lookup finds the sink still registered, as before the cancel unregisters it. */
    public void testCancelledFetchMarksRegisteredSinkBeforeCompletionListeners() throws Exception {
        assertCancelledFetchMarksSinkBeforeCompletionListeners(false);
    }

    /** The lookup finds the sink already gone, as after an owner's completion listener unregistered it. */
    public void testCancelledFetchMarksUnregisteredSinkBeforeCompletionListeners() throws Exception {
        assertCancelledFetchMarksSinkBeforeCompletionListeners(true);
    }

    /**
     * A compute request can look the sink up on another thread while a cancelled fetch fails and unregisters it. From the
     * moment the cancel starts, that lookup must fail as cancelled: claiming the failed sink would keep it for a compute that
     * may answer empty, and a missing exchange would replace the query's own error. A completion listener stands in for the
     * lookup, since {@code onFailure} runs it in the middle of the cancel, before or after an owner's listener unregistered
     * the sink.
     *
     * @param unregisteredFirst whether the listener unregisters the sink before the lookup, as an owner's listener does
     */
    private void assertCancelledFetchMarksSinkBeforeCompletionListeners(boolean unregisteredFirst) throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        try (exchange0; exchange1; node0; node1) {
            AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
            String exchangeId = "exchange-" + randomAlphaOfLength(8);
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> opened = new PlainActionFuture<>();
            ExchangeService.openExchange(
                node0,
                connection,
                exchangeId,
                randomExchangeBuffer(),
                threadPool.executor(ESQL_TEST_EXECUTOR),
                opened
            );
            opened.actionGet(10, TimeUnit.SECONDS);
            ExchangeSinkHandler sink = exchange1.getSinkHandler(exchangeId);
            PlainActionFuture<Exception> lookupFromListener = new PlainActionFuture<>();
            sink.addCompletionListener(ActionListener.running(() -> {
                if (unregisteredFirst) {
                    exchange1.finishSinkHandler(exchangeId, null);
                }
                try {
                    ExchangeSinkHandler found = exchange1.getSinkHandlerIfOpen(exchangeId);
                    lookupFromListener.onFailure(new IllegalStateException("expected the lookup to fail, got " + found));
                } catch (Exception e) {
                    lookupFromListener.onResponse(e);
                }
            }));

            CancellableTask queryTask = registerQueryTask(node0);
            try {
                RemoteSink remoteSink = exchange0.newRemoteSink(queryTask, exchangeId, node0, connection);
                PlainActionFuture<Boolean> fetchedFinished = new PlainActionFuture<>();
                remoteSink.fetchPageAsync(false, fetchedFinished.map(ExchangeResponse::finished));
                assertBusy(() -> assertTrue("the fetch must wait on the sink", sink.hasListeners()));

                PlainActionFuture<Void> cancelled = new PlainActionFuture<>();
                node0.getTaskManager().cancelTaskAndDescendants(queryTask, "query failed", false, cancelled);
                cancelled.actionGet(10, TimeUnit.SECONDS);
                assertTrue("the cancelled fetch is answered as finished", fetchedFinished.actionGet(10, TimeUnit.SECONDS));
                assertThat(lookupFromListener.actionGet(10, TimeUnit.SECONDS), instanceOf(TaskCancelledException.class));
                assertBusy(() -> assertTrue("the lookup must not keep the cancelled sink registered", exchange1.isEmpty()));
            } finally {
                node0.getTaskManager().unregister(queryTask);
            }
        }
    }

    /**
     * A close sets its marker before it finishes the sink, and the sink stays registered until whichever thread completes it
     * runs the close's removal, which can be after the close was answered. A compute request that looks the sink up in that
     * window must see the close and complete empty rather than claim the finished sink. A completion listener added before
     * the close stands in for the lookup, since it runs after the marker and before the close's removal.
     */
    public void testSourcesFinishedWinsOverStillRegisteredSink() {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        try (exchange0; exchange1; node0; node1) {
            AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
            String exchangeId = "exchange-" + randomAlphaOfLength(8);
            ExchangeSinkHandler sink = exchange1.createSinkHandler(exchangeId, randomExchangeBuffer());
            AtomicBoolean registeredDuringLookup = new AtomicBoolean();
            PlainActionFuture<ExchangeSinkHandler> lookupFromListener = new PlainActionFuture<>();
            sink.addCompletionListener(ActionListener.running(() -> {
                registeredDuringLookup.set(exchange1.isEmpty() == false);
                ActionListener.completeWith(lookupFromListener, () -> exchange1.getSinkHandlerIfOpen(exchangeId));
            }));

            Task task = new Task(1, "", "", "", null, Collections.emptyMap());
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> closed = new PlainActionFuture<>();
            exchange0.newRemoteSink(task, exchangeId, node0, connection).close(closed);
            closed.actionGet(10, TimeUnit.SECONDS);
            assertTrue("the lookup must run while the sink is still registered", registeredDuringLookup.get());
            assertNull("the lookup must see the close, not claim the sink", lookupFromListener.actionGet(10, TimeUnit.SECONDS));
            assertTrue("the close unregisters the sink the lookup left unclaimed", exchange1.isEmpty());
        }
    }

    /**
     * A cancelled fetch, and a close that arrives after it, must leave a sink that something on the node owns to its owner:
     * a batch exchange, which keeps pages that carry batch metadata after its sink is finished and discards them with its
     * own {@link ExchangeService#finishSinkHandler} on the failed completion, or a compute that took the sink the
     * coordinator opened.
     */
    public void testCancelledFetchLeavesOwnedSinkToItsOwner() throws Exception {
        BlockFactory blockFactory = blockFactory();
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory);
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory);
        exchange1.registerTransportHandler(node1);
        try (exchange0; exchange1; node0; node1) {
            AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
            String exchangeId = "exchange-" + randomAlphaOfLength(8);
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            final boolean batchExchange = randomBoolean();
            final ExchangeSinkHandler sinkHandler;
            if (batchExchange) {
                // As BidirectionalBatchExchangeServer#initialize does.
                sinkHandler = exchange1.getOrCreateSinkHandler(exchangeId, randomExchangeBuffer());
            } else {
                // As a compute request does with the sink the coordinator opened.
                PlainActionFuture<Void> opened = new PlainActionFuture<>();
                ExchangeService.openExchange(
                    node0,
                    connection,
                    exchangeId,
                    randomExchangeBuffer(),
                    threadPool.executor(ESQL_TEST_EXECUTOR),
                    opened
                );
                opened.actionGet(10, TimeUnit.SECONDS);
                sinkHandler = exchange1.getSinkHandlerIfOpen(exchangeId);
            }
            ExchangeSink sink = sinkHandler.createExchangeSink(() -> {});
            CancellableTask queryTask = registerQueryTask(node0);
            try {
                PlainActionFuture<Boolean> fetchedFinished = new PlainActionFuture<>();
                exchange0.newRemoteSink(queryTask, exchangeId, node0, connection)
                    .fetchPageAsync(false, fetchedFinished.map(ExchangeResponse::finished));
                assertBusy(() -> assertTrue(sinkHandler.hasListeners()));
                PlainActionFuture<Void> cancelled = new PlainActionFuture<>();
                node0.getTaskManager().cancelTaskAndDescendants(queryTask, "query failed", false, cancelled);
                cancelled.actionGet(10, TimeUnit.SECONDS);
                assertTrue(fetchedFinished.actionGet(10, TimeUnit.SECONDS));
                assertFalse("the owner unregisters its sink", exchange1.isEmpty());
                // A close that was already on its way, such as finishRemoteSinkIfNotSent sends, finds the sink failed.
                PlainActionFuture<Void> closed = new PlainActionFuture<>();
                exchange0.newRemoteSink(queryTask, exchangeId, node0, connection).close(closed);
                closed.actionGet(10, TimeUnit.SECONDS);
                assertFalse("the close leaves a failed sink to its owner", exchange1.isEmpty());

                if (batchExchange) {
                    // PageToBatchPageOperator#flushBatch writes without checking needsInput; the finished buffer keeps batch pages.
                    IntBlock block = blockFactory.newConstantIntBlockWith(1, 1);
                    sink.addPage(new Page(new BatchMetadata(1, 0, true), block));
                    assertFalse(block.isReleased());
                    // As BidirectionalBatchExchangeServer#close does.
                    sinkHandler.addCompletionListener(
                        ActionListener.wrap(
                            v -> exchange1.finishSinkHandler(exchangeId, null),
                            e -> exchange1.finishSinkHandler(exchangeId, e)
                        )
                    );
                    sink.finish();
                    assertTrue("batch page written after the cancel must be released by the owner's cleanup", block.isReleased());
                } else {
                    // As a compute does once its drivers are done.
                    sinkHandler.addCompletionListener(ActionListener.running(() -> exchange1.finishSinkHandler(exchangeId, null)));
                    sink.finish();
                }
                assertTrue(exchange1.isEmpty());
            } finally {
                node0.getTaskManager().unregister(queryTask);
            }
        }
    }

    /** The task of a query on the coordinator, which a failing query cancels together with its children. */
    private static CancellableTask registerQueryTask(TransportService transportService) {
        return (CancellableTask) transportService.getTaskManager().register("transport", "esql_query", new TaskAwareRequest() {
            @Override
            public void setParentTask(TaskId taskId) {}

            @Override
            public void setRequestId(long requestId) {}

            @Override
            public TaskId getParentTask() {
                return TaskId.EMPTY_TASK_ID;
            }

            @Override
            public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                return new CancellableTask(id, type, action, "", parentTaskId, headers);
            }
        });
    }

    /**
     * A coordinator that gives up on an exchange it opened removes the sink on the target, so the sink does not stay until the
     * inactive-sink reaper.
     */
    public void testFinishUnusedRemoteSink() throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(farReaperSettings(), threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        try (exchange0; exchange1; node0; node1) {
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> opened = new PlainActionFuture<>();
            ExchangeService.openExchange(node0, connection, "unused", randomExchangeBuffer(), threadPool.generic(), opened);
            opened.actionGet(10, TimeUnit.SECONDS);
            assertThat(exchange1.sinkKeys(), equalTo(Set.of("unused")));

            exchange0.finishUnusedRemoteSink(node0, connection, "unused");
            // the target answers the request before it removes the sink
            assertBusy(() -> assertTrue(exchange1.isEmpty()));
        }
    }

    /**
     * Closing a remote sink whose task is cancelled still reaches the target and removes the sink there, even though the target
     * holds a ban on that task. The close ({@code sourcesFinished=true}) masks its parent task, so neither the coordinator's
     * refusal of new child connections nor the target's ban applies to it. The close is reached either directly or through a fetch
     * that fails because the task is cancelled.
     */
    public void testCloseUnderCancelledParentReachesTarget() throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(farReaperSettings(), threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        // A fetch for "holder" is held on the target and never answered until the end, so the target keeps the ban on the parent task
        // for the rest of the test: the ban is lifted once no child request of the task is outstanding.
        PlainActionFuture<TransportChannel> heldFetch = new PlainActionFuture<>();
        node1.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            if (request instanceof ExchangeRequest r && r.exchangeId().equals("holder") && r.sourcesFinished() == false) {
                heldFetch.onResponse(channel);
            } else {
                handler.messageReceived(request, channel, task);
            }
        });
        try (exchange0; exchange1; node0; node1) {
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            for (String exchangeId : List.of("holder", "closed")) {
                PlainActionFuture<Void> opened = new PlainActionFuture<>();
                ExchangeService.openExchange(node0, connection, exchangeId, randomExchangeBuffer(), threadPool.generic(), opened);
                opened.actionGet(10, TimeUnit.SECONDS);
            }
            CancellableTask parent = (CancellableTask) node0.getTaskManager().register("transport", "test", new CancellableTestRequest());
            try {
                RemoteSink holder = exchange0.newRemoteSink(parent, "holder", node0, connection);
                PlainActionFuture<ExchangeResponse> holderFetch = new PlainActionFuture<>();
                holder.fetchPageAsync(false, holderFetch);
                TransportChannel holderChannel = heldFetch.get(10, TimeUnit.SECONDS);
                try {
                    node0.getTaskManager().cancelTaskAndDescendants(parent, "test", false, ActionListener.noop());
                    TaskId parentId = new TaskId(node0.getLocalNode().getId(), parent.getId());
                    assertBusy(() -> assertTrue(node1.getTaskManager().getBannedTaskIds().contains(parentId)));
                    assertTrue(parent.isCancelled());
                    assertThat(exchange1.sinkKeys(), equalTo(Set.of("holder", "closed")));

                    RemoteSink closed = exchange0.newRemoteSink(parent, "closed", node0, connection);
                    if (randomBoolean()) {
                        PlainActionFuture<Void> closeDone = new PlainActionFuture<>();
                        closed.close(closeDone);
                        closeDone.actionGet(10, TimeUnit.SECONDS);
                    } else {
                        // The fetch is a child request of the cancelled task, so the coordinator refuses to send it and closes the sink.
                        PlainActionFuture<ExchangeResponse> fetch = new PlainActionFuture<>();
                        closed.fetchPageAsync(false, fetch);
                        Exception e = expectThrows(ExecutionException.class, () -> fetch.get(10, TimeUnit.SECONDS));
                        assertNotNull(ExceptionsHelper.unwrap(e, TaskCancelledException.class));
                    }
                    // The target answers the close before it removes the sink, so the coordinator can be done first.
                    assertBusy(() -> assertThat(exchange1.sinkKeys(), equalTo(Set.of("holder"))));
                    // "holder" is answered only below, so a ban that is still there once the sink is gone was there when the close
                    // arrived.
                    assertTrue(
                        "the ban must still be in place when the close arrives",
                        node1.getTaskManager().getBannedTaskIds().contains(parentId)
                    );
                } finally {
                    // Also after a failed assertion: the target only unregisters the task of the held fetch once it is answered.
                    holderChannel.sendResponse(new TaskCancelledException("test"));
                }
                expectThrows(ExecutionException.class, () -> holderFetch.get(10, TimeUnit.SECONDS));
                finishSink(exchange1, "holder");
                assertTrue(exchange1.isEmpty());
            } finally {
                node0.getTaskManager().unregister(parent);
            }
        }
    }

    /**
     * A fetch that is cancelled while it waits for a page removes the sink it aborts. The coordinator is told that the sink finished
     * and sends nothing more for it, and with the task banned no compute request may come to claim the sink, so nothing else would
     * remove it before the inactive-sink reaper.
     */
    public void testCancelledFetchRemovesSink() throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(farReaperSettings(), threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        AtomicBoolean sourcesFinishedSent = new AtomicBoolean();
        node1.addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
            if (request instanceof ExchangeRequest r && r.sourcesFinished()) {
                sourcesFinishedSent.set(true);
            }
            handler.messageReceived(request, channel, task);
        });
        try (exchange0; exchange1; node0; node1) {
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> opened = new PlainActionFuture<>();
            ExchangeService.openExchange(node0, connection, "parked", randomExchangeBuffer(), threadPool.generic(), opened);
            opened.actionGet(10, TimeUnit.SECONDS);

            CancellableTask parent = (CancellableTask) node0.getTaskManager().register("transport", "test", new CancellableTestRequest());
            try {
                // no page is there, so the fetch waits on the target
                PlainActionFuture<Boolean> finished = new PlainActionFuture<>();
                exchange0.newRemoteSink(parent, "parked", node0, connection)
                    .fetchPageAsync(false, finished.map(ExchangeResponse::finished));
                ExchangeSinkHandler sink = exchange1.getSinkHandler("parked");
                assertBusy(() -> assertTrue(sink.hasListeners()));
                assertFalse(finished.isDone());
                assertThat(exchange1.sinkKeys(), equalTo(Set.of("parked")));

                node0.getTaskManager().cancelTaskAndDescendants(parent, "test", false, ActionListener.noop());
                assertTrue("the cancelled fetch tells the coordinator that the sink finished", finished.get(10, TimeUnit.SECONDS));
                // the cancelled fetch answers before the sink is removed
                assertBusy(() -> assertTrue(exchange1.isEmpty()));
                assertFalse("the coordinator takes the sink as complete, and asks for nothing more", sourcesFinishedSent.get());
                // a late compute request is told of the cancellation, not that the exchange finished or was never opened
                expectThrows(TaskCancelledException.class, () -> exchange1.getSinkHandlerIfOpen("parked"));
            } finally {
                node0.getTaskManager().unregister(parent);
            }
        }
    }

    /**
     * The coordinator closes an exchange whose sink a cancelled fetch has removed already. The close is recorded although it finds no
     * sink: the coordinator has stopped reading, so a late compute request completes empty, as after any other close, and does not
     * fail with the cancellation.
     */
    public void testCloseAfterCancelledFetchIsRemembered() throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(farReaperSettings(), threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        try (exchange0; exchange1; node0; node1) {
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> opened = new PlainActionFuture<>();
            ExchangeService.openExchange(node0, connection, "parked", randomExchangeBuffer(), threadPool.generic(), opened);
            opened.actionGet(10, TimeUnit.SECONDS);

            CancellableTask parent = (CancellableTask) node0.getTaskManager().register("transport", "test", new CancellableTestRequest());
            try {
                PlainActionFuture<Boolean> finished = new PlainActionFuture<>();
                exchange0.newRemoteSink(parent, "parked", node0, connection)
                    .fetchPageAsync(false, finished.map(ExchangeResponse::finished));
                ExchangeSinkHandler sink = exchange1.getSinkHandler("parked");
                assertBusy(() -> assertTrue(sink.hasListeners()));

                node0.getTaskManager().cancelTaskAndDescendants(parent, "test", false, ActionListener.noop());
                assertTrue(finished.get(10, TimeUnit.SECONDS));
                assertBusy(() -> assertTrue(exchange1.isEmpty()));
                expectThrows(TaskCancelledException.class, () -> exchange1.getSinkHandlerIfOpen("parked"));

                // a remote sink of its own: the one that fetched takes the exchange as finished and would send no close
                PlainActionFuture<Void> closed = new PlainActionFuture<>();
                exchange0.newRemoteSink(parent, "parked", node0, connection).close(closed);
                closed.actionGet(10, TimeUnit.SECONDS);
                assertNull("the close is remembered", exchange1.getSinkHandlerIfOpen("parked"));

                // a close for an exchange that is not remembered leaves nothing behind
                PlainActionFuture<Void> closedUnknown = new PlainActionFuture<>();
                exchange0.newRemoteSink(parent, "unknown", node0, connection).close(closedUnknown);
                closedUnknown.actionGet(10, TimeUnit.SECONDS);
                expectThrows(ResourceNotFoundException.class, () -> exchange1.getSinkHandlerIfOpen("unknown"));
            } finally {
                node0.getTaskManager().unregister(parent);
            }
        }
    }

    /**
     * A cancelled fetch remembers its exchange as cancelled before it aborts the sink. The abort runs the completion listeners of the
     * sink, and the listener of a compute that claimed the sink removes it. A compute request that looks the exchange up right then
     * must be told of the cancellation, not that the exchange was never opened.
     */
    public void testCancelledFetchRemembersExchangeBeforeAbort() throws Exception {
        MockTransportService node0 = newTransportService();
        ExchangeService exchange0 = new ExchangeService(Settings.EMPTY, threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange0.registerTransportHandler(node0);
        MockTransportService node1 = newTransportService();
        ExchangeService exchange1 = new ExchangeService(farReaperSettings(), threadPool, ESQL_TEST_EXECUTOR, blockFactory());
        exchange1.registerTransportHandler(node1);
        AbstractSimpleTransportTestCase.connectToNode(node0, node1.getLocalNode());
        try (exchange0; exchange1; node0; node1) {
            Transport.Connection connection = node0.getConnection(node1.getLocalNode());
            PlainActionFuture<Void> opened = new PlainActionFuture<>();
            ExchangeService.openExchange(node0, connection, "parked", randomExchangeBuffer(), threadPool.generic(), opened);
            opened.actionGet(10, TimeUnit.SECONDS);

            CancellableTask parent = (CancellableTask) node0.getTaskManager().register("transport", "test", new CancellableTestRequest());
            try {
                PlainActionFuture<Boolean> finished = new PlainActionFuture<>();
                exchange0.newRemoteSink(parent, "parked", node0, connection)
                    .fetchPageAsync(false, finished.map(ExchangeResponse::finished));
                ExchangeSinkHandler sink = exchange1.getSinkHandler("parked");
                assertBusy(() -> assertTrue(sink.hasListeners()));

                // What the listener of a compute that claimed the sink does, followed by the lookup of a compute request that arrives
                // right after. The listener runs inside the abort, on the thread of the cancellation.
                PlainActionFuture<ExchangeSinkHandler> lookedUpInAbort = new PlainActionFuture<>();
                sink.addCompletionListener(ActionListener.running(() -> {
                    exchange1.finishSinkHandler("parked", null);
                    ActionListener.completeWith(lookedUpInAbort, () -> exchange1.getSinkHandlerIfOpen("parked"));
                }));

                node0.getTaskManager().cancelTaskAndDescendants(parent, "test", false, ActionListener.noop());
                assertTrue(finished.get(10, TimeUnit.SECONDS));
                Exception e = expectThrows(ExecutionException.class, () -> lookedUpInAbort.get(10, TimeUnit.SECONDS));
                assertThat(
                    "the exchange is remembered as cancelled once its sink is gone",
                    e.getCause(),
                    instanceOf(TaskCancelledException.class)
                );
                assertTrue(exchange1.isEmpty());
            } finally {
                node0.getTaskManager().unregister(parent);
            }
        }
    }

    /**
     * Registers a {@link CancellableTask} on the coordinator to stand in for the query's task.
     */
    private static class CancellableTestRequest extends AbstractTransportRequest {
        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            return new CancellableTask(id, type, action, "test", parentTaskId, headers);
        }
    }

    /**
     * Removes the sink as its compute would; the failure finishes a sink that no driver used.
     */
    private static void finishSink(ExchangeService exchange, String exchangeId) {
        exchange.finishSinkHandler(exchangeId, new TaskCancelledException("test"));
    }

    /**
     * An inactive-sink interval far beyond a test, so that the reaper cannot be what removes a sink.
     */
    private static Settings farReaperSettings() {
        return Settings.builder().put(ExchangeService.INACTIVE_SINKS_INTERVAL_SETTING, TimeValue.timeValueHours(1)).build();
    }

    private MockTransportService newTransportService() {
        List<NamedWriteableRegistry.Entry> namedWriteables = new ArrayList<>(ClusterModule.getNamedWriteables());
        NamedWriteableRegistry namedWriteableRegistry = new NamedWriteableRegistry(namedWriteables);
        MockTransportService service = MockTransportService.createNewService(
            Settings.EMPTY,
            MockTransportService.newMockTransport(Settings.EMPTY, TransportVersion.current(), threadPool, namedWriteableRegistry),
            VersionInformation.CURRENT,
            threadPool,
            null,
            Collections.emptySet()
        );
        service.getTaskManager().setTaskCancellationService(new TaskCancellationService(service));
        service.start();
        service.acceptIncomingRequests();
        return service;
    }

    private int randomExchangeBuffer() {
        return randomBoolean() ? randomIntBetween(1, 3) : randomIntBetween(1, 128);
    }

    private static class FilterTransportChannel implements TransportChannel {
        private final TransportChannel in;

        FilterTransportChannel(TransportChannel in) {
            this.in = in;
        }

        @Override
        public String getProfileName() {
            return in.getProfileName();
        }

        @Override
        public void sendResponse(TransportResponse response) {
            in.sendResponse(response);
        }

        @Override
        public void sendResponse(Exception exception) {
            in.sendResponse(exception);
        }
    }

    private final List<CircuitBreaker> breakers = Collections.synchronizedList(new ArrayList<>());

    private DriverContext driverContext() {
        BlockFactory blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }

    private BlockFactory blockFactory() {
        MockBigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1));
        breakers.add(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        MockBlockFactory factory = new MockBlockFactory(BlockFactory.builder(bigArrays));
        blockFactories.add(factory);
        return factory;
    }

    private final List<MockBlockFactory> blockFactories = new ArrayList<>();

    @After
    public void allMemoryReleased() {
        for (MockBlockFactory blockFactory : blockFactories) {
            blockFactory.ensureAllBlocksAreReleased();
        }
        for (CircuitBreaker breaker : breakers) {
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }
}
