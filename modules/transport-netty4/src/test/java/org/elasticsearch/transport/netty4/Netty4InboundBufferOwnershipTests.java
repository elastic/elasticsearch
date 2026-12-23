/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport.netty4;

import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.InboundAggregator;
import org.elasticsearch.transport.InboundDecoder;
import org.elasticsearch.transport.InboundPipeline;
import org.elasticsearch.transport.StatsTracker;
import org.elasticsearch.transport.TcpTransport;
import org.elasticsearch.transport.TransportResponseHandler;
import org.junit.After;
import org.junit.Before;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;

/**
 * Checks that {@link Netty4MessageInboundHandler} releases a received buffer even when it fails before the buffer has been handed to the
 * {@link InboundPipeline}. The handler starts by asserting that it runs on a transport thread with a default thread context, and those
 * assertions run before anything owns the buffer, so a failed assertion leaves the buffer unreleased.
 */
public class Netty4InboundBufferOwnershipTests extends ESTestCase {

    /** An empty transport message (a ping), which the inbound pipeline consumes and releases completely. */
    private static final byte[] PING = new byte[] { 'E', 'S', 0, 0, 0, 0 };

    private ThreadPool threadPool;
    private Netty4Transport transport;

    @Before
    public void createTransport() {
        threadPool = new TestThreadPool(getTestName());
        transport = new Netty4Transport(
            Settings.EMPTY,
            TransportVersion.current(),
            threadPool,
            new NetworkService(List.of()),
            PageCacheRecycler.NON_RECYCLING_INSTANCE,
            new NamedWriteableRegistry(List.of()),
            new NoneCircuitBreakerService(),
            new SharedGroupFactory(Settings.EMPTY)
        );
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    /** Control: with a default thread context the pipeline consumes the ping and the buffer is released. */
    public void testBufferIsReleasedWithDefaultThreadContext() throws Exception {
        assertThat("buffer was not released", receivePing(false), equalTo(0));
    }

    /**
     * The same ping on a thread whose context still holds a request header, which makes the handler's first assertion fail. The buffer must
     * still be released, otherwise it is only found much later when Netty's leak detector reports it.
     */
    public void testBufferIsReleasedWhenAssertionFails() throws Exception {
        assertThat("buffer was leaked when the handler's assertion failed", receivePing(true), equalTo(0));
    }

    /** Returns the reference count of the received buffer after the handler has seen it. */
    private int receivePing(boolean dirtyThreadContext) throws Exception {
        final var refCount = new AtomicReference<Integer>();
        final var failure = new AtomicReference<Throwable>();
        // the handler only accepts reads on a transport thread, so the read has to happen on a thread with a transport thread name
        final Thread thread = new Thread(() -> {
            try {
                if (dirtyThreadContext) {
                    threadPool.getThreadContext().putHeader("leak-test-header", "left over from an earlier task");
                }
                refCount.set(readPing());
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "elasticsearch[test][" + TcpTransport.TRANSPORT_WORKER_THREAD_NAME_PREFIX + "][T#1]");
        thread.start();
        thread.join();
        if (failure.get() != null) {
            throw new AssertionError("unexpected failure", failure.get());
        }
        return refCount.get();
    }

    private int readPing() {
        final EmbeddedChannel channel = new EmbeddedChannel();
        channel.config().setAllocator(NettyAllocator.getAllocator());
        channel.attr(Netty4Transport.CHANNEL_KEY).set(new Netty4TcpChannel(channel, true, "default", false, channel.newSucceededFuture()));
        final InboundPipeline pipeline = new InboundPipeline(
            new StatsTracker(),
            () -> 0L,
            new InboundDecoder(Netty4Utils.createRecycler(Settings.EMPTY)),
            new InboundAggregator(
                () -> new NoopCircuitBreaker("test"),
                name -> null,
                id -> TransportResponseHandler.empty(TransportResponseHandler.TRANSPORT_WORKER, ActionListener.noop()),
                true
            ),
            (c, message) -> message.close()
        );
        channel.pipeline()
            .addLast(new Netty4MessageInboundHandler(transport, pipeline, new ThreadWatchdog().getActivityTrackerForCurrentThread()));

        final ByteBuf buffer = NettyAllocator.getAllocator().heapBuffer(PING.length);
        buffer.writeBytes(PING);
        try {
            channel.writeInbound(buffer);
        } catch (RuntimeException e) {
            // exceptions that the handler lets escape are recorded by the channel and are not what this test is about
        }
        final int refCount = buffer.refCnt();
        // do not leave an unreleased buffer behind for Netty's leak detector to report in a later test
        if (refCount > 0) {
            buffer.release(refCount);
        }
        channel.finishAndReleaseAll();
        return refCount;
    }
}
