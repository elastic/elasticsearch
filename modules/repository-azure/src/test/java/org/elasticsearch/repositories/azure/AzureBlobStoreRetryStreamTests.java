/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;

/**
 * An upload that is retried by the Azure SDK subscribes the same {@link Flux} again, which rewinds the one {@link java.io.InputStream} that
 * all the attempts share. The attempt that was cancelled can still have a read in flight, for instance when the write timeout fires while
 * a disk read is stuck, so these tests check that such a late read never takes bytes away from the retry.
 */
public class AzureBlobStoreRetryStreamTests extends ESTestCase {

    private static final int CHUNK_SIZE = 64;

    private ThreadPool threadPool;

    @Before
    public void createThreadPool() {
        threadPool = new TestThreadPool(
            getTestName(),
            AzureRepositoryPlugin.executorBuilder(Settings.EMPTY),
            AzureRepositoryPlugin.nettyEventLoopExecutorBuilder(Settings.EMPTY)
        );
        AzureClientProvider.installSchedulersFactory(threadPool, AzureRepositoryPlugin.REPOSITORY_THREAD_POOL_NAME);
    }

    @After
    public void terminateThreadPool() {
        Schedulers.resetFactory();
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    public void testRetryWhileTheCancelledAttemptIsInsideARead() throws Exception {
        final int bodyChunks = between(4, 16);
        final int length = bodyChunks * CHUNK_SIZE;
        // the stream continues after the body, as the stream of a multipart upload continues into the next part
        final byte[] content = randomByteArrayOfLength(length * 2);
        final BlockingStream stream = new BlockingStream(content, between(2, bodyChunks));
        final Flux<ByteBuffer> body = AzureBlobStore.convertStreamToByteBuffer(stream, length, CHUNK_SIZE);

        final RecordingSubscriber firstAttempt = new RecordingSubscriber();
        final RecordingSubscriber retry = new RecordingSubscriber();
        try {
            body.subscribe(firstAttempt);
            safeAwait(stream.readIsBlocked);
            // the write timeout cancels the body, the SDK retries and subscribes to it again while the read is still stuck
            firstAttempt.dispose();
            body.subscribe(retry);
            // the retry rewinds the stream right away unless it has to wait for the stuck read
            assertFalse("the retry rewound the stream under a read in flight", stream.rewound.await(200, TimeUnit.MILLISECONDS));
        } finally {
            stream.unblockRead.countDown();
        }
        safeAwait(retry.finished);
        assertNull(retry.failure);
        assertThat(retry.received(), equalTo(Arrays.copyOf(content, length)));
    }

    public void testTheLatestAttemptToArriveIsTheOneThatCanRead() throws Exception {
        final byte[] content = randomByteArrayOfLength(2 * CHUNK_SIZE);
        final BlockingStream delegate = new BlockingStream(content, 1);
        final AzureBlobStore.AttemptScopedStream stream = new AzureBlobStore.AttemptScopedStream(delegate);

        // a read of the first attempt is stuck, and two retries arrive one after the other and wait for it
        final long stuck = stream.startAttempt();
        final Thread stuckRead = new Thread(() -> {
            try {
                stream.read(stuck, new byte[CHUNK_SIZE], 0, CHUNK_SIZE);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
        stuckRead.start();
        safeAwait(delegate.readIsBlocked);

        final long[] retries = new long[2];
        final Thread[] threads = new Thread[2];
        for (int i = 0; i < threads.length; i++) {
            final int retry = i;
            threads[i] = new Thread(() -> {
                try {
                    retries[retry] = stream.startAttempt();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
            threads[i].start();
            assertBusy(() -> assertThat(threads[retry].getState(), equalTo(Thread.State.BLOCKED)));
        }

        delegate.unblockRead.countDown();
        stuckRead.join();
        for (Thread thread : threads) {
            thread.join();
        }

        // the lock may go to either retry first, but the one that arrived last is the one that can read, from the beginning
        final byte[] buffer = new byte[CHUNK_SIZE];
        assertThat(stream.read(retries[1], buffer, 0, CHUNK_SIZE), equalTo(CHUNK_SIZE));
        assertThat(buffer, equalTo(Arrays.copyOf(content, CHUNK_SIZE)));
        expectThrows(IllegalStateException.class, () -> stream.read(retries[0], new byte[CHUNK_SIZE], 0, CHUNK_SIZE));
    }

    public void testSupersededAttemptCannotRead() throws Exception {
        final byte[] content = randomByteArrayOfLength(between(2, 8) * CHUNK_SIZE);
        final AzureBlobStore.AttemptScopedStream stream = new AzureBlobStore.AttemptScopedStream(new ByteArrayInputStream(content));
        final byte[] buffer = new byte[CHUNK_SIZE];

        final long first = stream.startAttempt();
        assertThat(stream.read(first, buffer, 0, CHUNK_SIZE), equalTo(CHUNK_SIZE));

        final long retry = stream.startAttempt();
        expectThrows(IllegalStateException.class, () -> stream.read(first, new byte[CHUNK_SIZE], 0, CHUNK_SIZE));

        // the superseded attempt did not move the stream: the retry starts from the beginning
        assertThat(stream.read(retry, buffer, 0, CHUNK_SIZE), equalTo(CHUNK_SIZE));
        assertThat(buffer, equalTo(Arrays.copyOf(content, CHUNK_SIZE)));
    }

    /** A stream whose {@code blockedRead}-th read, counted over all the attempts, stays stuck until released, and ignores interrupts. */
    private static final class BlockingStream extends FilterInputStream {
        final CountDownLatch readIsBlocked = new CountDownLatch(1);
        final CountDownLatch unblockRead = new CountDownLatch(1);
        /** Counted down by the rewind that starts each attempt: the second one is the retry's. */
        final CountDownLatch rewound = new CountDownLatch(2);
        private final AtomicInteger reads = new AtomicInteger();
        private final int blockedRead;

        BlockingStream(byte[] content, int blockedRead) {
            super(new ByteArrayInputStream(content));
            this.blockedRead = blockedRead;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (reads.incrementAndGet() == blockedRead) {
                readIsBlocked.countDown();
                boolean interrupted = false;
                while (unblockRead.getCount() > 0) {
                    try {
                        unblockRead.await();
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(b, off, len);
        }

        @Override
        public void reset() throws IOException {
            super.reset();
            rewound.countDown();
        }
    }

    private static final class RecordingSubscriber extends BaseSubscriber<ByteBuffer> {
        final CountDownLatch finished = new CountDownLatch(1);
        private final ByteArrayOutputStream received = new ByteArrayOutputStream();
        volatile Throwable failure;

        @Override
        protected void hookOnNext(ByteBuffer value) {
            final byte[] bytes = new byte[value.remaining()];
            value.get(bytes);
            received.writeBytes(bytes);
        }

        @Override
        protected void hookOnComplete() {
            finished.countDown();
        }

        @Override
        protected void hookOnError(Throwable throwable) {
            failure = throwable;
            finished.countDown();
        }

        byte[] received() {
            return received.toByteArray();
        }
    }
}
