/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsString;

/**
 * The Azure SDK subscribes to an upload body once for each attempt, and may cancel an attempt part way through. These tests check that
 * the CRC-64 we compare with Azure's always covers the bytes of the latest attempt.
 */
public class AzureUploadBodyTests extends ESTestCase {

    private static final int BUFFER_SIZE = ByteSizeUnit.KB.toIntBytes(64);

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

    public void testCancelledAttemptThenFullAttempt() throws IOException {
        final byte[] data = randomByteArrayOfLength(between(BUFFER_SIZE + 1, 4 * BUFFER_SIZE));
        final AzureBlobStore.UploadBody body = randomBody(data);
        // an attempt that sends one buffer and is then cancelled, as when the SDK times out
        assertEquals(BUFFER_SIZE, body.flux().take(1).blockLast().remaining());
        assertArrayEquals(data, readAll(body.flux()));
        assertEquals(Crc64.update(0L, data, 0, data.length), (long) body.crcOfRead().get());
    }

    public void testFullAttemptThenCancelledAttempt() {
        final byte[] data = randomByteArrayOfLength(between(BUFFER_SIZE + 1, 4 * BUFFER_SIZE));
        final AzureBlobStore.UploadBody body = randomBody(data);
        assertArrayEquals(data, readAll(body.flux()));
        body.flux().take(1).blockLast();
        // the full attempt no longer counts, so the check must not pass with its CRC-64
        assertThat(expectThrows(IOException.class, () -> body.crcOfRead().get()).getMessage(), containsString("expected " + data.length));
    }

    public void testProviderBodyOverOneHundredMegabytes() throws IOException {
        // the one block of an atomic write can be as large as max_single_part_upload_size, which is 256 MB by default
        final long length = ByteSizeUnit.MB.toBytes(100) + between(1, BUFFER_SIZE);
        final byte[] pattern = randomByteArrayOfLength(between(1, BUFFER_SIZE));
        final AzureBlobStore.UploadBody body = AzureBlobStore.providerBody(
            "blob",
            (offset, len) -> repeating(pattern, offset, len),
            0L,
            length,
            0
        );
        final long[] crcAndLength = body.flux().reduce(new long[2], (sum, buffer) -> {
            sum[0] = Crc64.update(sum[0], buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
            sum[1] += buffer.remaining();
            return sum;
        }).block();
        assertEquals(length, crcAndLength[1]);
        assertEquals(crcAndLength[0], (long) body.crcOfRead().get());
    }

    /** A stream of {@code length} bytes, starting at {@code offset} in an endless repeat of {@code pattern}, without holding them all. */
    private static InputStream repeating(byte[] pattern, long offset, long length) {
        return new InputStream() {
            private long position = offset;
            private final long end = offset + length;

            @Override
            public int read() {
                return position < end ? pattern[(int) (position++ % pattern.length)] & 0xff : -1;
            }

            @Override
            public int read(byte[] bytes, int off, int len) {
                if (position >= end) {
                    return -1;
                }
                final int count = (int) Math.min(len, end - position);
                for (int i = 0; i < count; i++) {
                    bytes[off + i] = pattern[(int) (position++ % pattern.length)];
                }
                return count;
            }
        };
    }

    private static AzureBlobStore.UploadBody randomBody(byte[] data) {
        if (randomBoolean()) {
            return AzureBlobStore.providerBody(
                "blob",
                (offset, length) -> new ByteArrayInputStream(data, Math.toIntExact(offset), Math.toIntExact(length)),
                0L,
                data.length,
                0
            );
        } else {
            return AzureBlobStore.markedStreamBody(new ByteArrayInputStream(data), data.length);
        }
    }

    private static byte[] readAll(Flux<ByteBuffer> flux) {
        final ByteBuffer all = flux.reduce(ByteBuffer.allocate(0), (left, right) -> {
            final ByteBuffer both = ByteBuffer.allocate(left.remaining() + right.remaining());
            return both.put(left).put(right).flip();
        }).block();
        final byte[] bytes = new byte[all.remaining()];
        all.get(bytes);
        return bytes;
    }
}
