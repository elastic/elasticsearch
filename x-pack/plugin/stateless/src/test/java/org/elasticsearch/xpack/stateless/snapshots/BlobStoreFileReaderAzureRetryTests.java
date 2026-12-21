/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.snapshots;

import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.repositories.azure.SynchronizedInputStream;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.commits.Blob;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.snapshots.StatelessSnapshotShardContext.BlobStoreFileReader;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.CRC32;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class BlobStoreFileReaderAzureRetryTests extends ESTestCase {

    /// Azure regression test that checks that there is no race between `read` and `reset`
    public void testResetWaitsForReadInProgress() throws Exception {
        final var FILE_LENGTH = 100_000;
        final var LATE_BYTES = 1_000; // bytes that attempt 1's stuck read returns late

        final var readBlocked = new CountDownLatch(1);
        final var releaseRead = new CountDownLatch(1);
        final var blockNextRead = new AtomicBoolean();

        // a file ending with a CRC32 checksum (what `FileChecksum` uses)
        final byte[] file = randomByteArrayOfLength(FILE_LENGTH);
        final CRC32 crc = new CRC32();
        crc.update(file, 0, FILE_LENGTH - Long.BYTES);
        ByteBuffer.wrap(file, FILE_LENGTH - Long.BYTES, Long.BYTES).putLong(crc.getValue());

        final BlobContainer container = mock(BlobContainer.class);
        when(container.readBlob(any(), any(), anyLong(), anyLong())).thenAnswer(inv -> {
            final int from = Math.toIntExact(inv.getArgument(2, Long.class));
            final int length = Math.toIntExact(inv.getArgument(3, Long.class));
            return new ByteArrayInputStream(file, from, length) {
                @Override
                public int read(byte[] b, int off, int len) {
                    if (blockNextRead.compareAndSet(true, false)) {
                        readBlocked.countDown();
                        safeAwait(releaseRead);
                    }
                    return super.read(b, off, len);
                }
            };
        });
        final var location = new BlobLocation(Blob.of("stateless_commit_1", 1L), 0, FILE_LENGTH);

        try (var reader = new BlobStoreFileReader("file", container, location, () -> {}, null)) {
            final var in = new SynchronizedInputStream(reader.openInput(FILE_LENGTH));

            // read all but the last `LATE_BYTES`, then its next read blocks
            in.readNBytes(FILE_LENGTH - LATE_BYTES);
            blockNextRead.set(true);
            final Thread readThread = new Thread(() -> safeGet(() -> in.read(new byte[LATE_BYTES])));
            final Thread resetThread = new Thread(() -> safeGet(() -> {
                in.reset();
                return null;
            }));
            readThread.start();
            try {
                safeAwait(readBlocked);
                // retries and calls `reset` while first read is still blockedRead
                resetThread.start();
                // we wait either for `TERMINATED` in case we do not use `SynchronizedInputStream` to test for a regression,
                // or for `reset` to wait on the monitor lock held by the `read` (i.e., `BLOCKED`) in case we use `SynchronizedInputStream`
                assertBusy(() -> assertThat(resetThread.getState(), anyOf(is(Thread.State.TERMINATED), is(Thread.State.BLOCKED))));
            } finally {
                releaseRead.countDown();
                safeJoin(readThread);
                safeJoin(resetThread);
            }

            // retry read and verify
            in.readNBytes(FILE_LENGTH);
            reader.verify();
        }
    }
}
