/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.blobcache.common;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.BufferedChecksumIndexInput;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;
import org.apache.lucene.store.ChecksumIndexInput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItemInArray;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class BlobCacheBufferedIndexInputTests extends ESTestCase {

    private static final String CODEC = "test_codec";

    /**
     * Single read: the file fits in one buffer (like a {@code .si} file), so the first refill covers the whole file, footer included, and
     * that refill fails. Lucene keeps the failure as {@code priorE} and {@link CodecUtil#checkFooter(ChecksumIndexInput, Throwable)} then
     * reads the footer from the same input (see {@code Lucene99SegmentInfoFormat#read}).
     * <p>
     * This test fails without resetting the buffer on read failures ({@code RESET_BUFFER_ON_READ_FAILURE == false}): the failed refill
     * leaves the buffer looking filled, the footer check reads its never-written zeros without reading again, and reports
     * {@code CorruptIndexException: codec footer mismatch [...] actual footer=0} with the real read failure only as suppressed exception.
     */
    public void testReadFailureInSingleRefill() throws IOException {
        final byte[] file = luceneFile(between(1, BlobCacheBufferedIndexInput.BUFFER_SIZE - 128));
        assertThat(file.length < BlobCacheBufferedIndexInput.BUFFER_SIZE, equalTo(true));

        final var failure = expectThrows(IOException.class, () -> readLikeLucene(new FailingInput(file, 0L)));
        assertThat(failure, not(instanceOf(CorruptIndexException.class)));
        assertThat(failure, instanceOf(SimulatedReadFailure.class));
        assertThat(
            Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toArray(String[]::new),
            hasItemInArray(containsString("checksum status indeterminate"))
        );
    }

    /**
     * Double read: the file spans several buffers and the refill that fails does not cover the footer. The footer check then has to refill
     * again to reach the footer, that second read fails the same way, and Lucene reports the real read failure.
     * <p>
     * This test passes whether or not the buffer is reset on read failures ({@code RESET_BUFFER_ON_READ_FAILURE}): the never-written bytes
     * left by the failed refill are skipped over but never validated as the footer. Without the reset, whether a read failure is reported
     * as corruption therefore depends on where the footer falls relative to the failed refill (see {@link #testReadFailureInSingleRefill}).
     */
    public void testReadFailureWithFooterInLaterRefill() throws IOException {
        final int bufferSize = BlobCacheBufferedIndexInput.BUFFER_SIZE;
        final int fileLength = between(2, 3) * bufferSize + between(100, bufferSize - 100);
        final byte[] file = luceneFile(fileLength - CodecUtil.indexHeaderLength(CODEC, "") - Integer.BYTES - CodecUtil.footerLength());
        final long footerStart = fileLength - CodecUtil.footerLength();
        // fail within a buffer that ends before the footer starts
        final long failFrom = randomLongBetween(0L, footerStart / bufferSize * bufferSize - 1);

        final var failure = expectThrows(IOException.class, () -> readLikeLucene(new FailingInput(file, failFrom)));
        assertThat(failure, not(instanceOf(CorruptIndexException.class)));
        assertThat(failure, instanceOf(SimulatedReadFailure.class));
    }

    /**
     * Real corruption (wrong bytes, no read failure) is still reported as a {@link CorruptIndexException}, whether or not the buffer is
     * reset on read failures.
     */
    public void testCorruptFooterIsStillReportedAsCorruption() throws IOException {
        final byte[] file = luceneFile(between(1, 3 * BlobCacheBufferedIndexInput.BUFFER_SIZE));
        file[file.length - 1] ^= 0x01;
        final var failure = expectThrows(CorruptIndexException.class, () -> readLikeLucene(new FailingInput(file, Long.MAX_VALUE)));
        assertThat(failure.getMessage(), containsString("checksum failed"));
    }

    /**
     * After a failed refill, the file pointer has not moved and the next read issues the read again and returns the right bytes.
     * <p>
     * This test fails without resetting the buffer on read failures ({@code RESET_BUFFER_ON_READ_FAILURE == false}): the bytes of the
     * failed refill are then served from the buffer although they were never read.
     */
    public void testFailedRefillIsRetriedOnNextRead() throws IOException {
        final byte[] data = randomByteArrayOfLength(between(BlobCacheBufferedIndexInput.BUFFER_SIZE + 1, 4 * 1024));
        final long failAt = randomFrom(0L, (long) BlobCacheBufferedIndexInput.BUFFER_SIZE);
        final var input = new FailingInput(data, failAt);

        final byte[] read = new byte[data.length];
        input.readBytes(read, 0, Math.toIntExact(failAt));
        expectThrows(SimulatedReadFailure.class, input::readByte);
        assertThat(input.getFilePointer(), equalTo(failAt));

        input.failFrom = Long.MAX_VALUE;
        input.readBytes(read, Math.toIntExact(failAt), Math.toIntExact(data.length - failAt));
        assertArrayEquals(data, read);
    }

    /**
     * Sanity check of the test setup: a valid file is read without failure.
     */
    public void testValidFileIsReadWithoutFailure() throws IOException {
        final byte[] file = luceneFile(between(1, 3 * BlobCacheBufferedIndexInput.BUFFER_SIZE));
        readLikeLucene(new FailingInput(file, Long.MAX_VALUE));
    }

    private static void readLikeLucene(IndexInput input) throws IOException {
        try (ChecksumIndexInput in = new BufferedChecksumIndexInput(input)) {
            Throwable priorE = null;
            try {
                CodecUtil.checkIndexHeader(in, CODEC, 0, 0, new byte[StringHelper.ID_LENGTH], "");
                final int payloadLength = in.readInt();
                // read in small chunks, like most Lucene formats do, so that reads go through the buffer
                final byte[] chunk = new byte[64];
                for (int remaining = payloadLength; remaining > 0; remaining -= chunk.length) {
                    in.readBytes(chunk, 0, Math.min(chunk.length, remaining));
                }
            } catch (Throwable t) {
                priorE = t;
            } finally {
                CodecUtil.checkFooter(in, priorE);
            }
        }
    }

    private static byte[] luceneFile(int payloadLength) throws IOException {
        final var out = new ByteBuffersDataOutput();
        try (var indexOutput = new ByteBuffersIndexOutput(out, "test", "test")) {
            CodecUtil.writeIndexHeader(indexOutput, CODEC, 0, new byte[StringHelper.ID_LENGTH], "");
            indexOutput.writeInt(payloadLength);
            indexOutput.writeBytes(randomByteArrayOfLength(payloadLength), payloadLength);
            CodecUtil.writeFooter(indexOutput);
        }
        return out.toArrayCopy();
    }

    private static class SimulatedReadFailure extends IOException {
        SimulatedReadFailure(long position) {
            super("simulated read failure at [" + position + "]");
        }
    }

    /**
     * Reads from a byte array, failing any read that touches bytes at or after {@link #failFrom}. Like {@code BlobCacheIndexInput}, it
     * reads at the current file pointer of the buffered input rather than tracking its own position.
     */
    private static class FailingInput extends BlobCacheBufferedIndexInput {

        private final byte[] data;
        private volatile long failFrom;

        FailingInput(byte[] data, long failFrom) {
            super("failing input", BlobCacheBufferedIndexInput.BUFFER_SIZE, data.length);
            this.data = data;
            this.failFrom = failFrom;
        }

        @Override
        protected void readInternal(ByteBuffer b) throws IOException {
            final long position = getFilePointer();
            final int length = b.remaining();
            if (position + length > failFrom) {
                throw new SimulatedReadFailure(position);
            }
            b.put(data, Math.toIntExact(position), length);
        }

        @Override
        protected void seekInternal(long pos) {}

        @Override
        public IndexInput slice(String sliceDescription, long offset, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }
}
