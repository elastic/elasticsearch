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
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;

public class BlobCacheBufferedIndexInputTests extends ESTestCase {

    private static final String CODEC = "test_codec";

    /**
     * A refill fails while Lucene reads a file, and {@link CodecUtil#checkFooter(ChecksumIndexInput, Throwable)} then reads the footer
     * from the same input. The read failure is reported, not a {@link CorruptIndexException}, whether the footer is in the failed refill
     * (small file, like {@code .si}) or in a later one.
     */
    public void testReadFailureIsNotReportedAsCorruption() throws IOException {
        final int bufferSize = BlobCacheBufferedIndexInput.BUFFER_SIZE;
        final int nonPayloadLength = CodecUtil.indexHeaderLength(CODEC, "") + Integer.BYTES + CodecUtil.footerLength();

        // footer in the failed refill: the file fits in one buffer and its first refill fails
        final byte[] smallFile = luceneFile(between(1, bufferSize - nonPayloadLength - 1));
        assertThat(smallFile.length, lessThan(bufferSize));
        assertReadFailureIsReported(smallFile, 0L);

        // footer in a later refill: the failed refill ends before the footer starts
        final int largeFileLength = between(2, 3) * bufferSize + between(100, bufferSize - 100);
        final byte[] largeFile = luceneFile(largeFileLength - nonPayloadLength);
        final long footerStart = largeFileLength - CodecUtil.footerLength();
        assertReadFailureIsReported(largeFile, randomLongBetween(0L, (footerStart / bufferSize) * bufferSize - 1));
    }

    private static void assertReadFailureIsReported(byte[] file, long failFrom) {
        final var failure = expectThrows(IOException.class, () -> readWithFooterCheck(new FailingInput(file, failFrom)));
        assertThat(failure, not(instanceOf(CorruptIndexException.class)));
        assertThat(failure, instanceOf(SimulatedReadFailure.class));
        assertThat(
            Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toArray(String[]::new),
            hasItemInArray(containsString("checksum status indeterminate"))
        );
    }

    /**
     * Real corruption (wrong bytes, no read failure) is reported as a {@link CorruptIndexException}.
     */
    public void testCorruptFooterIsStillReportedAsCorruption() throws IOException {
        final byte[] file = luceneFile(between(1, 3 * BlobCacheBufferedIndexInput.BUFFER_SIZE));
        file[file.length - 1] ^= 0x01;
        final var failure = expectThrows(CorruptIndexException.class, () -> readWithFooterCheck(new FailingInput(file, Long.MAX_VALUE)));
        assertThat(failure.getMessage(), containsString("checksum failed"));
    }

    /**
     * After a failed refill, the file pointer has not moved and the next read issues the read again and returns the right bytes.
     */
    public void testFailedRefillIsRetriedOnNextRead() throws IOException {
        final byte[] data = randomByteArrayOfLength(
            between(BlobCacheBufferedIndexInput.BUFFER_SIZE + 1, 4 * BlobCacheBufferedIndexInput.BUFFER_SIZE)
        );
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
     * Checks the {@link BlobCacheBufferedIndexInput#readInternal} contract for implementations that track their own read position, like
     * {@code DirectBlobContainerIndexInput}: when {@code readInternal} fails after reading part of the bytes, the file pointer stays where
     * the failed read started and the next read starts there again. {@link PositionTrackingInput} asserts on every read that its position
     * matches the file pointer.
     */
    public void testReadAfterPartiallyFailedReadInternal() throws IOException {
        final int bufferSize = BlobCacheBufferedIndexInput.BUFFER_SIZE;
        final byte[] data = randomByteArrayOfLength(4 * bufferSize);
        // reads smaller than the buffer go through refill(), larger ones bypass the buffer
        final int smallReadSize = between(1, bufferSize - 1);
        final int largeReadSize = 2 * bufferSize;

        // a refill fails partway
        final var input = new PositionTrackingInput(data);
        input.failAfterBytes = between(1, bufferSize - 1);
        expectThrows(SimulatedReadFailure.class, input::readByte);
        assertThat(input.getFilePointer(), equalTo(0L));
        assertReadBytesMatch(input, data, bufferSize, smallReadSize);

        // a large read fails partway
        final var otherInput = new PositionTrackingInput(data);
        otherInput.readByte(); // fills the buffer
        otherInput.failAfterBytes = between(1, bufferSize - 1);
        expectThrows(SimulatedReadFailure.class, () -> otherInput.readBytes(new byte[largeReadSize], 0, largeReadSize));
        // the remaining buffered bytes were served, the failed read started after them
        assertThat(otherInput.getFilePointer(), equalTo((long) bufferSize));
        assertReadBytesMatch(otherInput, data, largeReadSize, largeReadSize);
    }

    /**
     * When {@code seekInternal} fails before the first read, nothing is buffered and the next read seeks again.
     */
    public void testReadAfterFailedSeekInternal() throws IOException {
        final byte[] data = randomByteArrayOfLength(between(1, 4 * BlobCacheBufferedIndexInput.BUFFER_SIZE));
        final var input = new PositionTrackingInput(data);
        input.failNextSeek = true;
        expectThrows(SimulatedReadFailure.class, input::readByte);
        assertThat(input.getFilePointer(), equalTo(0L));
        assertReadBytesMatch(input, data, data.length, between(1, BlobCacheBufferedIndexInput.BUFFER_SIZE - 1));
    }

    // reads chunkSize bytes at a time
    private static void assertReadBytesMatch(IndexInput input, byte[] data, int length, int chunkSize) throws IOException {
        final int from = Math.toIntExact(input.getFilePointer());
        final byte[] read = new byte[length];
        for (int offset = 0; offset < length; offset += chunkSize) {
            input.readBytes(read, offset, Math.min(chunkSize, length - offset));
        }
        assertArrayEquals(Arrays.copyOfRange(data, from, from + length), read);
    }

    /**
     * Reads a file written by {@link #luceneFile} the way Lucene reads its small codec files (see {@code Lucene99SegmentInfoFormat#read}
     * or {@code SegmentInfos#readCommit}): any read failure is kept and {@link CodecUtil#checkFooter(ChecksumIndexInput, Throwable)} then
     * reads the footer from the same input.
     */
    private static void readWithFooterCheck(IndexInput input) throws IOException {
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

    /**
     * A file with a codec header, a random payload and a codec footer with checksum, like Lucene's codec files.
     */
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

    /**
     * Reads from a byte array at its own position, which it advances as it copies each byte and only resets on {@link #seekInternal},
     * like {@code DirectBlobContainerIndexInput}. It fails once after copying {@link #failAfterBytes} bytes (never if negative).
     */
    private static class PositionTrackingInput extends BlobCacheBufferedIndexInput {

        private final byte[] data;
        private long position;
        private int failAfterBytes = -1;
        private boolean failNextSeek;

        PositionTrackingInput(byte[] data) {
            super("position tracking input", BlobCacheBufferedIndexInput.BUFFER_SIZE, data.length);
            this.data = data;
        }

        @Override
        protected void readInternal(ByteBuffer b) throws IOException {
            assertThat("own read position must match the file pointer", position, equalTo(getFilePointer()));
            while (b.hasRemaining()) {
                if (failAfterBytes == 0) {
                    failAfterBytes = -1;
                    throw new SimulatedReadFailure(position);
                }
                b.put(data[Math.toIntExact(position++)]);
                if (failAfterBytes > 0) {
                    failAfterBytes--;
                }
            }
        }

        @Override
        protected void seekInternal(long pos) throws IOException {
            if (failNextSeek) {
                failNextSeek = false;
                throw new SimulatedReadFailure(pos);
            }
            position = pos;
        }

        @Override
        public IndexInput slice(String sliceDescription, long offset, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }
}
