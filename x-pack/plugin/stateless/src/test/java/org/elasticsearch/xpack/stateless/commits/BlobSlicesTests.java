/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/// Tests the reads of a blob that is made of slices against a flat array of the bytes of the blob, with slices that are fakes that record
/// what is done with them. The reads of the real readers are tested with the sources that use them.
public class BlobSlicesTests extends ESTestCase {

    /// A slice that is made of the bytes of a part of the flat array. Like a file, it is verified when its stream from the start is read to
    /// its end, and a stream of a part of it is not.
    private static class FakeSlice implements BlobSliceInputStreamProvider {
        final byte[] bytes;
        final AtomicInteger streamsOpened = new AtomicInteger();
        final AtomicInteger streamsClosed = new AtomicInteger();
        volatile boolean verified;
        volatile boolean failSkip;

        FakeSlice(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public long length() {
            return bytes.length;
        }

        @Override
        public InputStream getInputStream(long offset, long length) {
            streamsOpened.incrementAndGet();
            return new Stream(Math.toIntExact(offset), Math.toIntExact(offset + Math.min(length, bytes.length - offset)), false);
        }

        @Override
        public InputStream getInputStream() {
            streamsOpened.incrementAndGet();
            return new Stream(0, bytes.length, true);
        }

        private class Stream extends ByteArrayInputStream {
            private final boolean verifies;

            Stream(int from, int to, boolean verifies) {
                super(bytes, from, to - from);
                this.verifies = verifies;
            }

            @Override
            public synchronized int read() {
                final int read = super.read();
                verifyAtEnd();
                return read;
            }

            @Override
            public synchronized int read(byte[] b, int off, int len) {
                final int read = super.read(b, off, len);
                verifyAtEnd();
                return read;
            }

            @Override
            public synchronized long skip(long n) {
                if (failSkip) {
                    throw new IllegalStateException("simulated failure while skipping");
                }
                return super.skip(n);
            }

            private void verifyAtEnd() {
                if (verifies && pos == count) {
                    verified = true;
                }
            }

            @Override
            public void close() {
                streamsClosed.incrementAndGet();
            }
        }
    }

    /// A blob of random bytes that is made of fake slices.
    ///
    /// @param slices the blob under test
    /// @param fakeSlices the slices of the blob, by increasing offset
    /// @param sliceEnds the offset of the end of each slice
    /// @param bytes the flat array of the bytes of the blob
    private record Blob(BlobSlices slices, List<FakeSlice> fakeSlices, List<Long> sliceEnds, byte[] bytes) {

        int length() {
            return bytes.length;
        }

        void resetRecords() {
            for (var slice : fakeSlices) {
                slice.verified = false;
                slice.streamsOpened.set(0);
                slice.streamsClosed.set(0);
            }
        }
    }

    /// Appends the slices of a blob of random bytes, and freezes it if it is asked to.
    private static Blob randomBlob(boolean freeze) {
        return randomBlob(freeze, 1, 1);
    }

    private static Blob randomBlob(boolean freeze, int minSlices, int minFirstSliceLength) {
        return randomBlob(new BlobSlices(), freeze, minSlices, minFirstSliceLength);
    }

    private static Blob randomBlob(BlobSlices slices, boolean freeze, int minSlices, int minFirstSliceLength) {
        final var fakeSlices = new ArrayList<FakeSlice>();
        final var sliceEnds = new ArrayList<Long>();
        final var out = new ByteArrayOutputStream();
        final int count = between(minSlices, 6);
        long end = 0;
        for (int i = 0; i < count; i++) {
            final byte[] bytes = randomByteArrayOfLength(between(i == 0 ? minFirstSliceLength : 1, 20));
            final var slice = new FakeSlice(bytes);
            fakeSlices.add(slice);
            slices.append(slice);
            out.writeBytes(bytes);
            end += bytes.length;
            sliceEnds.add(end);
            assertThat(slices.length(), equalTo(end));
        }
        if (freeze) {
            slices.freeze();
        }
        return new Blob(slices, fakeSlices, sliceEnds, out.toByteArray());
    }

    public void testLengthAndReaders() {
        final var blob = randomBlob(randomBoolean());

        assertThat(blob.slices().length(), equalTo((long) blob.length()));
        assertThat(List.copyOf(blob.slices().providers()), equalTo(List.copyOf(blob.fakeSlices())));
        expectThrows(UnsupportedOperationException.class, () -> blob.slices().providers().clear());
    }

    public void testWholeStreamIsTheBlobWhetherOrNotItIsFrozen() throws IOException {
        final var blob = randomBlob(randomBoolean());

        try (var stream = blob.slices().openStream()) {
            assertThat(stream.readAllBytes(), equalTo(blob.bytes()));
        }
    }

    public void testEveryRangeHasItsBytes() throws IOException {
        final var blob = randomBlob(true);
        for (int offset = 0; offset <= blob.length(); offset++) {
            for (int length = 0; offset + length <= blob.length(); length++) {
                final var expected = Arrays.copyOfRange(blob.bytes(), offset, offset + length);

                try (var stream = blob.slices().openRange(offset, length)) {
                    assertThat("stream [" + offset + ", " + length + "]", stream.readAllBytes(), equalTo(expected));
                }

                final var output = new ByteArrayOutputStream();
                blob.slices().writeRange(offset, length, output);
                assertThat("range [" + offset + ", " + length + "]", output.toByteArray(), equalTo(expected));
            }
        }
    }

    public void testSliceIsVerifiedExactlyWhenItsLastByteIsInTheRange() throws IOException {
        final var blob = randomBlob(true);
        for (int offset = 0; offset <= blob.length(); offset++) {
            for (int length = 0; offset + length <= blob.length(); length++) {
                blob.resetRecords();

                try (var stream = blob.slices().openRange(offset, length)) {
                    stream.readAllBytes();
                }

                for (int i = 0; i < blob.fakeSlices().size(); i++) {
                    final long lastByte = blob.sliceEnds().get(i) - 1;
                    final boolean expected = lastByte >= offset && lastByte < offset + length;
                    assertThat(
                        "slice [" + i + "] of the range [" + offset + ", " + length + "]",
                        blob.fakeSlices().get(i).verified,
                        equalTo(expected)
                    );
                }
            }
        }
    }

    public void testRangeDoesNotOpenTheSlicesThatItDoesNotReach() throws IOException {
        final var blob = randomBlob(true);
        for (int offset = 0; offset < blob.length(); offset++) {
            for (int length = 1; offset + length <= blob.length(); length++) {
                blob.resetRecords();

                try (var stream = blob.slices().openRange(offset, length)) {
                    stream.readAllBytes();
                }

                long sliceStart = 0;
                for (int i = 0; i < blob.fakeSlices().size(); i++) {
                    final boolean reached = sliceStart < offset + length && blob.sliceEnds().get(i) > offset;
                    assertThat(
                        "slice [" + i + "] of the range [" + offset + ", " + length + "]",
                        blob.fakeSlices().get(i).streamsOpened.get() > 0,
                        equalTo(reached)
                    );
                    sliceStart = blob.sliceEnds().get(i);
                }
            }
        }
    }

    public void testResetReadsTheBytesAgain() throws IOException {
        final var blob = randomBlob(true);
        final int offset = between(0, blob.length() - 1);
        final int length = between(1, blob.length() - offset);
        final var expected = Arrays.copyOfRange(blob.bytes(), offset, offset + length);

        try (var stream = blob.slices().openRange(offset, length)) {
            assertTrue(stream.markSupported());
            final int skipped = between(0, length - 1);
            stream.skipNBytes(skipped);
            stream.mark(Integer.MAX_VALUE);
            final var first = stream.readNBytes(between(1, length - skipped));
            stream.reset();

            assertThat(stream.readNBytes(first.length), equalTo(first));
            assertThat(first, equalTo(Arrays.copyOfRange(expected, skipped, skipped + first.length)));
        }
    }

    public void testSliceStreamIsClosedWhenTheSkipToTheStartOfTheRangeFails() throws IOException {
        // the first slice has a middle
        final var blob = randomBlob(true, 1, 2);
        // a range that starts in the middle of the first slice and reaches its end
        final var first = blob.fakeSlices().getFirst();
        first.failSkip = true;
        final int offset = between(1, first.bytes.length - 1);
        final int length = first.bytes.length - offset;

        try (var stream = blob.slices().openRange(offset, length)) {
            expectThrows(IllegalStateException.class, stream::read);
        }

        assertThat(first.streamsOpened.get(), equalTo(1));
        assertThat(first.streamsClosed.get(), equalTo(1));
    }

    public void testWrappedProviderIsUsedEachTimeASliceIsOpened() throws IOException {
        final var wrapped = new AtomicInteger();
        final UnaryOperator<BlobSliceInputStreamProvider> providerWrapper = provider -> {
            wrapped.incrementAndGet();
            return provider;
        };
        final var blob = randomBlob(new BlobSlices(providerWrapper), true, 2, 1);

        try (var stream = blob.slices().openStream()) {
            stream.mark(Integer.MAX_VALUE);
            stream.readAllBytes();
            assertThat(wrapped.get(), equalTo(blob.fakeSlices().size()));
            stream.reset();
            stream.readAllBytes();
        }

        // the stream was reset to its start, which opened the first slice again
        assertThat(wrapped.get(), equalTo(2 * blob.fakeSlices().size()));
    }

    public void testRangesWithinTheSlicesAppendedSoFarCanBeWrittenWhileTheBlobIsNotFrozen() throws IOException {
        final var blob = randomBlob(false);
        blob.slices().append(new FakeSlice(randomByteArrayOfLength(between(1, 20))));

        for (int offset = 0; offset <= blob.length(); offset++) {
            for (int length = 0; offset + length <= blob.length(); length++) {
                final var output = new ByteArrayOutputStream();
                blob.slices().writeRange(offset, length, output);
                assertThat(
                    "range [" + offset + ", " + length + "]",
                    output.toByteArray(),
                    equalTo(Arrays.copyOfRange(blob.bytes(), offset, offset + length))
                );
            }
        }
    }

    public void testBlobThatIsNotFrozenCannotOpenARange() {
        final var blob = randomBlob(false);

        expectThrows(IllegalStateException.class, () -> blob.slices().openRange(0, blob.length()));
    }

    public void testFrozenBlobDoesNotChange() {
        final var blob = randomBlob(true);

        expectThrows(IllegalStateException.class, () -> blob.slices().append(new FakeSlice(randomByteArrayOfLength(1))));
        assertThat(blob.slices().length(), equalTo((long) blob.length()));
    }

    public void testNoSliceIsAppendedOnceTheFreezeReturns() throws Exception {
        final var slices = new BlobSlices();
        final var appended = new AtomicInteger();
        final var thread = new Thread(() -> {
            try {
                while (true) {
                    slices.append(new FakeSlice(new byte[1]));
                    appended.incrementAndGet();
                }
            } catch (IllegalStateException e) {
                // the blob is frozen
            }
        });
        thread.start();
        assertBusy(() -> assertThat(appended.get(), greaterThan(0)));

        slices.freeze();
        final long frozenLength = slices.length();
        thread.join();

        assertThat(slices.length(), equalTo(frozenLength));
        assertThat(appended.get(), equalTo(Math.toIntExact(frozenLength)));
    }

    public void testSliceCannotBeEmpty() {
        final var blob = randomBlob(false);

        expectThrows(AssertionError.class, () -> blob.slices().append(new FakeSlice(new byte[0])));
        assertThat(blob.slices().length(), equalTo((long) blob.length()));
    }
}
