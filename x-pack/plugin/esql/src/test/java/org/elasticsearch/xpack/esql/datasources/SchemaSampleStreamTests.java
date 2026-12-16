/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * The schema-sample GET is a prefix. A reader that continues gets a short follow-up, not another full budget.
 * Close drains at most the pool threshold of the current range. {@link SchemaSampleStream#abort} drops it.
 */
public class SchemaSampleStreamTests extends ESTestCase {

    public void testFirstRangeIsTheBudgetAndDoesNotOpenTheWholeObject() throws IOException {
        CountingObject object = new CountingObject(1_000_000);
        try (InputStream in = SchemaSampleStream.open(object, 4096)) {
            assertEquals(100, in.read(new byte[100]));
        }
        assertEquals(0, object.wholeOpens);
        assertEquals(1, object.ranges.size());
        assertEquals(0L, object.ranges.get(0)[0]);
        assertEquals(4096L, object.ranges.get(0)[1]);
        assertEquals("close drains the range that was opened", 4096L, object.bytesRead);
    }

    public void testShorterFileIsOneClampedRange() throws IOException {
        CountingObject object = new CountingObject(100);
        byte[] got;
        try (InputStream in = SchemaSampleStream.open(object, 1000)) {
            got = in.readAllBytes();
        }
        assertEquals(100, got.length);
        assertEquals(0, object.wholeOpens);
        assertEquals(1, object.ranges.size());
        assertEquals(0L, object.ranges.get(0)[0]);
        assertEquals(100L, object.ranges.get(0)[1]);
    }

    public void testEmptyObjectOpensNothing() throws IOException {
        CountingObject object = new CountingObject(0);
        try (InputStream in = SchemaSampleStream.open(object, 4096)) {
            assertEquals(-1, in.read());
        }
        assertEquals(0, object.wholeOpens);
        assertEquals(0, object.ranges.size());
    }

    public void testFollowUpIsSmall() throws IOException {
        CountingObject object = new CountingObject(1_000_000);
        long budget = 256 * 1024;
        try (InputStream in = SchemaSampleStream.open(object, budget)) {
            byte[] buf = new byte[(int) budget];
            assertEquals(budget, in.read(buf));
            assertEquals(10, in.read(buf, 0, 10));
        }
        assertEquals(0, object.wholeOpens);
        assertEquals(2, object.ranges.size());
        assertEquals(budget, object.ranges.get(1)[0]);
        assertEquals(RangedPrefixInputStream.FOLLOW_UP_RANGE_BYTES, object.ranges.get(1)[1]);
    }

    public void testFollowUpDoesNotExceedTheBudget() throws IOException {
        CountingObject object = new CountingObject(1_000_000);
        try (InputStream in = SchemaSampleStream.open(object, 4096)) {
            assertEquals(4096, in.read(new byte[4096]));
            assertEquals(10, in.read(new byte[10]));
        }
        assertEquals(2, object.ranges.size());
        assertEquals(4096L, object.ranges.get(1)[1]);
    }

    /** A file shorter than the budget, whose length is learned by the ranged open, is EOF. Not a premature end. */
    public void testShortFileWhoseLengthIsLearnedOnOpenDoesNotRetry() throws IOException {
        CountingObject object = new CountingObject(100, true);
        StorageObject wrapped = new RetryableStorageObject(object, new RetryPolicy(2, 1, 10));
        try (InputStream in = SchemaSampleStream.open(wrapped, 4096)) {
            assertEquals(100, in.readAllBytes().length);
        }
        assertEquals("a short body must not be re-opened as a premature end", 1, object.ranges.size());
        assertEquals(4096L, object.ranges.get(0)[1]);
    }

    /** A finished sample does not download the rest of a range that is far larger than the pool threshold. */
    public void testCloseStopsAfterThePoolThreshold() throws IOException {
        CountingObject object = new CountingObject(1_000_000);
        long budget = 256 * 1024;
        try (InputStream in = SchemaSampleStream.open(object, budget)) {
            assertEquals(100, in.read(new byte[100]));
        }
        assertEquals(0, object.wholeOpens);
        assertEquals(1, object.ranges.size());
        assertEquals(100L + DecompressingStorageObject.MAX_TRAILING_DRAIN_BYTES + 1, object.bytesRead);
    }

    public void testAbortDoesNotDrain() throws IOException {
        CountingObject object = new CountingObject(1_000_000);
        InputStream in = SchemaSampleStream.open(object, 4096);
        assertEquals(100, in.read(new byte[100]));
        SchemaSampleStream.abort(in);
        in.close();
        in.close();
        assertEquals(100L, object.bytesRead);
        assertEquals(1, object.closes);
    }

    public void testReadCapRefusesWhenTheObjectContinues() throws IOException {
        long maxBytes = 1024;
        long totalCap = maxBytes + SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;
        CountingObject object = new CountingObject(totalCap + 8);
        InputStream in = SchemaSampleStream.open(object, maxBytes);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> {
            byte[] buf = new byte[8192];
            while (in.read(buf) >= 0) {
                // read until the cap
            }
        });
        assertThat(e.getMessage(), containsString("declare a schema"));
        long opened = 0;
        for (long[] range : object.ranges) {
            opened += range[1];
        }
        assertEquals(totalCap, opened);
        in.close();
    }

    public void testReadToTheCapIsEofWhenTheObjectEndsThere() throws IOException {
        long maxBytes = 1024;
        long totalCap = maxBytes + SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;
        CountingObject object = new CountingObject(totalCap);
        try (InputStream in = SchemaSampleStream.open(object, maxBytes)) {
            byte[] buf = new byte[8192];
            long n = 0;
            int r;
            while ((r = in.read(buf)) >= 0) {
                n += r;
            }
            assertEquals(totalCap, n);
        }
        assertEquals(0, object.wholeOpens);
    }

    public void testGzipPrefixIsARangedGetOfTheCompressedObject() throws IOException {
        byte[] raw = new byte[32 * 1024];
        new Random(1).nextBytes(raw);
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
            gzip.write(raw);
        }
        byte[] gz = compressed.toByteArray();
        assertThat(gz.length, greaterThan(4096));
        CountingObject delegate = new CountingObject(gz);
        DecompressingStorageObject object = new DecompressingStorageObject(delegate, new GzipDecompressionCodec());
        try (InputStream in = SchemaSampleStream.open(object, 4096)) {
            byte[] head = in.readNBytes(100);
            assertArrayEquals(Arrays.copyOf(raw, 100), head);
        }
        assertEquals(0, delegate.wholeOpens);
        assertThat(delegate.ranges.size(), greaterThan(0));
        assertEquals(0L, delegate.ranges.get(0)[0]);
        assertEquals(4096L, delegate.ranges.get(0)[1]);
        assertThat(delegate.bytesRead, lessThan((long) gz.length));
        assertThat(delegate.bytesRead, equalTo(4096L));
    }

    /** Reports every ranged open and counts bytes actually read. {@code size == 0} opens nothing. */
    private static final class CountingObject extends AbstractTestStorageObject {
        private final long size;
        private final byte[] bytes;
        private final boolean learnLengthOnOpen;
        private boolean lengthLearned;
        final List<long[]> ranges = new ArrayList<>();
        int wholeOpens;
        long bytesRead;
        int closes;

        CountingObject(long size) {
            this(size, false);
        }

        /** {@code learnLengthOnOpen} reports an unknown length until the first ranged open, then {@code size}. */
        CountingObject(long size, boolean learnLengthOnOpen) {
            this.size = size;
            this.bytes = null;
            this.learnLengthOnOpen = learnLengthOnOpen;
        }

        CountingObject(byte[] bytes) {
            this.size = bytes.length;
            this.bytes = bytes;
            this.learnLengthOnOpen = false;
        }

        @Override
        public InputStream newStream() {
            wholeOpens++;
            return stream(0, size);
        }

        @Override
        public InputStream newStream(long position, long length) {
            lengthLearned = true;
            ranges.add(new long[] { position, length });
            long n = Math.max(0L, Math.min(length, size - position));
            return stream(position, n);
        }

        private InputStream stream(long position, long n) {
            return new InputStream() {
                long left = n;
                long at = position;

                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    int r = read(one, 0, 1);
                    return r < 0 ? -1 : one[0] & 0xff;
                }

                @Override
                public int read(byte[] b, int off, int len) {
                    if (left <= 0) {
                        return -1;
                    }
                    int k = (int) Math.min(len, left);
                    if (bytes != null) {
                        System.arraycopy(bytes, (int) at, b, off, k);
                    }
                    left -= k;
                    at += k;
                    bytesRead += k;
                    return k;
                }

                @Override
                public void close() {
                    closes++;
                }
            };
        }

        @Override
        public long length() {
            return size;
        }

        @Override
        public long knownLength() {
            if (learnLengthOnOpen && lengthLearned == false) {
                return StorageObject.READ_TO_END;
            }
            return size;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("memory://sample");
        }
    }
}
