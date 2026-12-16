/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.MockBytesRefRecycler;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.SourceRow;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Tests that a batch keeps its memory while any reference remains, and that reads after the last release, directly or through a
 * slice, trip assertions.
 */
public class EscfBatchCloseTests extends ESTestCase {

    // the assertion trips before metering, so the charges do not matter
    private static final MeteringModel METERING_MODEL = new MeteringModel() {
        @Override
        public boolean hasExcludedRootField(String fieldName) {
            return false;
        }

        @Override
        public long stringBytes(int utf8Length) {
            return utf8Length;
        }

        @Override
        public long binaryBytes(int length) {
            return length;
        }

        @Override
        public long numberBytes() {
            return 8;
        }

        @Override
        public long booleanBytes() {
            return 1;
        }
    };

    public void testReadsAfterCloseTripAssertion() throws IOException {
        try (MockBytesRefRecycler recycler = new MockBytesRefRecycler()) {
            EscfBatch batch = encode(recycler, between(1, 20));
            assertThat(recycler.activePageCount(), greaterThan(0));
            SourceRow row = batch.row(between(0, batch.docCount() - 1));

            batch.close();
            assertThat(recycler.activePageCount(), equalTo(0));
            assertReadsTripAssertion(batch, row, "batch already closed");
        }
    }

    /** Covers a slice of a slice too. */
    public void testSliceReadsTripAssertionAfterBatchCloses() throws IOException {
        try (MockBytesRefRecycler recycler = new MockBytesRefRecycler()) {
            EscfBatch batch = encode(recycler, between(2, 20));
            EscfBatch slice = randomSlice(batch);
            EscfBatch sliceOfSlice = randomSlice(slice);
            SourceRow sliceRow = slice.row(between(0, slice.docCount() - 1));
            SourceRow sliceOfSliceRow = sliceOfSlice.row(between(0, sliceOfSlice.docCount() - 1));

            batch.close();
            assertReadsTripAssertion(slice, sliceRow, "slice read after its batch closed");
            assertReadsTripAssertion(sliceOfSlice, sliceOfSliceRow, "slice read after its batch closed");
        }
    }

    public void testClosingSliceKeepsBatchOpen() throws IOException {
        try (MockBytesRefRecycler recycler = new MockBytesRefRecycler()) {
            EscfBatch batch = encode(recycler, between(1, 20));
            batch.slice(0, batch.docCount()).close();
            assertNotNull(batch.row(batch.docCount() - 1));
            assertNotNull(batch.data());
            batch.close();
        }
    }

    public void testReferenceKeepsBatchAfterOwnerCloses() throws IOException {
        try (MockBytesRefRecycler recycler = new MockBytesRefRecycler()) {
            EscfBatch batch = encode(recycler, between(1, 20));
            SourceRow row = batch.row(between(0, batch.docCount() - 1));
            assertTrue(batch.tryIncRef());

            batch.close();
            assertThat(recycler.activePageCount(), greaterThan(0));
            assertNotNull(batch.row(batch.docCount() - 1));
            assertNotNull(batch.data());

            assertTrue(batch.decRef());
            assertThat(recycler.activePageCount(), equalTo(0));
            assertFalse(batch.tryIncRef());
            assertReadsTripAssertion(batch, row, "batch already closed");
        }
    }

    /** Covers a slice of a slice too. */
    public void testSliceReferenceKeepsBatch() throws IOException {
        try (MockBytesRefRecycler recycler = new MockBytesRefRecycler()) {
            EscfBatch batch = encode(recycler, between(2, 20));
            EscfBatch slice = randomSlice(randomSlice(batch));
            SourceRow sliceRow = slice.row(between(0, slice.docCount() - 1));
            assertTrue(slice.tryIncRef());

            batch.close();
            assertThat(recycler.activePageCount(), greaterThan(0));
            assertNotNull(batch.row(batch.docCount() - 1));
            assertNotNull(slice.row(slice.docCount() - 1));

            assertTrue(slice.decRef());
            assertThat(recycler.activePageCount(), equalTo(0));
            assertReadsTripAssertion(slice, sliceRow, "slice read after its batch closed");
        }
    }

    public void testOwnerClosesOnce() throws IOException {
        try (MockBytesRefRecycler recycler = new MockBytesRefRecycler()) {
            EscfBatch batch = encode(recycler, between(1, 20));
            assertTrue(batch.tryIncRef());
            batch.close();
            assertTrips("batch already closed", batch::close);
            assertTrue(batch.decRef());
        }
    }

    /** Asserts that every read of {@code batch}, and of {@code row} taken from it before the close, trips {@code message}. */
    private static void assertReadsTripAssertion(EscfBatch batch, SourceRow row, String message) {
        assertTrips(message, () -> batch.row(0));
        assertTrips(message, () -> batch.column(0));
        assertTrips(message, () -> batch.isEmptyObjectColumn(0));
        assertTrips(message, batch::data);
        assertTrips(message, batch::rowSizesInBytes);
        assertTrips(message, () -> batch.meteredRowSizes(METERING_MODEL));
        assertTrips(message, batch::estimatedBytes);
        assertTrips(message, () -> batch.slice(0, batch.docCount()));
        assertTrips(message, () -> row.isAbsent(0));
    }

    private static void assertTrips(String message, ThrowingRunnable read) {
        assertThat(expectThrows(AssertionError.class, read).getMessage(), equalTo(message));
    }

    private static EscfBatch randomSlice(EscfBatch batch) {
        int from = between(0, batch.docCount() - 1);
        return (EscfBatch) batch.slice(from, between(from + 1, batch.docCount()));
    }

    private static EscfBatch encode(MockBytesRefRecycler recycler, int docCount) throws IOException {
        List<BytesReference> sources = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            sources.add(new BytesArray("{\"i\":" + i + ",\"s\":\"" + randomAlphaOfLength(between(0, 64)) + "\"}"));
        }
        try (EscfEncoder encoder = new EscfEncoder(recycler)) {
            for (BytesReference source : sources) {
                encoder.addDocument(source, XContentType.JSON, 0);
            }
            return encoder.buildPartition(0);
        }
    }
}
