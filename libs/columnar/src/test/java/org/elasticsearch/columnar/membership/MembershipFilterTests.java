/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.membership;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.RandomAccessInput;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

import static org.hamcrest.Matchers.lessThan;

public class MembershipFilterTests extends ESTestCase {

    public void testHashesAreFrozen() {
        // These are on disk. A change here makes every stored filter wrong, so it needs a format version instead.
        assertEquals(KNOWN_LONG_ZERO, Hash64.ofLong(0L));
        assertEquals(KNOWN_LONG_ONE, Hash64.ofLong(1L));
        assertEquals(KNOWN_EMPTY, Hash64.ofBytes(new BytesRef()));
        assertEquals(KNOWN_BYTES, Hash64.ofBytes(new BytesRef("columnar")));
    }

    public void testHashOfBytesIgnoresTheOffset() {
        final byte[] padded = "xxcolumnaryy".getBytes(StandardCharsets.UTF_8);
        assertEquals(Hash64.ofBytes(new BytesRef("columnar")), Hash64.ofBytes(new BytesRef(padded, 2, 8)));
    }

    public void testFilterBytesAreWholeBuckets() {
        assertEquals(32, MembershipFilterBuilder.filterBytes(0, 10));
        assertEquals(32, MembershipFilterBuilder.filterBytes(1, 10));
        assertEquals(32, MembershipFilterBuilder.filterBytes(25, 10));
        assertEquals(64, MembershipFilterBuilder.filterBytes(26, 10));
        assertEquals(20480, MembershipFilterBuilder.filterBytes(16384, 10));
        assertEquals(MembershipFilterBuilder.MAX_FILTER_BYTES, MembershipFilterBuilder.filterBytes(Integer.MAX_VALUE, 32));
        expectThrows(IllegalArgumentException.class, () -> MembershipFilterBuilder.filterBytes(10, 0));
        expectThrows(IllegalArgumentException.class, () -> new MembershipFilterBuilder(33, 10));
    }

    public void testAValueAddedIsAlwaysFound() throws IOException {
        for (int round = 0; round < 20; round++) {
            final int capacity = between(1, 5000);
            final int bits = between(4, 32);
            final int bytes = MembershipFilterBuilder.filterBytes(capacity, bits);
            final MembershipFilterBuilder builder = new MembershipFilterBuilder(bytes, capacity);
            final long[] hashes = new long[capacity];
            for (int i = 0; i < capacity; i++) {
                hashes[i] = randomBoolean() ? Hash64.ofLong(randomLong()) : Hash64.ofBytes(new BytesRef(randomAlphaOfLengthBetween(0, 30)));
                builder.add(hashes[i]);
            }
            assertFalse(builder.overflowed());
            try (Directory dir = newDirectory(); Filters filters = write(dir, builder)) {
                for (long hash : hashes) {
                    assertTrue(MembershipProbe.of(hash).mayContainAny(filters.input, 0, bytes));
                }
            }
        }
    }

    public void testFalsePositivesStayNearTheirRate() throws IOException {
        final int capacity = 16384;
        final int bytes = MembershipFilterBuilder.filterBytes(capacity, 10);
        final MembershipFilterBuilder builder = new MembershipFilterBuilder(bytes, capacity);
        final Set<Long> added = new HashSet<>();
        while (added.size() < capacity) {
            final long hash = Hash64.ofLong(randomLong());
            if (added.add(hash)) {
                builder.add(hash);
            }
        }
        int falsePositives = 0;
        final int probes = 100_000;
        try (Directory dir = newDirectory(); Filters filters = write(dir, builder)) {
            for (int i = 0; i < probes; i++) {
                final long hash = Hash64.ofLong(randomLong());
                if (added.contains(hash) == false && MembershipProbe.of(hash).mayContainAny(filters.input, 0, bytes)) {
                    falsePositives++;
                }
            }
        }
        // About 1% at 10 bits a value; the bound leaves room for the split-block layout and for chance.
        assertThat(falsePositives, lessThan(probes / 25));
    }

    public void testAProbeOfSeveralValuesFindsAnyOfThem() throws IOException {
        final int bytes = MembershipFilterBuilder.filterBytes(100, 32);
        final MembershipFilterBuilder builder = new MembershipFilterBuilder(bytes, 100);
        final long present = Hash64.ofLong(7);
        builder.add(present);
        try (Directory dir = newDirectory(); Filters filters = write(dir, builder)) {
            assertTrue(MembershipProbe.of(Hash64.ofLong(100), present, Hash64.ofLong(200)).mayContainAny(filters.input, 0, bytes));
            assertFalse(
                MembershipProbe.of(Hash64.ofLong(100), Hash64.ofLong(200), Hash64.ofLong(300)).mayContainAny(filters.input, 0, bytes)
            );
        }
        expectThrows(IllegalArgumentException.class, () -> MembershipProbe.of());
    }

    public void testAnEntryOverItsCapacityAnswersMaybeToEverything() throws IOException {
        final int bytes = MembershipFilterBuilder.filterBytes(10, 10);
        final MembershipFilterBuilder builder = new MembershipFilterBuilder(bytes, 10);
        for (int i = 0; i < 11; i++) {
            builder.add(Hash64.ofLong(i));
        }
        assertTrue(builder.overflowed());
        try (Directory dir = newDirectory(); Filters filters = write(dir, builder)) {
            for (int i = 0; i < 100; i++) {
                assertTrue(MembershipProbe.of(Hash64.ofLong(randomLong())).mayContainAny(filters.input, 0, bytes));
            }
        }
        builder.reset();
        assertFalse(builder.overflowed());
        try (Directory dir = newDirectory(); Filters filters = write(dir, builder)) {
            assertFalse(MembershipProbe.of(Hash64.ofLong(1)).mayContainAny(filters.input, 0, bytes));
        }
    }

    private static final long KNOWN_LONG_ZERO = 0xE220A8397B1DCDAFL;
    private static final long KNOWN_LONG_ONE = 0x910A2DEC89025CC1L;
    private static final long KNOWN_EMPTY = 0xEBB6C228C3A86FC7L;
    private static final long KNOWN_BYTES = 0x3C3A2F19FF6026F2L;

    private record Filters(IndexInput file, RandomAccessInput input) implements AutoCloseable {
        @Override
        public void close() throws IOException {
            file.close();
        }
    }

    private static Filters write(Directory dir, MembershipFilterBuilder builder) throws IOException {
        try (IndexOutput out = dir.createOutput("filter", IOContext.DEFAULT)) {
            builder.writeTo(out);
        }
        final IndexInput file = dir.openInput("filter", IOContext.DEFAULT);
        return new Filters(file, file.randomAccessSlice(0, file.length()));
    }
}
