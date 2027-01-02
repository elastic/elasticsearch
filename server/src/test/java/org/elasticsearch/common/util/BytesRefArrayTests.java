/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.util;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.common.bytes.ZeroBytesReference;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class BytesRefArrayTests extends ESTestCase {

    @Before
    public void setIntOffsetLimit() {
        if (randomBoolean()) {
            BytesRefArray.MAX_INT_OFFSET = randomIntBetween(1, 1024);
        } else if (randomBoolean()) {
            BytesRefArray.MAX_INT_OFFSET = randomIntBetween(
                (int) ByteSizeValue.ofKb(1).getBytes(),
                (int) ByteSizeValue.ofMb(10).getBytes()
            );
        } else {
            BytesRefArray.MAX_INT_OFFSET = randomIntBetween(
                (int) ByteSizeValue.ofMb(10).getBytes(),
                (int) ByteSizeValue.ofGb(1).getBytes()
            );
        }
    }

    public static BytesRefArray randomArray() {
        return randomArray(randomIntBetween(0, 100), randomIntBetween(10, 50), mockBigArrays());
    }

    public static BytesRefArray randomArray(long capacity, int entries, BigArrays bigArrays) {
        BytesRefArray bytesRefs = new BytesRefArray(capacity, bigArrays);
        BytesRefBuilder ref = new BytesRefBuilder();

        for (int i = 0; i < entries; i++) {
            String str = randomUnicodeOfLengthBetween(4, 20);
            ref.copyChars(str);
            bytesRefs.append(ref.get());
        }

        return bytesRefs;
    }

    public void testRandomWithSerialization() throws IOException {
        int runs = randomIntBetween(2, 20);
        BytesRefArray array = randomArray();

        for (int j = 0; j < runs; j++) {
            BytesRefArray copy = copyInstance(
                array,
                writableRegistry(),
                StreamOutput::writeWriteable,
                in -> new BytesRefArray(in, mockBigArrays()),
                TransportVersion.current()
            );

            assertEquality(array, copy);
            copy.close();
            array.close();
            array = randomArray();
        }
        array.close();
    }

    public void testCompactSinglePage() throws IOException {
        int page = PageCacheRecycler.BYTE_PAGE_SIZE;
        var service = newLimitedBreakerService(ByteSizeValue.ofMb(1));
        BigArrays arrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), service, true);
        CircuitBreaker breaker = service.getBreaker(CircuitBreaker.REQUEST);
        for (int fullPages : new int[] { 0, 1, 3 }) {
            for (int tail : new int[] { 0, 512, page / 2 - 1, page / 2, page - 1 }) {
                BytesRef value = new BytesRef(randomByteArrayOfLength(fullPages * page + tail));
                boolean shrink = fullPages == 0 && tail < page / 2;
                BytesRefArray compact;
                try (BytesRefArray array = new BytesRefArray(1, arrays, page)) {
                    array.append(value);
                    long before = array.ramBytesUsed();
                    compact = array.compact();
                    assertEquals(shrink, compact != array);
                    assertEquals(before, array.ramBytesUsed());
                    assertEquals(value, array.get(0, new BytesRef()));
                    if (shrink) {
                        assertEquals(before - page + Math.max(1, tail), compact.ramBytesUsed());
                    }
                }
                try (compact) {
                    assertEquals(compact.bigArraysRamBytesUsed(), breaker.getUsed());
                    assertEquals(value, compact.get(0, new BytesRef()));
                    assertTrue(compact.bytesEqual(0, value));
                    try (BytesRefArray same = compact.compact()) {
                        assertSame(compact, same);
                    }
                    try (
                        BytesRefArray copy = copyInstance(
                            compact,
                            writableRegistry(),
                            StreamOutput::writeWriteable,
                            in -> new BytesRefArray(in, arrays),
                            TransportVersion.current()
                        )
                    ) {
                        assertEquality(compact, copy);
                    }
                    compact.append(new BytesRef("more"));
                    assertEquals(value, compact.get(0, new BytesRef()));
                    assertEquals(new BytesRef("more"), compact.get(1, new BytesRef()));
                    try (BytesRefArray trimmed = compact.compact()) {
                        trimmed.truncateTo(0);
                    }
                    assertEquals(compact.bigArraysRamBytesUsed(), breaker.getUsed());
                }
                assertEquals(0, breaker.getUsed());
            }
        }
    }

    public void testCompactRequiresHalfTheCombinedCapacity() {
        BytesRefArray.MAX_INT_OFFSET = Integer.MAX_VALUE;
        int page = PageCacheRecycler.BYTE_PAGE_SIZE;
        // Two variable-length values need three offsets. Those offsets are the same size in the copy.
        int threshold = (page - 3 * Integer.BYTES) / 2;
        for (int length : new int[] { threshold - 1, threshold, threshold + 1, page / 2 }) {
            try (BytesRefArray array = new BytesRefArray(2, mockBigArrays(), page)) {
                array.append(new BytesRef());
                array.append(new BytesRef(new byte[length]));
                try (BytesRefArray compact = array.compact()) {
                    assertEquals(length <= threshold, compact != array);
                    assertEquality(array, compact);
                }
            }
        }
    }

    public void testCompactEmptyStrings() {
        int count = PageCacheRecycler.INT_PAGE_SIZE;
        try (BytesRefArray array = new BytesRefArray(count, mockBigArrays())) {
            BytesRef empty = new BytesRef();
            for (int i = 0; i < count; i++) {
                array.append(empty);
            }
            try (BytesRefArray compact = array.compact()) {
                assertEquals(PageCacheRecycler.BYTE_PAGE_SIZE - 1, array.ramBytesUsed() - compact.ramBytesUsed());
                assertEquality(array, compact);
            }
        }
    }

    public void testCompactOffsets() {
        BytesRefArray.MAX_INT_OFFSET = Integer.MAX_VALUE;
        int page = PageCacheRecycler.BYTE_PAGE_SIZE;
        for (int payload : new int[] { 1, page + 1 }) {
            try (BytesRefArray array = new BytesRefArray(PageCacheRecycler.INT_PAGE_SIZE - 1, mockBigArrays(), payload)) {
                array.append(new BytesRef());
                array.append(new BytesRef(new byte[payload]));
                try (BytesRefArray compact = array.compact()) {
                    assertEquals(payload == 1, compact != array);
                    assertEquals(payload == 1 ? page - 3 * Integer.BYTES : 0, array.ramBytesUsed() - compact.ramBytesUsed());
                    assertEquality(array, compact);
                }
            }
        }
    }

    public void testCompactSkipsMultipleOffsetPages() {
        BytesRefArray.MAX_INT_OFFSET = Integer.MAX_VALUE;
        int entries = PageCacheRecycler.INT_PAGE_SIZE;
        var arrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), ByteSizeValue.ofMb(1));
        try (BytesRefArray array = new BytesRefArray(entries, arrays, PageCacheRecycler.BYTE_PAGE_SIZE)) {
            array.append(new BytesRef());
            BytesRef value = new BytesRef("a");
            for (int i = 1; i < entries; i++) {
                array.append(value);
            }
            // The values would qualify, but the extra offset needs a second page.
            try (BytesRefArray copy = array.compact()) {
                assertSame(array, copy);
                assertEquals(2, array.refCount());
            }
            array.append(value);
            assertEquals(value, array.get(entries, new BytesRef()));
            array.truncateTo(entries);
            assertEquals(entries, array.size());
            assertEquals(array.bigArraysRamBytesUsed(), arrays.breakerService().getBreaker(CircuitBreaker.REQUEST).getUsed());
        }
    }

    public void testCompactRefusedByBreaker() {
        int page = PageCacheRecycler.BYTE_PAGE_SIZE;
        ByteSizeValue limit = ByteSizeValue.ofMb(1);
        var arrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), limit);
        CircuitBreaker breaker = arrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        try (BytesRefArray array = new BytesRefArray(1, arrays, page)) {
            BytesRef value = new BytesRef(randomByteArrayOfLength(512));
            array.append(value);
            long before = array.ramBytesUsed();
            long padding = limit.getBytes() - breaker.getUsed();
            breaker.addWithoutBreaking(padding);
            try {
                expectThrows(CircuitBreakingException.class, array::compact);
            } finally {
                breaker.addWithoutBreaking(-padding);
            }
            assertEquals(before, array.ramBytesUsed());
            assertEquals(value, array.get(0, new BytesRef()));
            assertEquals(array.bigArraysRamBytesUsed(), breaker.getUsed());
        }
        assertEquals(0, breaker.getUsed());
    }

    public void testOwnership() {
        BytesRefArray array = randomArray();
        long size = array.size();
        array.incRef();
        assertThat(array.refCount(), equalTo(2));
        array.close();
        // still accessible
        BytesRef sparse = new BytesRef();
        for (long l = 0; l < size; l++) {
            var v = array.get(l, sparse);
            assertThat(v.length, greaterThan(1));
        }
        assertThat(array.refCount(), equalTo(1));
        array.close();
    }

    public void testLookup() throws IOException {
        int size = randomIntBetween(0, 16 * 1024);
        BytesRefArray array = new BytesRefArray(randomIntBetween(0, size), mockBigArrays());
        try {
            BytesRef[] values = new BytesRef[size];
            for (int i = 0; i < size; i++) {
                BytesRef bytesRef = new BytesRef(randomByteArrayOfLength(between(1, 20)));
                if (bytesRef.length > 0 && randomBoolean()) {
                    bytesRef.offset = randomIntBetween(0, bytesRef.length - 1);
                    bytesRef.length = randomIntBetween(0, bytesRef.length - bytesRef.offset);
                }
                values[i] = bytesRef;
                if (randomBoolean()) {
                    bytesRef = BytesRef.deepCopyOf(bytesRef);
                }
                array.append(bytesRef);
            }
            int copies = randomIntBetween(0, 3);
            for (int i = 0; i < copies; i++) {
                BytesRefArray inArray = array;
                array = copyInstance(
                    inArray,
                    writableRegistry(),
                    StreamOutput::writeWriteable,
                    in -> new BytesRefArray(in, mockBigArrays()),
                    TransportVersion.current()
                );
                assertEquality(inArray, array);
                inArray.close();
            }
            assertThat(array.size(), equalTo((long) size));
            BytesRef bytes = new BytesRef();
            for (int i = 0; i < size; i++) {
                int pos = randomIntBetween(0, size - 1);
                bytes = array.get(pos, bytes);
                assertThat(bytes, equalTo(values[pos]));
            }
        } finally {
            array.close();
        }
    }

    public void testReadWritten() {
        testReadWritten(false);
    }

    public void testReadWrittenHalfEmpty() {
        testReadWritten(true);
    }

    private void testReadWritten(boolean halfEmpty) {
        List<BytesRef> values = new ArrayList<>();
        int bytes = PageCacheRecycler.PAGE_SIZE_IN_BYTES * between(2, 20);
        int used = 0;
        while (used < bytes) {
            String str = halfEmpty && randomBoolean() ? "" : randomAlphaOfLengthBetween(0, 200);
            BytesRef v = new BytesRef(str);
            used += v.length;
            values.add(v);
        }
        testReadWritten(values, randomBoolean() ? bytes : between(0, bytes));
    }

    public void testReadWrittenRepeated() {
        testReadWrittenRepeated(false, between(2, 3000));
    }

    public void testReadWrittenRepeatedPowerOfTwo() {
        testReadWrittenRepeated(false, 1024);
    }

    public void testReadWrittenRepeatedHalfEmpty() {
        testReadWrittenRepeated(true, between(1, 3000));
    }

    public void testReadWrittenRepeatedHalfEmptyPowerOfTwo() {
        testReadWrittenRepeated(true, 1024);
    }

    public void testReadWrittenRepeated(boolean halfEmpty, int listSize) {
        List<BytesRef> values = randomList(2, 10, () -> {
            String str = halfEmpty && randomBoolean() ? "" : randomAlphaOfLengthBetween(0, 10);
            return new BytesRef(str);
        });
        testReadWritten(IntStream.range(0, listSize).mapToObj(i -> values).flatMap(List::stream).toList(), 10);
    }

    private void testReadWritten(List<BytesRef> values, int initialCapacity) {
        try (BytesRefArray array = new BytesRefArray(initialCapacity, mockBigArrays())) {
            for (BytesRef v : values) {
                array.append(v);
            }
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < values.size(); i++) {
                array.get(i, scratch);
                assertThat(scratch, equalTo(values.get(i)));
            }
        }
    }

    public void testValueMaxByteSize() {
        int size = randomIntBetween(0, 100);
        try (BytesRefArray array = new BytesRefArray(size, mockBigArrays())) {
            int expectedMax = 0;
            for (int i = 0; i < size; i++) {
                BytesRef value = new BytesRef(randomByteArrayOfLength(between(0, 20)));
                array.append(value);
                expectedMax = Math.max(expectedMax, value.length);
            }
            assertThat(array.valueMaxByteSize(), equalTo(expectedMax));
        }
    }

    public void testAppendBytesReferenceChunksAndSlices() {
        try (BytesRefArray array = new BytesRefArray(0, mockBigArrays())) {
            List<BytesRef> expected = new ArrayList<>();
            for (int i = 0; i < 20; i++) {
                byte[] data = randomByteArrayOfLength(between(4, 2 * PageCacheRecycler.BYTE_PAGE_SIZE));
                int split = between(2, data.length - 2);
                BytesReference reference = i % 2 == 0
                    ? new BytesArray(data)
                    : CompositeBytesReference.of(
                        new BytesArray(data, 0, split),
                        BytesArray.EMPTY,
                        new BytesArray(data, split, data.length - split)
                    );
                reference = reference.slice(1, data.length - 2);
                expected.add(BytesRef.deepCopyOf(new BytesRef(data, 1, data.length - 2)));
                array.append(reference);
                Arrays.fill(data, (byte) 0); // The array owns the appended bytes, not the reference's backing pages.
                array.append(BytesArray.EMPTY);
                expected.add(new BytesRef());
            }
            assertEquals(expected.size(), array.size());
            for (int i = 0; i < expected.size(); i++) {
                assertEquals(expected.get(i), array.get(i, new BytesRef()));
            }
        }
    }

    public void testAppendBytesReferenceAllocationsIndependentOfChunking() {
        for (int length : new int[] { 100, PageCacheRecycler.BYTE_PAGE_SIZE, 10 * PageCacheRecycler.BYTE_PAGE_SIZE + 1 }) {
            byte[] data = randomByteArrayOfLength(length);
            // Compare large and small chunks through the iterator path.
            assertEquals(appendAndCountAllocations(data, length / 2), appendAndCountAllocations(data, between(1, 8)));
        }
    }

    private int appendAndCountAllocations(byte[] data, int chunkSize) {
        // Count temporary allocations too; the final retained size can hide repeated growth.
        int[] allocations = new int[1];
        BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService()) {
            @Override
            void adjustBreaker(long delta, boolean isDataAlreadyCreated) {
                if (delta > 0) {
                    allocations[0]++;
                }
                super.adjustBreaker(delta, isDataAlreadyCreated);
            }
        };
        BytesReference[] chunks = new BytesReference[(data.length + chunkSize - 1) / chunkSize];
        for (int i = 0; i < chunks.length; i++) {
            int offset = i * chunkSize;
            chunks[i] = new BytesArray(data, offset, Math.min(chunkSize, data.length - offset));
        }
        var reference = CompositeBytesReference.of(chunks);
        try (BytesRefArray array = new BytesRefArray(0, bigArrays)) {
            array.append(reference);
            assertEquals(1L, array.size());
            assertEquals(new BytesRef(data), array.get(0, new BytesRef()));
        }
        return allocations[0];
    }

    public void testAppendBytesReferenceDoesNotMaterialize() {
        int length = between(2 * PageCacheRecycler.BYTE_PAGE_SIZE, 3 * PageCacheRecycler.BYTE_PAGE_SIZE);
        var reference = new ZeroBytesReference(length) {
            @Override
            public BytesRef toBytesRef() {
                throw new AssertionError("append must consume the chunks without materializing a contiguous copy");
            }
        };
        try (BytesRefArray array = new BytesRefArray(0, mockBigArrays())) {
            array.append(reference);
            assertEquals(1L, array.size());
            assertEquals(new BytesRef(new byte[length]), array.get(0, new BytesRef()));
        }
    }

    public void testAppendPagedBytesCursorSinglePage() {
        try (BytesRefArray array = new BytesRefArray(0, mockBigArrays())) {
            byte[] data = randomByteArrayOfLength(between(1, 100));
            PagedBytesCursor cursor = new PagedBytesCursor();
            cursor.init(data, 0, data.length);
            array.append(cursor);
            assertThat(array.size(), equalTo(1L));
            assertThat(array.get(0, new BytesRef()), equalTo(new BytesRef(data)));
        }
    }

    public void testAppendPagedBytesCursorMultiPage() {
        try (BytesRefArray array = new BytesRefArray(0, mockBigArrays())) {
            int pageSize = between(2, 16);
            int pages = between(2, 4);
            byte[][] pageData = new byte[pages][pageSize];
            byte[] flat = randomByteArrayOfLength(pages * pageSize);
            for (int p = 0; p < pages; p++) {
                System.arraycopy(flat, p * pageSize, pageData[p], 0, pageSize);
            }
            PagedBytesCursor cursor = new PagedBytesCursor();
            cursor.init(pageData, 0, 0, flat.length, false);
            array.append(cursor);
            assertThat(array.size(), equalTo(1L));
            assertThat(array.get(0, new BytesRef()), equalTo(new BytesRef(flat)));
        }
    }

    public void testAppendPagedBytesCursorEmpty() {
        try (BytesRefArray array = new BytesRefArray(0, mockBigArrays())) {
            PagedBytesCursor cursor = new PagedBytesCursor();
            cursor.init(new byte[0], 0, 0);
            array.append(cursor);
            assertThat(array.size(), equalTo(1L));
            assertThat(array.get(0, new BytesRef()), equalTo(new BytesRef()));
        }
    }

    public void testAppendPagedBytesCursorMixed() {
        try (BytesRefArray array = new BytesRefArray(0, mockBigArrays())) {
            int count = between(4, 20);
            BytesRef[] expected = new BytesRef[count];
            PagedBytesCursor cursor = new PagedBytesCursor();
            for (int i = 0; i < count; i++) {
                byte[] data = randomByteArrayOfLength(between(0, 50));
                expected[i] = new BytesRef(data);
                if (randomBoolean()) {
                    array.append(new BytesRef(data));
                } else {
                    cursor.init(data, 0, data.length);
                    array.append(cursor);
                }
            }
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < count; i++) {
                assertThat(array.get(i, scratch), equalTo(expected[i]));
            }
        }
    }

    public void testEmptyEquals() {
        final int pageSize = PageCacheRecycler.PAGE_SIZE_IN_BYTES;
        try (BytesRefArray array = new BytesRefArray(pageSize, mockBigArrays())) {
            var v0 = new BytesRef(randomByteArrayOfLength(pageSize / 2));
            var v1 = new BytesRef(randomByteArrayOfLength(pageSize / 2));
            var empty = new BytesRef();
            array.append(v0);
            array.append(v1);
            array.append(empty);
            assertTrue(array.bytesEqual(0, v0));
            assertTrue(array.bytesEqual(1, v1));
            assertTrue(array.bytesEqual(2, empty));
            assertFalse(array.bytesEqual(0, empty));
            assertFalse(array.bytesEqual(1, empty));
        }
    }

    public void testRandomEquals() {
        final int pageSize = PageCacheRecycler.PAGE_SIZE_IN_BYTES;
        try (BytesRefArray array = new BytesRefArray(randomIntBetween(1, pageSize), mockBigArrays())) {
            int numValues = between(10, 100);
            BytesRef[] values = new BytesRef[numValues];
            for (int i = 0; i < numValues; i++) {
                int length = randomFrom(0, between(1, 1024), pageSize / 2, pageSize, pageSize * 2);
                var value = new BytesRef(length);
                array.append(value);
                values[i] = value;
            }
            for (int i = 0; i < numValues; i++) {
                assertTrue(array.bytesEqual(i, values[i]));
            }
            for (int i = 0; i < numValues; i++) {
                BytesRef other = randomFrom(values);
                if (other.equals(values[i])) {
                    assertTrue(array.bytesEqual(i, other));
                } else {
                    assertFalse(array.bytesEqual(i, other));
                }
            }
        }
    }

    public void testTruncateThenRead() {
        int total = randomIntBetween(2, 50);
        int kept = randomIntBetween(1, total - 1);
        try (BytesRefArray array = new BytesRefArray(total, mockBigArrays())) {
            List<BytesRef> values = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                BytesRef v = new BytesRef(randomAlphaOfLengthBetween(1, 20));
                array.append(v);
                values.add(BytesRef.deepCopyOf(v));
            }
            array.truncateTo(kept);
            assertThat(array.size(), equalTo((long) kept));
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < kept; i++) {
                assertThat(array.get(i, scratch), equalTo(values.get(i)));
            }
        }
    }

    public void testDeepCopy() {
        final int pageSize = PageCacheRecycler.PAGE_SIZE_IN_BYTES;
        final boolean fewValues = randomBoolean();
        final int count = fewValues ? randomIntBetween(0, 20) : randomIntBetween(0, 6000);
        final boolean fixedLength = randomBoolean();
        final int fixed = randomIntBetween(0, 40);
        final List<BytesRef> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            final int length;
            if (fixedLength) {
                length = fixed;
            } else if (fewValues && randomInt(4) == 0) {
                length = randomBoolean() ? randomIntBetween(pageSize - 2, pageSize + 2) : randomIntBetween(0, pageSize * 2);
            } else {
                length = randomIntBetween(0, 40);
            }
            values.add(new BytesRef(randomByteArrayOfLength(length)));
        }
        final long byteHint = randomBoolean() ? 0 : randomIntBetween(1, 1000);
        try (BytesRefArray array = new BytesRefArray(randomIntBetween(0, count + 1), mockBigArrays(), byteHint)) {
            values.forEach(array::append);
            try (BytesRefArray copy = array.deepCopy()) {
                assertThat(copy.size(), equalTo((long) values.size()));
                assertThat(copy.totalBytes(), equalTo(array.totalBytes()));
                BytesRef scratch = new BytesRef();
                for (int i = 0; i < values.size(); i++) {
                    assertThat(copy.get(i, scratch), equalTo(values.get(i)));
                }

                // The copy must not share storage with the original.
                array.truncateTo(0);
                array.append(new BytesRef("changed"));
                for (int i = 0; i < values.size(); i++) {
                    assertThat(copy.get(i, scratch), equalTo(values.get(i)));
                }

                // The copy must stay appendable.
                final List<BytesRef> extra = new ArrayList<>();
                final int extraCount = randomIntBetween(1, 50);
                for (int i = 0; i < extraCount; i++) {
                    BytesRef v = new BytesRef(randomByteArrayOfLength(randomIntBetween(0, 40)));
                    extra.add(v);
                    copy.append(v);
                }
                for (int i = 0; i < extra.size(); i++) {
                    assertThat(copy.get(values.size() + i, scratch), equalTo(extra.get(i)));
                }
            }
        }
    }

    public void testTruncateThenAppend() {
        int total = randomIntBetween(2, 50);
        int kept = randomIntBetween(0, total - 1);
        int extra = randomIntBetween(1, 20);
        try (BytesRefArray array = new BytesRefArray(total, mockBigArrays())) {
            List<BytesRef> expected = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                BytesRef v = new BytesRef(randomAlphaOfLengthBetween(1, 20));
                array.append(v);
                if (i < kept) {
                    expected.add(BytesRef.deepCopyOf(v));
                }
            }
            array.truncateTo(kept);
            for (int i = 0; i < extra; i++) {
                BytesRef v = new BytesRef(randomAlphaOfLengthBetween(1, 20));
                array.append(v);
                expected.add(BytesRef.deepCopyOf(v));
            }
            assertThat(array.size(), equalTo((long) (kept + extra)));
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < expected.size(); i++) {
                assertThat(array.get(i, scratch), equalTo(expected.get(i)));
            }
        }
    }

    public void testTruncateNoOp() {
        int size = randomIntBetween(1, 20);
        try (BytesRefArray array = new BytesRefArray(size, mockBigArrays())) {
            List<BytesRef> values = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                BytesRef v = new BytesRef(randomAlphaOfLengthBetween(1, 20));
                array.append(v);
                values.add(BytesRef.deepCopyOf(v));
            }
            array.truncateTo(size);
            assertThat(array.size(), equalTo((long) size));
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < size; i++) {
                assertThat(array.get(i, scratch), equalTo(values.get(i)));
            }
        }
    }

    public void testTruncateNoOpAtPageBoundary() {
        // Append one entry of exactly PAGE_SIZE_IN_BYTES bytes. After the append the byte stream's
        // currentPagePos == PAGE_SIZE, so size() == PAGE_SIZE. Calling truncateTo(1) passes
        // lastOffset == PAGE_SIZE to Bytes.truncateTo — the boundary that previously computed
        // targetPageIndex == pageCount and threw ArrayIndexOutOfBoundsException.
        int pageSize = PageCacheRecycler.PAGE_SIZE_IN_BYTES;
        try (BytesRefArray array = new BytesRefArray(1, mockBigArrays())) {
            BytesRef v = new BytesRef(new byte[pageSize]);
            array.append(v);
            array.truncateTo(1); // no-op: keep the single entry
            assertThat(array.size(), equalTo(1L));
            BytesRef scratch = new BytesRef();
            assertThat(array.get(0, scratch), equalTo(v));
        }
    }

    public void testTruncateMultiPageRelease() {
        // Fill enough entries to span multiple internal pages, truncate back, verify that
        // all released-page bytes are gone and the kept entries still read correctly.
        int pageSize = PageCacheRecycler.PAGE_SIZE_IN_BYTES;
        int entrySize = pageSize / 2 + 1; // each entry straddles a page boundary
        int total = 6;
        int kept = 2;
        try (BytesRefArray array = new BytesRefArray(total, mockBigArrays())) {
            List<BytesRef> values = new ArrayList<>();
            for (int i = 0; i < total; i++) {
                byte[] data = new byte[entrySize];
                Arrays.fill(data, (byte) i);
                BytesRef v = new BytesRef(data);
                array.append(v);
                values.add(BytesRef.deepCopyOf(v));
            }
            array.truncateTo(kept);
            assertThat(array.size(), equalTo((long) kept));
            BytesRef scratch = new BytesRef();
            for (int i = 0; i < kept; i++) {
                assertThat(array.get(i, scratch), equalTo(values.get(i)));
            }
        }
    }

    public void testAnyBackingRunCoversExactlyTheValueBytes() {
        List<BytesRef> values = new ArrayList<>();
        int target = between(1, PageCacheRecycler.PAGE_SIZE_IN_BYTES * 5);
        int used = 0;
        while (used < target) {
            BytesRef v = new BytesRef(randomAlphaOfLengthBetween(0, 300));
            used += v.length;
            values.add(v);
        }
        try (BytesRefArray array = new BytesRefArray(between(1, 100), mockBigArrays())) {
            ByteArrayOutputStream expected = new ByteArrayOutputStream();
            for (BytesRef v : values) {
                array.append(v);
                expected.write(v.bytes, v.offset, v.length);
            }
            ByteArrayOutputStream seen = new ByteArrayOutputStream();
            // anyBackingRun must see every byte values exactly once (and nothing else)
            assertFalse(array.anyBackingRun((bytes, offset, length) -> {
                seen.write(bytes, offset, length);
                return false;
            }));
            assertArrayEquals(expected.toByteArray(), seen.toByteArray());

            int[] calls = new int[1];
            // values are laid out across the storage pages, and must stop at the first accepting run
            assertTrue(array.anyBackingRun((bytes, offset, length) -> {
                calls[0]++;
                return true;
            }));
            assertThat(calls[0], equalTo(1));
        }
    }

    public void testAnyBackingRunWithNoBytesNeverCallsThePredicate() {
        try (BytesRefArray array = new BytesRefArray(between(1, 100), mockBigArrays())) {
            // With no bytes to look at there are no runs, so the predicate is never called and the answer is false
            assertFalse(array.anyBackingRun((bytes, offset, length) -> { throw new AssertionError("no runs expected"); }));
            int emptyValues = between(1, 20);
            for (int i = 0; i < emptyValues; i++) {
                // empty values should not contribute to any runs
                array.append(new BytesRef());
            }
            assertThat(array.size(), equalTo((long) emptyValues));
            assertFalse(array.anyBackingRun((bytes, offset, length) -> { throw new AssertionError("no runs expected"); }));
        }
    }

    public void testAnyBackingRunFindsASingleMarkerByteAnywhere() {
        int total = PageCacheRecycler.PAGE_SIZE_IN_BYTES * between(1, 4) + between(0, 1000);
        byte marker = (byte) 0xE2;
        int markerAt = between(0, total - 1);
        try (BytesRefArray array = new BytesRefArray(10, mockBigArrays())) {
            int written = 0;
            while (written < total) {
                int len = Math.min(between(1, 200), total - written);
                byte[] b = new byte[len];
                Arrays.fill(b, (byte) 'a');
                if (markerAt >= written && markerAt < written + len) {
                    b[markerAt - written] = marker;
                }
                array.append(new BytesRef(b));
                written += len;
            }
            assertTrue(array.anyBackingRun((bytes, offset, length) -> {
                for (int i = offset; i < offset + length; i++) {
                    if (bytes[i] == marker) {
                        return true;
                    }
                }
                return false;
            }));
        }
    }

    /**
     * Enough entries that the byte storage keeps grabbing fresh pages for the whole run. Only the sub-page first
     * page grows geometrically; past that each page costs one fixed-size allocation. A short run therefore never
     * leaves the geometric phase and allocates only a handful of times, giving the breaker little to trip on.
     */
    private static final int ENTRIES_SPANNING_MANY_PAGES = 2000;

    /**
     * How many fresh arrays a refusal test may go through looking for one pass that both survived construction
     * and saw an append refused. The constructor makes two breaker calls, so roughly one pass in ten is lost
     * before the loop even starts; without the retry those runs would verify nothing and still pass.
     */
    private static final int MAX_PASSES = 100;

    /**
     * Builds an array, or returns {@code null} when the breaker refuses one of the allocations the constructor
     * makes, leaving nothing for the caller to exercise on that pass.
     */
    private BytesRefArray newArrayOrNullIfRefused(BigArrays bigArrays) {
        try {
            return new BytesRefArray(1, bigArrays);
        } catch (CircuitBreakingException e) {
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
            return null;
        }
    }

    public void testAppendDiscardsEntryRefusedByCircuitBreaker() {
        // Tripping at random spreads the interruptions over growing the byte storage, growing the offset tables
        // and the switch away from the fixed-length encoding. Whichever one is interrupted, the array has to
        // look exactly as it did before the refused append and keep accepting entries afterwards.
        CrankyCircuitBreakerService breakerService = new CrankyCircuitBreakerService();
        BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), breakerService, true);
        boolean verified = false;
        for (int attempt = 0; attempt < MAX_PASSES && verified == false; attempt++) {
            BytesRefArray array = newArrayOrNullIfRefused(bigArrays);
            if (array == null) {
                continue;
            }
            List<BytesRef> expected = new ArrayList<>();
            int refusals = 0;
            try (array) {
                for (int i = 0; i < ENTRIES_SPANNING_MANY_PAGES; i++) {
                    BytesRef value = new BytesRef(randomAlphaOfLengthBetween(1, 500));
                    try {
                        array.append(value);
                        expected.add(BytesRef.deepCopyOf(value));
                    } catch (CircuitBreakingException e) {
                        // the entry must be discarded whole, so it is deliberately not added to `expected`
                        assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
                        refusals++;
                    }
                }
                assertThat(array.size(), equalTo((long) expected.size()));
                BytesRef scratch = new BytesRef();
                for (int i = 0; i < expected.size(); i++) {
                    assertThat(array.get(i, scratch), equalTo(expected.get(i)));
                }
                verified = refusals > 0;
            }
        }
        assertThat("no pass ever saw an append refused", verified, equalTo(true));
        assertThat(breakerService.getBreaker(CircuitBreaker.REQUEST).getUsed(), equalTo(0L));
    }

    public void testAppendCursorDiscardsEntryRefusedByCircuitBreaker() {
        assertChunkedAppendDiscardsEntryRefusedByCircuitBreaker(false);
    }

    public void testAppendBytesReferenceDiscardsEntryRefusedByCircuitBreaker() {
        assertChunkedAppendDiscardsEntryRefusedByCircuitBreaker(true);
    }

    private void assertChunkedAppendDiscardsEntryRefusedByCircuitBreaker(boolean bytesReference) {
        // Chunked overloads must discard the entire entry even when copying a later chunk trips the breaker.
        CrankyCircuitBreakerService breakerService = new CrankyCircuitBreakerService();
        BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), breakerService, true);
        PagedBytesCursor cursor = new PagedBytesCursor();
        boolean verified = false;
        for (int attempt = 0; attempt < MAX_PASSES && verified == false; attempt++) {
            BytesRefArray array = newArrayOrNullIfRefused(bigArrays);
            if (array == null) {
                continue;
            }
            List<BytesRef> expected = new ArrayList<>();
            int refusals = 0;
            try (array) {
                for (int i = 0; i < ENTRIES_SPANNING_MANY_PAGES; i++) {
                    byte[] data = randomByteArrayOfLength(between(1, 500));
                    cursor.init(data, 0, data.length);
                    try {
                        if (bytesReference) {
                            int split = data.length / 2;
                            array.append(
                                CompositeBytesReference.of(new BytesArray(data, 0, split), new BytesArray(data, split, data.length - split))
                            );
                        } else {
                            array.append(cursor);
                        }
                        expected.add(new BytesRef(data));
                    } catch (CircuitBreakingException e) {
                        // The entry must be discarded whole, including chunks already copied before the refusal.
                        assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
                        refusals++;
                    }
                }
                assertThat(array.size(), equalTo((long) expected.size()));
                BytesRef scratch = new BytesRef();
                for (int i = 0; i < expected.size(); i++) {
                    assertThat(array.get(i, scratch), equalTo(expected.get(i)));
                }
                verified = refusals > 0;
            }
        }
        assertThat("no pass ever saw an append refused", verified, equalTo(true));
        assertThat(breakerService.getBreaker(CircuitBreaker.REQUEST).getUsed(), equalTo(0L));
    }

    public void testRefusedFirstAppendLeavesArrayEmpty() {
        // The very first append is the only one that can install the fixed-length encoding, and rolling it back
        // has to uninstall it: an array left claiming a length it never stored reports that length as its
        // largest entry even though it holds none. The initial byte storage is only 3 bytes wide, so any longer
        // entry has to grow it and can therefore be refused.
        CrankyCircuitBreakerService breakerService = new CrankyCircuitBreakerService();
        BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), breakerService, true);
        // The breaker only trips now and then, so keep making fresh arrays until a first append is refused.
        boolean refused = false;
        for (int attempt = 0; attempt < 500 && refused == false; attempt++) {
            try (BytesRefArray array = new BytesRefArray(1, bigArrays)) {
                try {
                    array.append(new BytesRef(randomAlphaOfLengthBetween(4, 100)));
                } catch (CircuitBreakingException e) {
                    refused = true;
                    assertThat(array.size(), equalTo(0L));
                    assertThat(array.valueMaxByteSize(), equalTo(0));
                }
            } catch (CircuitBreakingException e) {
                // constructing the array can trip too, which leaves no array to inspect
                assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
            }
        }
        assertThat("no first append was ever refused", refused, equalTo(true));
        assertThat(breakerService.getBreaker(CircuitBreaker.REQUEST).getUsed(), equalTo(0L));
    }

    public void testAppendDiscardsFixedLengthEntryRefusedByCircuitBreaker() {
        // Entries of a constant length keep the array on its implicit fixed-length encoding, where a refused
        // append records no offset of its own but still has to give back the byte range it reserved. A closing
        // entry of a different length then forces the switch to explicit offset tables, which is what turns any
        // byte range left over from a refusal into entries that read back wrong.
        CrankyCircuitBreakerService breakerService = new CrankyCircuitBreakerService();
        BigArrays bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), breakerService, true);
        int fixedLength = between(200, 500);
        boolean verified = false;
        for (int attempt = 0; attempt < MAX_PASSES && verified == false; attempt++) {
            BytesRefArray array = newArrayOrNullIfRefused(bigArrays);
            if (array == null) {
                continue;
            }
            List<BytesRef> expected = new ArrayList<>();
            int refusals = 0;
            try (array) {
                for (int i = 0; i < ENTRIES_SPANNING_MANY_PAGES; i++) {
                    BytesRef value = new BytesRef(randomAlphaOfLength(fixedLength));
                    try {
                        array.append(value);
                        expected.add(BytesRef.deepCopyOf(value));
                    } catch (CircuitBreakingException e) {
                        // the entry must be discarded whole, so it is deliberately not added to `expected`
                        assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
                        refusals++;
                    }
                }
                // Force the switch to explicit offset tables so that it is guaranteed to happen and to see
                // whatever state the rolled-back appends left behind. Retry until the breaker lets it through.
                BytesRef odd = new BytesRef(randomAlphaOfLength(fixedLength + 1));
                boolean appended = false;
                while (appended == false) {
                    try {
                        array.append(odd);
                        appended = true;
                    } catch (CircuitBreakingException e) {
                        assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
                    }
                }
                expected.add(BytesRef.deepCopyOf(odd));

                assertThat(array.size(), equalTo((long) expected.size()));
                BytesRef scratch = new BytesRef();
                for (int i = 0; i < expected.size(); i++) {
                    assertThat(array.get(i, scratch), equalTo(expected.get(i)));
                }
                verified = refusals > 0;
            }
        }
        assertThat("no pass ever saw an append refused", verified, equalTo(true));
        assertThat(breakerService.getBreaker(CircuitBreaker.REQUEST).getUsed(), equalTo(0L));
    }

    public void testUseAfterClose() {
        int size = randomIntBetween(1, 16 * 1024);
        boolean fixedLength = randomBoolean();
        BytesRefArray array = new BytesRefArray(randomIntBetween(0, size), mockBigArrays());
        for (int i = 0; i < size; i++) {
            var value = new BytesRef(randomByteArrayOfLength(fixedLength ? 10 : between(1, 20)));
            array.append(value);
        }
        array.close();
        BytesRef scratch = new BytesRef();
        int id = randomIntBetween(0, size - 1);
        expectThrows(NullPointerException.class, () -> array.get(id, scratch));
        BytesRef newValue = new BytesRef(randomByteArrayOfLength(fixedLength ? 10 : between(1, 20)));
        expectThrows(NullPointerException.class, () -> array.append(newValue));
    }

    private static BigArrays mockBigArrays() {
        return new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService());
    }

    private void assertEquality(BytesRefArray original, BytesRefArray copy) {
        BytesRef scratch = new BytesRef();
        BytesRef scratch2 = new BytesRef();

        assertEquals(original.size(), copy.size());

        // check that all keys of original can be found in the copy
        for (int i = 0; i < original.size(); ++i) {
            original.get(i, scratch);
            copy.get(i, scratch2);
            assertEquals(Integer.toString(i), scratch, scratch2);
        }
    }
}
