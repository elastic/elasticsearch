/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport.limits;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.BufferedStreamOutput;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.Text;

import java.io.IOException;
import java.io.OutputStream;
import java.util.Arrays;

import static org.hamcrest.Matchers.containsString;

/**
 * Tests that the fast paths of the {@link StreamOutput} implementations which write into a fixed-size buffer correctly detect that a
 * very large value does not fit in the space remaining in the buffer. These fast paths compute the worst-case serialized size of the
 * value up-front, and if that computation overflows an {@code int} then they wrongly conclude that the value fits and run off the end of
 * the buffer.
 * <p>
 * The tests use random lengths anywhere up to the longest value that serializes to less than 2GiB, since the stream must handle any such
 * value correctly, but choose lengths near the problematic ones (see {@link #randomLength}) much more often than a uniform distribution
 * would. Triggering the overflow needs a string of hundreds of millions of characters, or an array of hundreds of millions of
 * ints, which is far more than the heap of a typical unit test can hold. Hence these tests live in their own project which runs with a
 * larger heap.
 */
public class StreamOutputLimitsTests extends ESTestCase {

    /**
     * The longest array that Java can allocate: it cannot allocate an array of {@code Integer.MAX_VALUE} or {@code Integer.MAX_VALUE - 1}
     * elements. This also limits the length of a string, since a string is backed by an array of bytes.
     */
    private static final int MAX_ARRAY_LENGTH = Integer.MAX_VALUE - 2;

    /**
     * The longest {@code int[]} that is safe to allocate: one that takes up half of the heap, which leaves plenty of room for the
     * contiguous allocation that a huge array needs, and for everything else that these tests allocate.
     */
    private static final int MAX_TESTABLE_ARRAY_LENGTH = (int) Math.min(
        MAX_ARRAY_LENGTH,
        Runtime.getRuntime().maxMemory() / 2 / Integer.BYTES
    );

    /**
     * The most bytes that a {@link RecyclerBytesStreamOutput} will hold: the largest multiple of the page size that is less than
     * {@code Integer.MAX_VALUE}. Writing more than this is rejected with an {@link IllegalArgumentException}.
     */
    private static final int MAX_RECYCLER_SERIALIZED_LENGTH = Integer.MAX_VALUE - (Integer.MAX_VALUE % PageCacheRecycler.BYTE_PAGE_SIZE);

    /**
     * Where the worst-case size of a string, computed in {@code int} arithmetic, first overflows: {@code 1 + 5 + 3 * length} is the
     * worst-case number of bytes needed to write an optional or generic string (a leading byte, a vInt length prefix of up to 5 bytes, and
     * up to 3 bytes per char).
     */
    private static final Hotspot STRING_OVERFLOW_THRESHOLD = new Hotspot((Integer.MAX_VALUE - 6) / 3 + 1, -8, 8);

    /**
     * Where {@code 3 * length} wraps around to just below zero, so that the worst-case size computed in {@code int} arithmetic is a tiny
     * <em>positive</em> number: not just an overflow into negative territory, but one that also fools a check which assumes that overflow
     * always gives a negative result. The window is as wide as the largest buffer used in these tests.
     */
    private static final Hotspot STRING_WRAPS_TO_SMALL_POSITIVE = new Hotspot((int) ((1L << 32) / 3), -2, 5000);

    /**
     * Where the worst-case size of an array of vInts, {@code (1 + length) * 5}, first overflows. (The point at which it wraps to a small
     * positive number, about 859 million, is not tested because the array would take 3.4GiB, which does not reliably fit in a 4GiB heap.)
     */
    private static final Hotspot ARRAY_OVERFLOW_THRESHOLD = new Hotspot(Integer.MAX_VALUE / 5, -8, 8);

    /**
     * A length at which a bug is particularly likely, as a range of offsets from a central value.
     */
    private record Hotspot(int center, int minOffset, int maxOffset) {}

    /**
     * A random length between 0 and {@code max}. Roughly a quarter of the time this is uniformly distributed, and otherwise it is one of
     * the lengths that is more likely to expose a bug: very short, as long as possible, or near one of the {@code hotspots}.
     */
    private int randomLength(int max, Hotspot... hotspots) {
        return switch (between(0, 3)) {
            case 0 -> between(0, max);
            case 1 -> between(0, Math.min(max, 64));
            case 2 -> max - between(0, Math.min(max, 64));
            case 3 -> {
                final var hotspot = randomFrom(hotspots);
                final long length = (long) hotspot.center() + between(hotspot.minOffset(), hotspot.maxOffset());
                yield (int) Math.max(0, Math.min(max, length));
            }
            default -> throw new AssertionError();
        };
    }

    /**
     * The ways of writing a string, and whether each writes a single byte before the length prefix.
     */
    private enum StringWriter {
        PLAIN(false) {
            @Override
            void write(StreamOutput out, String str) throws IOException {
                out.writeString(str);
            }
        },
        OPTIONAL(true) {
            @Override
            void write(StreamOutput out, String str) throws IOException {
                out.writeOptionalString(str);
            }
        },
        GENERIC(true) {
            @Override
            void write(StreamOutput out, String str) throws IOException {
                out.writeGenericString(str);
            }
        };

        final boolean hasPrefixByte;

        StringWriter(boolean hasPrefixByte) {
            this.hasPrefixByte = hasPrefixByte;
        }

        abstract void write(StreamOutput out, String str) throws IOException;

        int headerLength(int charCount) {
            return (hasPrefixByte ? 1 : 0) + vIntLength(charCount);
        }
    }

    private static int vIntLength(int value) {
        return (Integer.SIZE - Integer.numberOfLeadingZeros(value | 1) + 6) / 7;
    }

    /**
     * A char to fill the test strings with, taking 1, 2 or 3 bytes in UTF-8.
     */
    private char randomFillChar() {
        return switch (between(1, 3)) {
            case 1 -> randomAlphaOfLength(1).charAt(0);
            case 2 -> (char) between(0x80, 0x7FF);
            case 3 -> (char) between(0x800, 0xD7FF);
            default -> throw new AssertionError();
        };
    }

    private static int utf8Length(char c) {
        return c < 0x80 ? 1 : c < 0x800 ? 2 : 3;
    }

    /**
     * The longest string of the given char that can exist: a string of chars that are all at most {@code 0xFF} takes one byte per char
     * in memory, but any other char makes the string take two bytes per char.
     */
    private static int maxExistingStringLength(char c) {
        return MAX_ARRAY_LENGTH / (c <= 0xFF ? 1 : 2);
    }

    /**
     * The longest string of the given char that serializes to at most {@code maxSerializedLength} bytes including the header, and which can
     * exist.
     */
    private static int maxLegalCharCount(char c, int maxSerializedLength) {
        return Math.min((maxSerializedLength - 6) / utf8Length(c), maxExistingStringLength(c));
    }

    public void testBufferedStreamOutputWriteString() throws IOException {
        final char c = randomFillChar();
        final int charCount = randomLength(
            maxLegalCharCount(c, Integer.MAX_VALUE),
            STRING_OVERFLOW_THRESHOLD,
            STRING_WRAPS_TO_SMALL_POSITIVE
        );
        final var str = String.valueOf(c).repeat(charCount);
        for (var writer : StringWriter.values()) {
            final var buffer = new GuardedBuffer(between(16, 8192));
            try (var out = new BufferedStreamOutput(OutputStream.nullOutputStream(), buffer.bytesRef())) {
                writer.write(out, str);
                assertEquals(writer.headerLength(charCount) + (long) charCount * utf8Length(c), out.position());
            }
            buffer.assertGuardsIntact();
        }
    }

    public void testBufferedStreamOutputWriteVIntArray() throws IOException {
        // elements which all take the same number of bytes
        final int bytesPerElement = between(1, 5);
        final int element = switch (bytesPerElement) {
            case 1 -> between(0, (1 << 7) - 1);
            case 2 -> between(1 << 7, (1 << 14) - 1);
            case 3 -> between(1 << 14, (1 << 21) - 1);
            case 4 -> between(1 << 21, (1 << 28) - 1);
            // negative values also take 5 bytes
            case 5 -> randomBoolean() ? between(1 << 28, Integer.MAX_VALUE) : between(Integer.MIN_VALUE, -1);
            default -> throw new AssertionError("unexpected " + bytesPerElement);
        };
        assertEquals(bytesPerElement, vIntLength(element));

        final int maxLegalLength = (Integer.MAX_VALUE - 5) / bytesPerElement;
        final var values = new int[randomLength(Math.min(maxLegalLength, MAX_TESTABLE_ARRAY_LENGTH), ARRAY_OVERFLOW_THRESHOLD)];
        Arrays.fill(values, element);

        final var buffer = new GuardedBuffer(between(16, 8192));
        try (var out = new BufferedStreamOutput(OutputStream.nullOutputStream(), buffer.bytesRef())) {
            out.writeVIntArray(values);
            assertEquals(vIntLength(values.length) + (long) values.length * bytesPerElement, out.position());
        }
        buffer.assertGuardsIntact();
    }

    public void testRecyclerBytesStreamOutputWriteString() throws IOException {
        final char c = randomFillChar();
        final int charCount = randomLength(
            maxLegalCharCount(c, MAX_RECYCLER_SERIALIZED_LENGTH),
            STRING_OVERFLOW_THRESHOLD,
            STRING_WRAPS_TO_SMALL_POSITIVE
        );
        final var str = String.valueOf(c).repeat(charCount);
        for (var writer : StringWriter.values()) {
            try (var recycler = new GuardedPageRecycler(); var out = new RecyclerBytesStreamOutput(recycler)) {
                writer.write(out, str);
                assertEquals(writer.headerLength(charCount) + (long) charCount * utf8Length(c), out.position());
            }
        }
    }

    /**
     * The longest string of the given char that can be written as a {@link Text}, which is limited by the longest string that can exist and
     * by the fact that the length of its UTF-8 encoding is an {@code int}.
     */
    private static int maxTextCharCount(char c) {
        return Math.min(maxExistingStringLength(c), Integer.MAX_VALUE / utf8Length(c));
    }

    /**
     * The shortest {@link Text} for which adding the 4-byte length prefix to the length of the UTF-8 encoding overflows an {@code int}.
     */
    private static Hotspot textOverflowThreshold(char c) {
        return new Hotspot(Math.ceilDiv(Integer.MAX_VALUE - 3, utf8Length(c)), -8, 8);
    }

    /**
     * The longest {@link Text} that a {@link RecyclerBytesStreamOutput} will hold, including its 4-byte length prefix.
     */
    private static Hotspot textRecyclerLimit(char c) {
        return new Hotspot((MAX_RECYCLER_SERIALIZED_LENGTH - Integer.BYTES) / utf8Length(c), -8, 8);
    }

    public void testBufferedStreamOutputWriteText() throws IOException {
        final char c = randomFillChar();
        final int charCount = randomLength(maxTextCharCount(c), textOverflowThreshold(c));
        final var text = new Text(String.valueOf(c).repeat(charCount));
        final var buffer = new GuardedBuffer(between(16, 8192));
        try (var out = new BufferedStreamOutput(OutputStream.nullOutputStream(), buffer.bytesRef())) {
            out.writeText(text);
            assertEquals(Integer.BYTES + (long) charCount * utf8Length(c), out.position());
        }
        buffer.assertGuardsIntact();
    }

    public void testRecyclerBytesStreamOutputWriteText() throws IOException {
        final char c = randomFillChar();
        final int charCount = randomLength(maxTextCharCount(c), textOverflowThreshold(c), textRecyclerLimit(c));
        final var text = new Text(String.valueOf(c).repeat(charCount));
        final long serializedLength = Integer.BYTES + (long) charCount * utf8Length(c);
        try (var recycler = new GuardedPageRecycler(); var out = new RecyclerBytesStreamOutput(recycler)) {
            if (serializedLength <= MAX_RECYCLER_SERIALIZED_LENGTH) {
                out.writeText(text);
                assertEquals(serializedLength, out.position());
            } else {
                // too long for this stream to hold, which must be rejected cleanly rather than by running off the end of a page
                final var e = expectThrows(IllegalArgumentException.class, () -> out.writeText(text));
                assertThat(e.getMessage(), containsString("cannot hold more than 2GB of data"));
            }
        }
    }

    /**
     * A buffer which sits in the middle of a slightly larger array, flanked by guard bytes, so that a write just past either end of the
     * buffer is detected even though it stays within the underlying array.
     */
    private static class GuardedBuffer {
        private static final int GUARD_LENGTH = 32;
        private static final byte GUARD_BYTE = (byte) 0xAB;

        private final byte[] pool;
        private final int length;

        GuardedBuffer(int length) {
            this.length = length;
            this.pool = new byte[GUARD_LENGTH + length + GUARD_LENGTH];
            Arrays.fill(pool, 0, GUARD_LENGTH, GUARD_BYTE);
            Arrays.fill(pool, GUARD_LENGTH + length, pool.length, GUARD_BYTE);
        }

        BytesRef bytesRef() {
            return new BytesRef(pool, GUARD_LENGTH, length);
        }

        void assertGuardsIntact() {
            assertGuardIntact(0);
            assertGuardIntact(GUARD_LENGTH + length);
        }

        private void assertGuardIntact(int from) {
            for (int i = from; i < from + GUARD_LENGTH; i++) {
                assertEquals("guard byte at " + i + " was overwritten", GUARD_BYTE, pool[i]);
            }
        }
    }

    /**
     * A {@link Recycler} which hands out the same {@link GuardedBuffer} page every time, so that writing hundreds of megabytes needs only a
     * single page of memory. The contents of the pages are therefore meaningless, but the guards are checked each time a page is released.
     */
    private static class GuardedPageRecycler implements Recycler<BytesRef>, Releasable {
        private final GuardedBuffer buffer = new GuardedBuffer(PageCacheRecycler.BYTE_PAGE_SIZE);
        private int activePageCount;

        @Override
        public V<BytesRef> obtain() {
            activePageCount += 1;
            final var page = buffer.bytesRef();
            return new V<>() {
                @Override
                public BytesRef v() {
                    return page;
                }

                @Override
                public boolean isRecycled() {
                    return false;
                }

                @Override
                public void close() {
                    buffer.assertGuardsIntact();
                    activePageCount -= 1;
                }
            };
        }

        @Override
        public int pageSize() {
            return PageCacheRecycler.BYTE_PAGE_SIZE;
        }

        @Override
        public void close() {
            assertEquals("pages not released", 0, activePageCount);
        }
    }
}
