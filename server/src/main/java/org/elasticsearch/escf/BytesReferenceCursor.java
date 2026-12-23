/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.util.ByteUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Reads a {@link BytesReference} by position while keeping the page it last read from at hand. The random-access getters of a
 * {@link BytesReference} look up the page of every read again, which for a {@link CompositeBytesReference} is a binary search
 * and two virtual calls; a cursor only looks a page up when a read leaves the current one, which a reader that moves forward
 * does once per page. Reads may go backwards too, at the cost of a page lookup.
 *
 * <p>This is a single final class for every kind of {@link BytesReference}, so a read never makes a virtual call: within the
 * current page it is a bounds check and a read from the page's array, small enough for the JIT to inline anywhere. The page
 * changes in a separate method, as do the values that span two pages.
 *
 * <p>The pages are gathered once into {@link Pages}, which any number of cursors share; a cursor is cheap to make and to
 * {@link #copy()}.
 */
final class BytesReferenceCursor {

    private static final ValueLayout.OfFloat LE_FLOAT = ValueLayout.JAVA_FLOAT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);

    /** The non-empty pages of a {@link BytesReference}, gathered once and shared by every cursor over it. */
    static final class Pages {

        private static final Pages EMPTY = new Pages(new BytesRef[0], new int[] { 0 });

        private final BytesRef[] pages;
        /** The position of the first byte of each page, followed by the length of the whole reference. */
        private final int[] starts;

        private Pages(BytesRef[] pages, int[] starts) {
            this.pages = pages;
            this.starts = starts;
        }

        static Pages of(BytesReference bytes) {
            if (bytes.length() == 0) {
                return EMPTY;
            }
            if (bytes.hasArray()) {
                return new Pages(
                    new BytesRef[] { new BytesRef(bytes.array(), bytes.arrayOffset(), bytes.length()) },
                    new int[] { 0, bytes.length() }
                );
            }
            final List<BytesRef> pages = new ArrayList<>();
            try {
                final BytesRefIterator iterator = bytes.iterator();
                for (BytesRef page = iterator.next(); page != null; page = iterator.next()) {
                    if (page.length > 0) {
                        // iterators may reuse the ref they return, as PagedBytesReference's does
                        pages.add(new BytesRef(page.bytes, page.offset, page.length));
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            final int[] starts = new int[pages.size() + 1];
            for (int i = 0; i < pages.size(); i++) {
                starts[i + 1] = starts[i] + pages.get(i).length;
            }
            assert starts[pages.size()] == bytes.length() : "pages hold " + starts[pages.size()] + " bytes of " + bytes.length();
            return new Pages(pages.toArray(new BytesRef[0]), starts);
        }

        /** The number of bytes. */
        int length() {
            return starts[pages.length];
        }

        /** A new cursor over the pages. */
        BytesReferenceCursor cursor() {
            return new BytesReferenceCursor(this);
        }
    }

    private final Pages pages;
    /** The array of the current page, or an empty array when there are no pages. */
    private byte[] bytes = BytesRef.EMPTY_BYTES;
    /** The index in {@link #bytes} of the current page's first byte. */
    private int offset;
    /** The position of the current page's first byte. */
    private int start;
    /** The number of bytes in the current page. */
    private int length;
    private int page = -1;
    /** Holds the last value that spanned pages and was read without retaining it; every such read overwrites it. */
    private byte[] spanningBytes = BytesRef.EMPTY_BYTES;

    private BytesReferenceCursor(Pages pages) {
        this.pages = pages;
        // starting on the first page keeps a reference of a single page from ever leaving the inlined reads
        if (pages.pages.length > 0) {
            setPage(0);
        }
    }

    private BytesReferenceCursor(BytesReferenceCursor other) {
        this.pages = other.pages;
        this.bytes = other.bytes;
        this.offset = other.offset;
        this.start = other.start;
        this.length = other.length;
        this.page = other.page;
    }

    /** A cursor over the same pages that starts at the page this one is at and moves on its own, sharing no buffer with it. */
    BytesReferenceCursor copy() {
        return new BytesReferenceCursor(this);
    }

    /** The little-endian int of the four bytes at {@code position}. */
    int getIntLE(int position) {
        final int i = position - start;
        if (i >= 0 && i <= length - Integer.BYTES) {
            return ByteUtils.readIntLE(bytes, offset + i);
        }
        return (int) readLESpanning(position, Integer.BYTES);
    }

    /** The little-endian long of the eight bytes at {@code position}. */
    long getLongLE(int position) {
        final int i = position - start;
        if (i >= 0 && i <= length - Long.BYTES) {
            return ByteUtils.readLongLE(bytes, offset + i);
        }
        return readLESpanning(position, Long.BYTES);
    }

    /**
     * The {@code count} bytes at {@code position}, in {@code scratch}, which is repointed at them and returned. The bytes must not
     * be modified. They are the page's own when they lie within one page; bytes that span pages are copied together.
     *
     * @param retainValues {@code true} to give bytes that span pages an array of their own, so that they stay valid as long as the
     *                     underlying reference does; {@code false} to put them in a buffer of this cursor instead, which saves the
     *                     allocation but leaves them valid only until the next call
     */
    BytesRef bytesRef(int position, int count, BytesRef scratch, boolean retainValues) {
        final int i = position - start;
        // a negative count would pass the bounds check, so it is left to the range check of the out-of-line path
        if (count >= 0 && i >= 0 && i <= length - count) {
            scratch.bytes = bytes;
            scratch.offset = offset + i;
            scratch.length = count;
            return scratch;
        }
        return bytesRefSpanning(position, count, scratch, retainValues);
    }

    /**
     * Reads the {@code dst.length} little-endian floats starting at {@code position} into {@code dst}, copying the whole slots of a
     * page in bulk, a plain memory copy on little-endian machines.
     */
    void readFloatsLE(int position, float[] dst) {
        checkRange(position, Math.multiplyExact(dst.length, Float.BYTES));
        int i = 0;
        while (i < dst.length) {
            final int at = position + i * Float.BYTES;
            moveTo(at);
            final int whole = Math.min(dst.length - i, (length - (at - start)) / Float.BYTES);
            if (whole == 0) {
                // the slot spans pages
                dst[i++] = Float.intBitsToFloat((int) readLESpanning(at, Float.BYTES));
                continue;
            }
            MemorySegment.copy(MemorySegment.ofArray(bytes), LE_FLOAT, offset + at - start, dst, i, whole);
            i += whole;
        }
    }

    private long readLESpanning(int position, int count) {
        checkRange(position, count);
        moveTo(position);
        // the value lies within the page the read moved to
        if (position - start <= length - count) {
            return count == Long.BYTES
                ? ByteUtils.readLongLE(bytes, offset + position - start)
                : ByteUtils.readIntLE(bytes, offset + position - start);
        }
        // the value spans pages, so assemble it byte by byte
        long value = 0;
        for (int b = 0; b < count; b++) {
            moveTo(position + b);
            value |= (bytes[offset + position + b - start] & 0xFFL) << (8 * b);
        }
        return value;
    }

    private BytesRef bytesRefSpanning(int position, int count, BytesRef scratch, boolean retainValues) {
        checkRange(position, count);
        // no bytes to point at, which may be at the very end of the reference, past every page
        if (count == 0) {
            scratch.bytes = BytesRef.EMPTY_BYTES;
            scratch.offset = 0;
            scratch.length = 0;
            return scratch;
        }
        moveTo(position);
        // the value lies within the page the read moved to
        if (position - start <= length - count) {
            scratch.bytes = bytes;
            scratch.offset = offset + position - start;
            scratch.length = count;
            return scratch;
        }
        // the value spans pages, so copy it together, into an array of its own if the caller may hold on to it
        final byte[] copy;
        if (retainValues) {
            copy = new byte[count];
        } else {
            copy = spanningBytes = ArrayUtil.growNoCopy(spanningBytes, count);
        }
        int copied = 0;
        while (copied < count) {
            moveTo(position + copied);
            final int from = position + copied - start;
            final int n = Math.min(count - copied, length - from);
            System.arraycopy(bytes, offset + from, copy, copied, n);
            copied += n;
        }
        scratch.bytes = copy;
        scratch.offset = 0;
        scratch.length = count;
        return scratch;
    }

    /** Makes the page holding {@code position}, which is within the reference, the current one. */
    private void moveTo(int position) {
        if (position >= start && position < start + length) {
            return;
        }
        final int[] starts = pages.starts;
        int p = page + 1;
        if (p >= pages.pages.length || position < starts[p] || position >= starts[p + 1]) {
            // not the next page, so look it up
            p = Arrays.binarySearch(starts, 0, pages.pages.length, position);
            if (p < 0) {
                p = -p - 2;
            }
        }
        setPage(p);
    }

    private void setPage(int p) {
        final BytesRef current = pages.pages[p];
        page = p;
        bytes = current.bytes;
        offset = current.offset;
        start = pages.starts[p];
        length = current.length;
    }

    private void checkRange(int position, int count) {
        if (position < 0 || count < 0 || position > pages.length() - count) {
            throw new IndexOutOfBoundsException(
                "cannot read [" + count + "] bytes at [" + position + "] of a reference of [" + pages.length() + "] bytes"
            );
        }
    }
}
