/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.io.stream;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Objects;

/**
 * A @link {@link StreamOutput} that uses {@link Recycler.V<BytesRef>} to acquire pages of bytes, which
 * avoids frequent reallocation &amp; copying of the internal data. When {@link #close()} is called,
 * the bytes will be released.
 */
public class RecyclerBytesStreamOutput extends BytesStream implements Releasable {

    static final VarHandle VH_BE_INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);
    static final VarHandle VH_LE_INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    static final VarHandle VH_BE_LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    static final VarHandle VH_LE_LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private final ArrayList<Recycler.V<BytesRef>> pages = new ArrayList<>();
    private final Recycler<BytesRef> recycler;
    private final int pageSize;
    private int pageIndex = -1;
    private int currentCapacity = 0;
    private int currentPageOffset;

    public RecyclerBytesStreamOutput(Recycler<BytesRef> recycler) {
        this.recycler = recycler;
        this.pageSize = recycler.pageSize();
        this.currentPageOffset = pageSize;
    }

    @Override
    public long position() {
        return ((long) pageSize * pageIndex) + currentPageOffset;
    }

    @Override
    public void writeByte(byte b) {
        int currentPageOffset = this.currentPageOffset;
        if (1 > (pageSize - currentPageOffset)) {
            ensureCapacity(1);
            currentPageOffset = 0;
        }
        BytesRef currentPage = pages.get(pageIndex).v();
        currentPage.bytes[currentPage.offset + currentPageOffset] = b;
        this.currentPageOffset = currentPageOffset + 1;
    }

    @Override
    public void writeBytes(byte[] b, int offset, int length) {
        // nothing to copy
        if (length == 0) {
            return;
        }

        Objects.checkFromIndexSize(offset, length, b.length);

        // get enough pages for new size
        final int pageSize = this.pageSize;
        int currentPageOffset = this.currentPageOffset;
        if (length > pageSize - currentPageOffset) {
            ensureCapacity(length);
            currentPageOffset = this.currentPageOffset;
        }

        // bulk copy
        int bytesToCopy = length;
        int srcOff = offset;
        int j = 0;
        while (true) {
            BytesRef currentPage = pages.get(pageIndex + j).v();
            int toCopyThisLoop = Math.min(pageSize - currentPageOffset, bytesToCopy);
            System.arraycopy(b, srcOff, currentPage.bytes, currentPage.offset + currentPageOffset, toCopyThisLoop);
            srcOff += toCopyThisLoop;
            bytesToCopy -= toCopyThisLoop;
            if (bytesToCopy > 0) {
                currentPageOffset = 0;
            } else {
                currentPageOffset += toCopyThisLoop;
                break;
            }
            j++;
        }
        this.currentPageOffset = currentPageOffset;

        // advance
        pageIndex += j;
    }

    @Override
    public void writeInt(int i) throws IOException {
        final int currentPageOffset = this.currentPageOffset;
        if (4 > (pageSize - currentPageOffset)) {
            super.writeInt(i);
        } else {
            BytesRef currentPage = pages.get(pageIndex).v();
            VH_BE_INT.set(currentPage.bytes, currentPage.offset + currentPageOffset, i);
            this.currentPageOffset = currentPageOffset + 4;
        }
    }

    @Override
    public void writeIntLE(int i) throws IOException {
        if (4 > (pageSize - currentPageOffset)) {
            super.writeIntLE(i);
        } else {
            BytesRef currentPage = pages.get(pageIndex).v();
            VH_LE_INT.set(currentPage.bytes, currentPage.offset + currentPageOffset, i);
            currentPageOffset += 4;
        }
    }

    @Override
    public void writeLong(long i) throws IOException {
        final int currentPageOffset = this.currentPageOffset;
        if (8 > (pageSize - currentPageOffset)) {
            super.writeLong(i);
        } else {
            BytesRef currentPage = pages.get(pageIndex).v();
            VH_BE_LONG.set(currentPage.bytes, currentPage.offset + currentPageOffset, i);
            this.currentPageOffset = currentPageOffset + 8;
        }
    }

    @Override
    public void writeLongLE(long i) throws IOException {
        if (8 > (pageSize - currentPageOffset)) {
            super.writeLongLE(i);
        } else {
            BytesRef currentPage = pages.get(pageIndex).v();
            VH_LE_LONG.set(currentPage.bytes, currentPage.offset + currentPageOffset, i);
            currentPageOffset += 8;
        }
    }

    @Override
    public void writeWithSizePrefix(Writeable writeable) throws IOException {
        // TODO: do this without copying the bytes from tmp by calling writeBytes and just use the pages in tmp directly through
        // manipulation of the offsets on the pages after writing to tmp. This will require adjustments to the places in this class
        // that make assumptions about the page size
        try (RecyclerBytesStreamOutput tmp = new RecyclerBytesStreamOutput(recycler)) {
            tmp.setTransportVersion(getTransportVersion());
            writeable.writeTo(tmp);
            int size = tmp.size();
            writeVInt(size);
            int tmpPage = 0;
            while (size > 0) {
                final Recycler.V<BytesRef> p = tmp.pages.get(tmpPage);
                final BytesRef b = p.v();
                final int writeSize = Math.min(size, b.length);
                writeBytes(b.bytes, b.offset, writeSize);
                tmp.pages.set(tmpPage, null).close();
                size -= writeSize;
                tmpPage++;
            }
        }
    }

    <<<<<<<HEAD=======

    /**
     * Attempt to get one page to perform a write directly into the page. The page will only be returned if the requested bytes can fit.
     * If requested bytes cannot fit, null will be returned. This will advance the current position in the stream.
     *
     * @param bytes the number of bytes for the single write
     * @return a direct page if there is enough space in current page, otherwise null
     */
    public BytesRef tryGetPageForWrite(int bytes) {
        final int currentOffset = this.currentOffset;
        if (bytes <= maxOffset - currentOffset) {
            this.currentOffset = currentOffset + bytes;
            return new BytesRef(this.currentBufferPool, currentOffset, bytes);
        } else {
            return null;
        }
    }

    /**
     * Gives back the last {@code bytes} of the space just taken with {@link #tryGetPageForWrite}, for a write whose exact size is
     * only known once it is done. Must directly follow that call and the write into the returned page.
     */
    public void unreserve(int bytes) {
        assert bytes >= 0 && currentOffset - bytes >= 0 : "cannot unreserve " + bytes + " bytes at offset " + currentOffset;
        this.currentOffset -= bytes;
    }

    // overridden with some code duplication the same way other write methods in this class are overridden to bypass StreamOutput's
    // intermediary buffers
    @Override
    public void writeString(String str) {
        int currentOffset = this.currentOffset;
        final int charCount = str.length();
        int bytesNeededForVInt = vIntLength(charCount);
        // maximum serialized length is 3 bytes per char + n bytes for the vInt
        if (/* beware overflow */ (long) charCount * MAX_CHAR_BYTES + bytesNeededForVInt > maxOffset - currentOffset) {
            writeStringWithBoundsChecks(charCount, str);
            return;
        }

        int offset = currentOffset;
        byte[] currentBufferPool = this.currentBufferPool;
        // mostly duplicated from StreamOutput.writeString to get more reliable compilation of this very hot loop
        putVInt(charCount, bytesNeededForVInt, currentBufferPool, offset);
        offset += bytesNeededForVInt;

        for (int i = 0; i < charCount; i++) {
            offset = putCharUtf8(currentBufferPool, str.charAt(i), offset);
        }
        this.currentOffset = offset;
    }

    // slower (cold) path extracted to its own method to allow fast & hot path to be inlined
    private void writeStringWithBoundsChecks(int charCount, String str) {
        writeVInt(charCount);
        int i = 0;
        int position = currentOffset;
        while (i < charCount) {
            final int lastSafePosition = this.maxOffset - MAX_CHAR_BYTES;
            final var currentBufferPool = this.currentBufferPool;
            while (i < charCount && position <= lastSafePosition) {
                position = putCharUtf8(currentBufferPool, str.charAt(i++), position);
            }
            this.currentOffset = position;
            final int oldPageIndex = this.pageIndex;
            while (this.pageIndex == oldPageIndex && i < charCount) {
                writeCharUtf8(str.charAt(i++));
            }
            position = this.currentOffset;
        }
    }

    /**
     * Like {@link StreamOutputHelper#writeCharUtf8(StreamOutput, int)} except no {@code throws IOException}.
     */
    private void writeCharUtf8(int c) {
        if (c <= 0x7F) {
            writeByte((byte) c);
        } else if (c > 0x07FF) {
            writeByte((byte) (0xE0 | c >> 12 & 0x0F));
            writeByte((byte) (0x80 | c >> 6 & 0x3F));
            writeByte((byte) (0x80 | c >> 0 & 0x3F));
        } else {
            writeByte((byte) (0xC0 | c >> 6 & 0x1F));
            writeByte((byte) (0x80 | c >> 0 & 0x3F));
        }
    }

    @Override
    public void writeOptionalString(@Nullable String str) throws IOException {
        if (str == null) {
            writeBoolean(false);
        } else {
            writeBoolean(true);
            writeString(str);
        }
    }

    @Override
    public void writeGenericString(String value) throws IOException {
        writeByte((byte) 0);
        writeString(value);
    }

    @Override
    public void writeText(Text text) throws IOException {
        if (text.hasBytes()) {
            super.writeText(text);
            return;
        }
        final String str = text.string();
        final int byteLength = UnicodeUtil.calcUTF16toUTF8Length(str, 0, str.length());
        final int currentOffset = this.currentOffset;
        if (/* beware overflow */ byteLength <= maxOffset - currentOffset - Integer.BYTES) {
            final byte[] currentBufferPool = this.currentBufferPool;
            ByteUtils.writeIntBE(byteLength, currentBufferPool, currentOffset);
            final int end = UnicodeUtil.UTF16toUTF8(str, 0, str.length(), currentBufferPool, currentOffset + Integer.BYTES);
            assert end == currentOffset + Integer.BYTES + byteLength : end + " vs " + currentOffset + " plus " + byteLength;
            this.currentOffset = end;
        } else {
            writeTextWithBoundsChecks(str, byteLength);
        }
    }

    // slower (cold) path extracted to its own method to allow fast & hot path to be inlined
    private void writeTextWithBoundsChecks(String str, int byteLength) throws IOException {
        writeInt(byteLength);
        final long startPosition = position();
        // a code point that straddles the end of a page is encoded here first and then written across the boundary one byte at a time
        final byte[] straddlingCodePoint = new byte[MAX_CODE_POINT_BYTES];
        final int charCount = str.length();
        int i = 0;
        while (i < charCount) {
            final byte[] currentBufferPool = this.currentBufferPool;
            final int currentOffset = this.currentOffset;
            // no char needs more than MAX_CHAR_BYTES, including the pair of chars making up a supplementary code point
            int chunkChars = Math.min((this.maxOffset - currentOffset) / MAX_CHAR_BYTES, charCount - i);
            if (0 < chunkChars && i + chunkChars < charCount && Character.isHighSurrogate(str.charAt(i + chunkChars - 1))) {
                // leave the whole surrogate pair for the next step, otherwise each half would be encoded as the replacement character
                chunkChars -= 1;
            }
            if (0 < chunkChars) {
                this.currentOffset = UnicodeUtil.UTF16toUTF8(str, i, chunkChars, currentBufferPool, currentOffset);
                i += chunkChars;
            } else {
                // too little of the page left to fit another char, so this code point straddles the boundary
                final int chars = Character.charCount(str.codePointAt(i));
                final int length = UnicodeUtil.UTF16toUTF8(str, i, chars, straddlingCodePoint, 0);
                for (int b = 0; b < length; b++) {
                    writeByte(straddlingCodePoint[b]);
                }
                i += chars;
            }
        }
        assert position() - startPosition == byteLength : position() - startPosition + " bytes written but expected " + byteLength;
    }

    >>>>>>>6357c7e099f0 (Protect massive `StreamOutput` writes from overflow (#168726))

    @Override
    public void flush() {
        // nothing to do
    }

    public void seek(long position) {
        ensureCapacityFromPosition(position);
        int offsetInPage = (int) (position % pageSize);
        int pageIndex = (int) position / pageSize;
        // Special handling for seeking to the first index in a new page, which is handled as a seeking to one-after the last index
        // in the previous case. This is done so that seeking to the first index of a new page does not cause a page allocation while
        // still allowing a fast check via (pageSize - currentPageOffset) on the remaining size in the current page in all other methods.
        if (offsetInPage == 0) {
            this.pageIndex = pageIndex - 1;
            this.currentPageOffset = pageSize;
        } else {
            this.pageIndex = pageIndex;
            this.currentPageOffset = offsetInPage;
        }
    }

    public void skip(int length) {
        seek(position() + length);
    }

    @Override
    public void close() {
        try {
            Releasables.close(pages);
        } finally {
            pages.clear();
        }
    }

    /**
     * Returns the current size of the buffer.
     *
     * @return the value of the <code>count</code> field, which is the number of valid
     *         bytes in this output stream.
     * @see ByteArrayOutputStream#size()
     */
    public int size() {
        return Math.toIntExact(position());
    }

    @Override
    public BytesReference bytes() {
        int position = (int) position();
        if (position == 0) {
            return BytesArray.EMPTY;
        } else {
            final int adjustment;
            final int bytesInLastPage;
            final int remainder = position % pageSize;
            if (remainder != 0) {
                adjustment = 1;
                bytesInLastPage = remainder;
            } else {
                adjustment = 0;
                bytesInLastPage = pageSize;
            }
            final int pageCount = (position / pageSize) + adjustment;
            if (pageCount == 1) {
                BytesRef page = pages.get(0).v();
                return new BytesArray(page.bytes, page.offset, bytesInLastPage);
            } else {
                BytesReference[] references = new BytesReference[pageCount];
                for (int i = 0; i < pageCount - 1; ++i) {
                    references[i] = new BytesArray(this.pages.get(i).v());
                }
                BytesRef last = this.pages.get(pageCount - 1).v();
                references[pageCount - 1] = new BytesArray(last.bytes, last.offset, bytesInLastPage);
                return CompositeBytesReference.of(references);
            }
        }
    }

    private void ensureCapacity(int bytesNeeded) {
        assert bytesNeeded > pageSize - currentPageOffset;
        ensureCapacityFromPosition(position() + bytesNeeded);
    }

    private void ensureCapacityFromPosition(long newPosition) {
        // Integer.MAX_VALUE is not a multiple of the page size so we can only allocate the largest multiple of the pagesize that is less
        // than Integer.MAX_VALUE
        if (newPosition > Integer.MAX_VALUE - (Integer.MAX_VALUE % pageSize)) {
            throw new IllegalArgumentException(getClass().getSimpleName() + " cannot hold more than 2GB of data");
        }
        while (newPosition > currentCapacity) {
            Recycler.V<BytesRef> newPage = recycler.obtain();
            assert pageSize == newPage.v().length;
            pages.add(newPage);
            currentCapacity += pageSize;
        }
        // We are at the end of the current page, increment page index
        if (currentPageOffset == pageSize) {
            pageIndex++;
            currentPageOffset = 0;
        }
    }
}
