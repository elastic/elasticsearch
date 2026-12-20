/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.substrate;

import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.ArrayUtil;

import java.io.IOException;

/**
 * Writes a column's byte stream as chunks: values are appended in order, and a chunk is emitted once it
 * reaches either of its {@link ChunkBounds}. A chunk is cut wherever the byte bound falls, inside a value
 * unless the caller {@link #fit}s each value first, so no chunk is ever larger than the bound.
 *
 * <p>Two tables locate a value. Callers record each value's offset in the <em>uncompressed</em> stream
 * themselves, which is what {@link #uncompressedLength()} returns after each append; this class records
 * where each chunk starts in that stream and where it lands in the file.
 *
 * <p>A stream written in document order is told where each document starts, and closes its chunk at the first cut
 * point of a new {@link BlockWindows block window} if the previous window closed a chunk or the chunk holds at least
 * half of either bound. A smaller chunk of a window that closed none stays open for the next window, so a sparse column
 * keeps full chunks. Bytes cannot be appended in a new window before that cut point is reached.
 *
 * <p>The chunks go to the data and the two tables to the navigation, each as it is produced. Nothing on the
 * heap grows with the column: one chunk is buffered, and a table holds at most one block of its entries.
 */
public final class ChunkedBytesWriter {

    /** Where the chunks and their index landed, and what is needed to read them back. */
    public record Chunks(
        byte codecId,
        int numChunks,
        long uncompressedLength,
        long dataOffset,
        long dataLength,
        MonotonicWriter.Table starts,
        MonotonicWriter.Table fileOffsets
    ) {}

    private final ChunkCodec codec;
    private final ChunkCompressor compressor;
    private final ChunkBounds bounds;
    private final IndexOutput data;
    private final long dataOffset;

    /** Where each chunk starts in the uncompressed stream and in the file, plus a past-the-end entry. */
    private final MonotonicWriter starts;
    private final MonotonicWriter fileOffsets;

    private byte[] pending;
    private int pendingLength = 0;
    private int pendingValues = 0;
    private long uncompressedLength = 0;
    private int numChunks = 0;
    private boolean finished = false;
    private final BlockWindows windows;
    private int lastDoc = -1;
    private boolean windowStarted = false;
    private boolean closedInWindow = false;

    public ChunkedBytesWriter(ChunkCodec codec, ChunkBounds bounds, BlockWindows windows, IndexOutput data, IndexOutput navigation) {
        this(codec, -1, bounds, windows, data, navigation);
    }

    /** As above, for values that all have {@code valueWidth} bytes, or {@code -1} when they do not. */
    public ChunkedBytesWriter(
        ChunkCodec codec,
        int valueWidth,
        ChunkBounds bounds,
        BlockWindows windows,
        IndexOutput data,
        IndexOutput navigation
    ) {
        this.codec = codec;
        this.windows = windows;
        this.compressor = codec.newCompressor(valueWidth);
        this.bounds = bounds;
        this.data = data;
        this.dataOffset = data.getFilePointer();
        this.pending = new byte[Math.min(bounds.targetBytes(), 64 * 1024)];
        this.starts = new MonotonicWriter(navigation);
        this.fileOffsets = new MonotonicWriter(navigation);
    }

    /** The number of bytes appended so far; the offset the next appended value will start at. */
    public long uncompressedLength() {
        return uncompressedLength;
    }

    /** The index of the chunk the next appended byte goes to. */
    public int chunkBeingFilled() {
        return numChunks;
    }

    /**
     * Closes the pending chunk if the {@code values} the caller is about to append would take it past the
     * value bound, and counts them towards the chunk they land in. The byte bound needs no such warning: it
     * is enforced as the bytes arrive.
     */
    public void boundary(int values) throws IOException {
        cutAtWindowStart();
        // A chunk with no bytes in it is nothing to decompress and nothing to cut, so only a chunk that holds
        // something closes: a run of zero-length values reaches the value bound while holding no bytes at all.
        if (pendingLength > 0 && pendingValues + values > bounds.maxValues()) {
            flushChunk();
        }
        pendingValues += values;
    }

    /**
     * Closes the pending chunk if a value of {@code length} bytes does not fit in what is left of it, so the value starts
     * the next chunk. A value larger than a chunk still spreads over as many as it takes.
     */
    public void fit(int length) throws IOException {
        cutAtWindowStart();
        if (pendingLength > 0 && length > bounds.targetBytes() - pendingLength) {
            flushChunk();
        }
    }

    /** Marks the start of document {@code doc}, in a stream written in document order. */
    public void startDoc(int doc) {
        assert windows.docOrdered() : "a stream not in document order has no documents";
        assert doc >= lastDoc : "document " + doc + " after " + lastDoc;
        if (lastDoc >= 0 && windows.windowOf(doc) != windows.windowOf(lastDoc)) {
            windowStarted = true;
        }
        lastDoc = doc;
    }

    private void cutAtWindowStart() throws IOException {
        if (windowStarted) {
            windowStarted = false;
            if (pendingLength > 0
                && (closedInWindow || pendingLength >= bounds.targetBytes() / 2 || pendingValues >= bounds.maxValues() / 2)) {
                flushChunk();
            }
            closedInWindow = false;
        }
    }

    /**
     * Appends bytes to the pending chunk, closing it every time it fills. A run of bytes longer than a chunk
     * is spread over as many as it takes, so the bound holds whatever the caller appends in one go.
     */
    public void append(byte[] bytes, int offset, int length) throws IOException {
        assert windows.docOrdered() == false || (lastDoc >= 0 && windowStarted == false)
            : "bytes appended before the first document or before the cut point of a new window";
        int at = offset;
        int remaining = length;
        while (remaining > 0) {
            final int take = Math.min(bounds.targetBytes() - pendingLength, remaining);
            pending = ArrayUtil.grow(pending, pendingLength + take);
            System.arraycopy(bytes, at, pending, pendingLength, take);
            pendingLength += take;
            uncompressedLength += take;
            at += take;
            remaining -= take;
            if (pendingLength == bounds.targetBytes()) {
                flushChunk();
            }
        }
    }

    /** Emits any pending chunk and returns where the chunks and their index are. */
    public Chunks finish() throws IOException {
        assert finished == false : "already finished";
        finished = true;
        if (pendingLength > 0) {
            flushChunk();
        }
        if (numChunks == 0) {
            // Nothing was written, so there is no chunk for a table to locate.
            return new Chunks(codec.id(), 0, 0, dataOffset, 0, MonotonicWriter.Table.NONE, MonotonicWriter.Table.NONE);
        }
        // Past-the-end markers, so a chunk's extent is the gap to the next entry.
        final long dataLength = data.getFilePointer() - dataOffset;
        record(uncompressedLength, dataLength);
        return new Chunks(codec.id(), numChunks, uncompressedLength, dataOffset, dataLength, starts.finish(), fileOffsets.finish());
    }

    private void flushChunk() throws IOException {
        assert pendingLength <= bounds.targetBytes() : "chunk of " + pendingLength + " over a bound of " + bounds.targetBytes();
        record(uncompressedLength - pendingLength, data.getFilePointer() - dataOffset);
        compressor.write(pending, pendingLength, data);
        pendingLength = 0;
        pendingValues = 0;
        numChunks++;
        closedInWindow = true;
    }

    private void record(long start, long fileOffset) throws IOException {
        starts.add(start);
        fileOffsets.add(fileOffset);
    }
}
