/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.IOUtils;

import java.io.IOException;
import java.util.Arrays;

/**
 * Writes the region of {@link ChunkRangeSkip}. An ascending column keeps none, also where its nulls or multi-valued
 * documents keep a search from bisecting it. Every other column keeps one: the writer does not judge whether the
 * bounds will rule chunks out, because whoever enables them chose the column.
 *
 * <p>Each chunk is serialized when it closes. The bytes stay in memory up to {@link #MAX_BUFFERED_BYTES}, and beyond that
 * they go to temporary files, so the heap does not grow with the column and a small column creates no file. {@code finish}
 * appends them to the skip index. That a column ascends is known only at the end, and then they are dropped.
 */
final class ChunkRangeWriter implements PlainSkipKind.Writer {

    /** The most bytes of directory and payload a writer keeps in memory before it stages them in temporary files. */
    static final long MAX_BUFFERED_BYTES = 1L << 20;

    private final Directory directory;
    private final IOContext context;
    private final String dataName;
    private final long numValues;
    private final int boundBytes;
    private final ValueOrder order = new ValueOrder();
    private final BytesRefBuilder minimum = new BytesRefBuilder();
    private final BytesRefBuilder maximum = new BytesRefBuilder();

    private ByteBuffersDataOutput directoryBuffer = new ByteBuffersDataOutput();
    private ByteBuffersDataOutput payloadBuffer = new ByteBuffersDataOutput();
    private IndexOutput directoryOutput;
    private IndexOutput payloadOutput;
    private String directoryName;
    private String payloadName;
    private long payloadLength;
    private int entries;
    private long entrySlot;
    private int entryDoc;
    private boolean entryOpen;
    private boolean entryHasValue;
    private int ownerChunk = -1;
    private long nextAddress;

    ChunkRangeWriter(Directory directory, IOContext context, String dataName, long numValues, int boundBytes) {
        this.directory = directory;
        this.context = context;
        this.dataName = dataName;
        this.numValues = numValues;
        this.boundBytes = boundBytes;
    }

    @Override
    public void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException {
        if (address != nextAddress) {
            throw new IllegalStateException("slot [" + address + "] arrived when [" + nextAddress + "] was expected");
        }
        if (chunk < ownerChunk) {
            throw new IllegalStateException("slot [" + address + "] is owned by the chunk [" + chunk + "] after [" + ownerChunk + "]");
        }
        nextAddress++;
        if (chunk != ownerChunk) {
            sealEntry();
            entrySlot = address;
            entryDoc = doc;
            entryOpen = true;
            entryHasValue = false;
            ownerChunk = chunk;
        }
        if (value == null) {
            return;
        }
        if (repeat && entryHasValue) {
            return;
        }
        if (repeat == false) {
            order.accept(value);
        }
        if (entryHasValue == false) {
            minimum.copyBytes(value);
            maximum.copyBytes(value);
            entryHasValue = true;
        } else if (value.compareTo(minimum.get()) < 0) {
            minimum.copyBytes(value);
        } else if (value.compareTo(maximum.get()) > 0) {
            maximum.copyBytes(value);
        }
    }

    @Override
    public void addRepeat(long address, int doc, int chunk, BytesRef previous) throws IOException {
        add(address, doc, chunk, previous, true);
    }

    @Override
    public boolean ascending() {
        return order.ascending();
    }

    @Override
    public StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException {
        if (nextAddress != numValues) {
            throw new IllegalStateException("took [" + nextAddress + "] slots for [" + numValues + "] expected");
        }
        sealEntry();
        try {
            if (order.ascending() || entries == 0) {
                return null;
            }
            final long offset = skipIndex.getFilePointer();
            if (directoryOutput == null) {
                directoryBuffer.copyTo(skipIndex);
                payloadBuffer.copyTo(skipIndex);
            } else {
                final IndexOutput directoryStaged = directoryOutput;
                final IndexOutput payloadStaged = payloadOutput;
                directoryOutput = null;
                payloadOutput = null;
                IOUtils.close(directoryStaged, payloadStaged);
                append(directoryName, skipIndex);
                append(payloadName, skipIndex);
            }
            return new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, offset, entries, payloadLength);
        } finally {
            close();
        }
    }

    @Override
    public void close() throws IOException {
        directoryBuffer = null;
        payloadBuffer = null;
        final IndexOutput directoryStaged = directoryOutput;
        final IndexOutput payloadStaged = payloadOutput;
        directoryOutput = null;
        payloadOutput = null;
        try {
            IOUtils.close(directoryStaged, payloadStaged);
        } finally {
            // Both names outlive the outputs, so a failed copy still removes both files.
            if (directoryName != null) {
                IOUtils.deleteFilesIgnoringExceptions(directory, directoryName);
            }
            if (payloadName != null) {
                IOUtils.deleteFilesIgnoringExceptions(directory, payloadName);
            }
            directoryName = null;
            payloadName = null;
        }
    }

    private void append(String staged, IndexOutput skipIndex) throws IOException {
        try (IndexInput in = directory.openInput(staged, IOContext.READONCE)) {
            skipIndex.copyBytes(in, in.length());
        } finally {
            IOUtils.deleteFilesIgnoringExceptions(directory, staged);
        }
    }

    private void sealEntry() throws IOException {
        if (entryOpen == false) {
            return;
        }
        entryOpen = false;
        if (entryHasValue == false) {
            write(ChunkRangeSkip.NO_VALUES, null, null);
            return;
        }
        final BytesRef min = minimum.get();
        final BytesRef max = maximum.get();
        final int length = Math.min(sharedLength(min, max), ChunkRangeSkip.MAX_SHARED_BYTES) + boundBytes;
        final byte[] lower = prefix(min, length);
        if (max.length <= length) {
            write((byte) 0, lower, prefix(max, length));
            return;
        }
        int end = length;
        while (end > 0 && max.bytes[max.offset + end - 1] == (byte) 0xFF) {
            end--;
        }
        if (end == 0) {
            write(ChunkRangeSkip.UNBOUNDED_ABOVE, lower, null);
            return;
        }
        final byte[] rounded = prefix(max, end);
        rounded[end - 1]++;
        write((byte) 0, lower, rounded);
    }

    private void write(byte flags, byte[] lower, byte[] upper) throws IOException {
        final int shared = sharedLength(lower, upper);
        final int lowerRest = lower == null ? 0 : lower.length - shared;
        final int upperRest = upper == null ? 0 : upper.length - shared;
        final DataOutput directoryTarget = directoryOutput == null ? directoryBuffer : directoryOutput;
        final DataOutput payloadTarget = payloadOutput == null ? payloadBuffer : payloadOutput;
        directoryTarget.writeLong(entrySlot);
        directoryTarget.writeInt(entryDoc);
        directoryTarget.writeByte(flags);
        directoryTarget.writeShort((short) shared);
        directoryTarget.writeShort((short) lowerRest);
        directoryTarget.writeShort((short) upperRest);
        directoryTarget.writeLong(payloadLength);
        if (lower != null) {
            payloadTarget.writeBytes(lower, 0, lower.length);
        }
        if (upper != null) {
            payloadTarget.writeBytes(upper, shared, upper.length - shared);
        }
        payloadLength += shared + lowerRest + upperRest;
        entries++;
        if (directoryOutput == null && directoryBuffer.size() + payloadBuffer.size() > MAX_BUFFERED_BYTES) {
            stage();
        }
    }

    /** Moves what is buffered to temporary files, where the entries that follow go as well. */
    private void stage() throws IOException {
        directoryOutput = directory.createTempOutput(dataName, "columnar-plain-chunk-range-directory", context);
        directoryName = directoryOutput.getName();
        payloadOutput = directory.createTempOutput(dataName, "columnar-plain-chunk-range-payload", context);
        payloadName = payloadOutput.getName();
        directoryBuffer.copyTo(directoryOutput);
        payloadBuffer.copyTo(payloadOutput);
        directoryBuffer = null;
        payloadBuffer = null;
    }

    private static byte[] prefix(BytesRef value, int length) {
        return Arrays.copyOfRange(value.bytes, value.offset, value.offset + Math.min(value.length, length));
    }

    private static int sharedLength(BytesRef left, BytesRef right) {
        final int mismatch = Arrays.mismatch(
            left.bytes,
            left.offset,
            left.offset + left.length,
            right.bytes,
            right.offset,
            right.offset + right.length
        );
        return mismatch < 0 ? left.length : mismatch;
    }

    private static int sharedLength(byte[] lower, byte[] upper) {
        if (lower == null || upper == null) {
            return 0;
        }
        final int mismatch = Arrays.mismatch(lower, upper);
        return mismatch < 0 ? lower.length : mismatch;
    }
}
