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
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;

import java.io.IOException;
import java.util.Arrays;

/**
 * Writes the region of {@link ChunkRangeSkip}. A column that a search can bisect keeps none, because its order serves it.
 * Every other column keeps one, an ascending one included if a document with several values keeps a search from
 * bisecting it. The writer does not judge whether the bounds will rule chunks out, because whoever enables them chose
 * the column.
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
    private final SlotSequence slots = new SlotSequence();
    private final ValueOrder order = new ValueOrder();
    private final BytesRefBuilder minimum = new BytesRefBuilder();
    private final BytesRefBuilder maximum = new BytesRefBuilder();

    private ByteBuffersDataOutput directoryBuffer = new ByteBuffersDataOutput();
    private ByteBuffersDataOutput payloadBuffer = new ByteBuffersDataOutput();
    private StagedRegionFiles staged;
    private long payloadLength;
    private int entries;
    private long entrySlot;
    private int entryDoc;
    private boolean entryOpen;
    private boolean entryHasValue;

    ChunkRangeWriter(Directory directory, IOContext context, String dataName, long numValues) {
        this.directory = directory;
        this.context = context;
        this.dataName = dataName;
        this.numValues = numValues;
    }

    @Override
    public void add(long address, int doc, int chunk, BytesRef value, boolean repeat) throws IOException {
        if (slots.take(address, chunk)) {
            sealEntry();
            entrySlot = address;
            entryDoc = doc;
            entryOpen = true;
            entryHasValue = false;
        }
        if (value == null) {
            return;
        }
        if (repeat && entryHasValue) {
            return;
        }
        final boolean inOrder = repeat == false && order.accept(value);
        if (entryHasValue == false) {
            minimum.copyBytes(value);
            maximum.copyBytes(value);
            entryHasValue = true;
        } else if (inOrder) {
            // The column has kept one order up to this value, so it is the largest value of the chunk if the order rises and
            // the smallest if it falls, and the value was already compared with the one before it.
            if (order.descending()) {
                minimum.copyBytes(value);
            } else {
                maximum.copyBytes(value);
            }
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
        return finish(skipIndex, true);
    }

    /**
     * Appends the region to {@code skipIndex}, or returns null where the column needs none. A column that a search can
     * bisect is served by its order, so it gets no region. One that ascends but cannot be bisected, because a document
     * with several values breaks the ranks, gets the bounds like any other column.
     *
     * @param searchBisects whether a search can bisect the column, which the caller knows once every slot has arrived
     */
    @Override
    public StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex, boolean searchBisects) throws IOException {
        slots.requireAll(numValues);
        sealEntry();
        try {
            if ((order.ascending() && searchBisects) || entries == 0) {
                return null;
            }
            final long offset = skipIndex.getFilePointer();
            if (staged == null) {
                directoryBuffer.copyTo(skipIndex);
                payloadBuffer.copyTo(skipIndex);
            } else {
                staged.appendTo(skipIndex);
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
        if (staged != null) {
            final StagedRegionFiles closing = staged;
            staged = null;
            closing.close();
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
        final ChunkBounds bounds = ChunkBounds.of(minimum.get(), maximum.get(), ChunkRangeSkip.BOUND_BYTES);
        write(bounds.upper() == null ? ChunkRangeSkip.UNBOUNDED_ABOVE : (byte) 0, bounds.lower(), bounds.upper());
    }

    private void write(byte flags, byte[] lower, byte[] upper) throws IOException {
        final int shared = sharedLength(lower, upper);
        final int lowerRest = lower == null ? 0 : lower.length - shared;
        final int upperRest = upper == null ? 0 : upper.length - shared;
        final DataOutput directoryTarget = staged == null ? directoryBuffer : staged.directory();
        final DataOutput payloadTarget = staged == null ? payloadBuffer : staged.payload();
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
        if (staged == null && directoryBuffer.size() + payloadBuffer.size() > MAX_BUFFERED_BYTES) {
            stage();
        }
    }

    /** Moves what is buffered to temporary files, where the entries that follow go as well. */
    private void stage() throws IOException {
        staged = StagedRegionFiles.create(
            directory,
            context,
            dataName,
            "columnar-plain-chunk-range-directory",
            "columnar-plain-chunk-range-payload"
        );
        directoryBuffer.copyTo(staged.directory());
        payloadBuffer.copyTo(staged.payload());
        directoryBuffer = null;
        payloadBuffer = null;
    }

    private static int sharedLength(byte[] lower, byte[] upper) {
        if (lower == null || upper == null) {
            return 0;
        }
        final int mismatch = Arrays.mismatch(lower, upper);
        return mismatch < 0 ? lower.length : mismatch;
    }
}
