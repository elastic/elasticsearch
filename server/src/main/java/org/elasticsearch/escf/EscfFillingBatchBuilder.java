/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import com.carrotsearch.hppc.IntArrayList;
import com.carrotsearch.hppc.cursors.IntCursor;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.xcontent.XContentString;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Builds a single-partition {@link EscfBatch} for callers that know their document layout upfront, such as
 * ingest endpoints that translate a protocol (OTLP, Prometheus remote write, ...) into documents. An alternative
 * to {@link EscfBatchBuilder} for such callers: rather than discovering the schema one field at a time via
 * name-based {@code startObject}/{@code endObject} calls, the caller declares its object and leaf fields once
 * (see {@link #objectField}, {@link #leafField}, {@link #lazyLeafField}) and then writes values by their
 * resolved column index. This class carries no knowledge of any particular schema; callers wrap an instance
 * and translate their domain model into column writes.
 *
 * <p>There is no intermediate row buffer: every {@code xxxField(colIdx, value)} writer writes straight into
 * the target column's {@link EscfColumnBuilder}. A column that a given row skips simply falls behind;
 * {@link #catchUp} bulk-fills the gap with {@link EscfColumnBuilder#addAbsents} the next time that column is
 * written (or, for a column nothing ever writes again, once at {@link #build()}), so the per-row cost scales
 * with the number of fields the row actually writes rather than with the total schema size. Writing the same
 * column twice in one row shows up as that column being ahead of the row being written and is rejected with
 * an {@link IllegalArgumentException}; fields whose name comes from the payload should check
 * {@link #hasValue} first.
 *
 * <p>Usage per row: write fields, then call {@link #commitRow()}. Call {@link #build()} once every row has
 * been committed; the returned {@link EscfBatch} owns the column buffers and must be closed to release them.
 *
 * <p>A row that fails partway through is discarded with {@link #abortRow()} instead of being committed; the
 * caller can then carry on with the next row.
 *
 * <p><b>Fills:</b> a caller that knows a value is shared by many consecutive rows (e.g. an attribute of a
 * common parent entity that is repeated in every document derived from it) marks the start of the range with
 * {@link #prepareFill()}, commits the rows without that value, and then writes it once for the whole range with
 * the {@code fillX} writers (see {@link #fillLong}). This is what gives the builder its name.
 */
public final class EscfFillingBatchBuilder implements Releasable {

    private static final int INITIAL_LEAF_CAPACITY = 32;

    /** Parent index of top-level fields. */
    public static final int ROOT = 0;

    /** Sentinel for a {@link #lazyLeafField} that hasn't been registered on this builder yet. */
    public static final int NOT_REGISTERED = -1;

    private final SourceSchema schema = new SourceSchema();
    private final Recycler<BytesRef> recycler;
    private final boolean booleanArrayColumns;
    private final List<EscfColumnBuilder> builders = new ArrayList<>(INITIAL_LEAF_CAPACITY);

    /** Rows written to the column builders so far, committed and aborted ones alike. */
    private int rowCount;
    /** Indices of the aborted rows, in ascending order; {@link #build()} drops them. */
    private final IntArrayList abortedRows = new IntArrayList();
    private boolean built;

    /** Creates a builder using {@code recycler} to back column byte buffers. */
    public EscfFillingBatchBuilder(Recycler<BytesRef> recycler) {
        this(recycler, EscfArrayColumns.LEGACY);
    }

    /** Repeated values must use the same child kinds as the other columns sent to the shards. */
    public EscfFillingBatchBuilder(Recycler<BytesRef> recycler, EscfArrayColumns arrayColumns) {
        this.recycler = recycler;
        this.booleanArrayColumns = arrayColumns.booleans();
    }

    // -------------------------------------------------------------------------
    // Schema declaration
    // -------------------------------------------------------------------------

    /** Registers (or reuses) the object field {@code name} under {@code parentIdx} and returns its index. */
    public int objectField(String name, int parentIdx) {
        return schema.appendNonLeaf(name, parentIdx);
    }

    /** Registers (or reuses) the leaf field {@code name} under {@code parentIdx} and returns its column index. */
    public int leafField(String name, int parentIdx) {
        return schema.appendLeaf(name, parentIdx);
    }

    /** Returns the sub-schema of {@code name} under {@code parentIdx}, see {@link SourceSchema#getSubSchema}. */
    public <T> T getSubSchema(int parentIdx, String name, SourceSchema.SubSchemaFactory<T> factory) {
        return schema.getSubSchema(parentIdx, name, factory);
    }

    /**
     * Resolves a leaf field that is registered on first use. {@code cached} is the field's current value
     * ({@link #NOT_REGISTERED} if never written on this builder); callers store the result back so later
     * calls skip the schema lookup. Use for optional fields that are absent far more often than not, so
     * batches that never write them don't carry an all-absent column.
     */
    public int lazyLeafField(int cached, String name, int parentIdx) {
        return cached != NOT_REGISTERED ? cached : schema.appendLeaf(name, parentIdx);
    }

    // -------------------------------------------------------------------------
    // Row lifecycle
    // -------------------------------------------------------------------------

    /**
     * Records the current row as complete and returns its zero-based row index in the built batch. Must be
     * called exactly once per row, after every field write for that row has succeeded. There is no
     * {@code beginRow()}: writes go directly into the column builders, so there's no per-row state to set up
     * or flush.
     */
    public int commitRow() {
        int docIndex = docCount();
        rowCount++;
        return docIndex;
    }

    /**
     * Discards the current row, typically because a field write failed partway through it, so that it is not
     * part of the built batch. Like {@link #commitRow()}, ends the row, so the next write starts a new one.
     */
    public void abortRow() {
        // The row may have failed while streaming an array; close it so the column can be written again.
        for (EscfColumnBuilder builder : builders) {
            if (builder.isArrayOpen()) {
                builder.endArray();
            }
        }
        abortedRows.add(rowCount++);
    }

    /** Returns the number of rows committed so far. */
    public int docCount() {
        return rowCount - abortedRows.size();
    }

    /**
     * Finalizes all column builders and returns the resulting {@link EscfBatch} of the committed rows. The
     * batch owns the column buffers; close it to release them. Calling this twice is an error.
     */
    public EscfBatch build() {
        if (built) {
            throw new IllegalStateException("build() already called");
        }
        int leafCount = schema.leafCount();
        EscfColumnData[] columns = new EscfColumnData[leafCount];
        for (int c = 0; c < leafCount; c++) {
            columns[c] = catchUp(c, rowCount).finish(rowCount);
        }
        built = true;
        // Each column owns its recycler-backed buffers; the batch releases them all on close.
        EscfBatch batch = new EscfBatch(schema, rowCount, columns, Releasables.wrap(columns));
        if (abortedRows.isEmpty()) {
            return batch;
        }
        try (batch) {
            return dropAbortedRows(batch);
        }
    }

    /** Copies the rows of {@code batch} that weren't aborted into a new batch. */
    private EscfBatch dropAbortedRows(EscfBatch batch) {
        if (docCount() == 0) {
            EscfColumnData[] columns = new EscfColumnData[schema.leafCount()];
            for (int c = 0; c < columns.length; c++) {
                columns[c] = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT, recycler).finish(0);
            }
            return new EscfBatch(schema, 0, columns, Releasables.wrap(columns));
        }
        // Scatter live rows to partition 0 and aborted rows to partition 1, which is released right away.
        int[] partitionIds = new int[rowCount];
        for (IntCursor abortedRow : abortedRows) {
            partitionIds[abortedRow.value] = 1;
        }
        try (EscfBatchScatterer scatterer = new EscfBatchScatterer(recycler)) {
            EscfBatch[] partitions = scatterer.scatter(batch, partitionIds, 2);
            partitions[1].close();
            return partitions[0];
        }
    }

    /** Releases all unbuilt column builders, freeing their recycler-backed buffers. A no-op after {@link #build()}. */
    @Override
    public void close() {
        if (built == false) {
            Releasables.close(builders);
        }
    }

    // -------------------------------------------------------------------------
    // Field writers, addressed by column index
    // -------------------------------------------------------------------------

    /** Writes a long value at {@code colIdx}. */
    public void longField(int colIdx, long value) {
        catchUp(colIdx, rowCount).addLong(value);
    }

    /** Writes a double value at {@code colIdx}. */
    public void doubleField(int colIdx, double value) {
        catchUp(colIdx, rowCount).addDouble(value);
    }

    /** Writes a boolean value at {@code colIdx}. */
    public void booleanField(int colIdx, boolean value) {
        catchUp(colIdx, rowCount).addBoolean(value);
    }

    /** Writes a UTF-8 string value at {@code colIdx} from a raw byte slice. */
    public void stringField(int colIdx, byte[] bytes, int offset, int length) {
        catchUp(colIdx, rowCount).addString(new XContentString.UTF8Bytes(bytes, offset, length));
    }

    /** Writes a string value at {@code colIdx}. */
    public void stringField(int colIdx, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        stringField(colIdx, bytes, 0, bytes.length);
    }

    /**
     * Writes a packed inline array at {@code colIdx}, as produced by
     * {@link SourceBatchEncodeHelper#packAccumulatedElements}. An array whose elements share one fixed kind is
     * decoded into a columnar child; anything heterogeneous or nested stays inline on a union column.
     */
    public void arrayField(int colIdx, SourceBatchEncodeHelper.PackedArray array) {
        // Keep the packed input for arrays with nulls, which the streaming API cannot append.
        catchUp(colIdx, rowCount).addArray(array.arrayType(), array.packed());
    }

    // -------------------------------------------------------------------------
    // Fill writers: one value for a range of already committed rows
    // -------------------------------------------------------------------------

    /**
     * Marks the start of a fill range and returns the marker to pass as {@code fillFrom} to the {@code fillX}
     * writers. Every row committed after this call, up to the moment a {@code fillX} writer is called, is part of
     * the range. Use for values shared by many consecutive rows: the value is encoded once and repeated at the byte
     * level instead of being re-encoded for every row.
     *
     * <p>A filled column must not be written by any row of the range through the per-row {@code xxxField}
     * writers, and the fill must happen between rows, never while a row is partially written: either shows up as
     * a duplicate field.
     */
    public int prepareFill() {
        return rowCount;
    }

    /** Writes {@code value} at {@code colIdx} for every row committed since {@code fillFrom}, see {@link #prepareFill}. */
    public void fillLong(int colIdx, long value, int fillFrom) {
        fillValue(colIdx, fillFrom, colBuilder -> colBuilder.addLong(value));
    }

    /** Writes {@code value} at {@code colIdx} for every row committed since {@code fillFrom}, see {@link #prepareFill}. */
    public void fillDouble(int colIdx, double value, int fillFrom) {
        fillValue(colIdx, fillFrom, colBuilder -> colBuilder.addDouble(value));
    }

    /** Writes {@code value} at {@code colIdx} for every row committed since {@code fillFrom}, see {@link #prepareFill}. */
    public void fillBoolean(int colIdx, boolean value, int fillFrom) {
        fillValue(colIdx, fillFrom, colBuilder -> colBuilder.addBoolean(value));
    }

    /**
     * Writes a UTF-8 string from a raw byte slice at {@code colIdx} for every row committed since {@code fillFrom},
     * see {@link #prepareFill}.
     */
    public void fillString(int colIdx, byte[] bytes, int offset, int length, int fillFrom) {
        fillValue(colIdx, fillFrom, colBuilder -> colBuilder.addString(new XContentString.UTF8Bytes(bytes, offset, length)));
    }

    /** Writes {@code value} at {@code colIdx} for every row committed since {@code fillFrom}, see {@link #prepareFill}. */
    public void fillString(int colIdx, String value, int fillFrom) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        fillString(colIdx, bytes, 0, bytes.length, fillFrom);
    }

    /**
     * Writes a packed inline array at {@code colIdx} for every row committed since {@code fillFrom}, see
     * {@link #prepareFill} and {@link #arrayField}.
     */
    public void fillArray(int colIdx, SourceBatchEncodeHelper.PackedArray array, int fillFrom) {
        fillValue(colIdx, fillFrom, colBuilder -> colBuilder.addArray(array.arrayType(), array.packed()));
    }

    /**
     * Returns {@code true} if {@code colIdx} has already been filled for the range starting at {@code fillFrom}.
     * The fill counterpart of {@link #hasValue}, for fills whose field name comes from the payload. Always
     * {@code false} for an empty range, since filling one writes nothing.
     */
    public boolean isFilled(int colIdx, int fillFrom) {
        return colIdx < builders.size() && builders.get(colIdx).nextAppendRow() > fillFrom;
    }

    private void fillValue(int colIdx, int fillFrom, Consumer<EscfColumnBuilder> addValue) {
        assert fillFrom <= rowCount : "fill range starts at [" + fillFrom + "] after the last committed row [" + rowCount + "]";
        int numEntriesToFill = rowCount - fillFrom;
        if (numEntriesToFill == 0) {
            return; // nothing to fill, no rows were added since prepareFill() was called
        }
        EscfColumnBuilder colBuilder = catchUp(colIdx, fillFrom);
        addValue.accept(colBuilder);
        colBuilder.repeatLastRow(numEntriesToFill - 1);
    }

    /**
     * Opens an array value at {@code colIdx} and returns the column builder to stream its elements into via
     * {@link EscfColumnBuilder#appendLong} or {@link EscfColumnBuilder#appendDouble}. Arrays of different columns
     * may be open at the same time, but each must be closed with {@link EscfColumnBuilder#endArray} before the
     * column is written again or the batch is built.
     */
    public EscfColumnBuilder beginArray(int colIdx) {
        EscfColumnBuilder builder = catchUp(colIdx, rowCount);
        builder.beginArray(rowCount);
        return builder;
    }

    /**
     * Returns {@code true} if {@code colIdx} has already been written as a leaf in the current (uncommitted) row.
     * Callers writing fields whose name comes from the payload (e.g. attribute keys) use this to skip
     * duplicates, which a column can't represent.
     */
    public boolean hasValue(int colIdx) {
        return colIdx < builders.size() && builders.get(colIdx).nextAppendRow() > rowCount;
    }

    /**
     * Returns {@code colIdx}'s column builder, bulk-filling it with absents up to (but not including)
     * {@code targetRow} if it has fallen behind. If the builder is already ahead of {@code targetRow}, the
     * caller is writing the same column twice in one row, which is not representable.
     */
    private EscfColumnBuilder catchUp(int colIdx, int targetRow) {
        while (builders.size() <= colIdx) {
            builders.add(new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT, recycler, booleanArrayColumns));
        }
        EscfColumnBuilder builder = builders.get(colIdx);
        assert builder.isArrayOpen() == false : "array of [" + schema.getFullPath(colIdx) + "] is still open";
        int gap = targetRow - builder.nextAppendRow();
        if (gap < 0) {
            throw new IllegalArgumentException("Duplicate field [" + schema.getFullPath(colIdx) + "]");
        }
        if (gap > 0) {
            builder.addAbsents(gap);
        }
        return builder;
    }
}
