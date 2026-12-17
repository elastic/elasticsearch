/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.UnicodeUtil;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceRow;
import org.elasticsearch.sourcebatch.SourceSchema;

/**
 * An Elasticsearch Column Format batch: a column-major {@link SourceBatch} backed by an array
 * of {@link EscfColumnData}. Built in memory by {@link EscfEncoder} or reconstructed from
 * serialized bytes via {@link #parse(BytesReference, Releasable)}.
 *
 * <p>This class is the in-memory container (schema, columns, row/column access, slicing, and RAM
 * accounting). The on-wire byte layout and the field-level codecs live in {@link EscfBatchCodec}.
 */
public final class EscfBatch implements SourceBatch {

    /** What a batch holds besides its columns. */
    static final long BASE_RAM_BYTES_USED = 64L;

    private final SourceSchema schema;
    private final int docCount;
    /** Original column data, kept for RAM accounting. {@code null} for slice views. */
    @Nullable
    private final EscfColumnData[] columnData;
    private final EscfColumn[] columns;
    private final Releasable releasable;
    private BytesReference serialized;
    // computed once, since a batch does not change
    private final long ramBytesUsed;
    /** The batch that owns the memory this batch reads: this batch, unless it is a slice. */
    private final EscfBatch root;
    /** The references to the memory of {@link #root}, shared by its slices. The last release closes {@link #releasable}. */
    private final RefCounted refs;
    // read only by assertions; volatile, so that they see a close made on another thread
    private volatile boolean closed;
    // set on the root once its memory is released; read only by assertions
    private volatile boolean released;

    /** In-memory construction path used by {@link EscfEncoder#buildPartition(int)}. */
    EscfBatch(SourceSchema schema, int docCount, EscfColumnData[] columnData, Releasable releasable) {
        this(schema, docCount, columnData, null, releasable);
    }

    /** Full construction path, used by {@link EscfBatchCodec#parse} once the serialized bytes are already in hand. */
    EscfBatch(SourceSchema schema, int docCount, EscfColumnData[] columnData, BytesReference serialized, Releasable releasable) {
        this.schema = schema;
        this.docCount = docCount;
        this.columnData = columnData;
        this.columns = buildColumns(columnData);
        this.releasable = releasable;
        this.serialized = serialized;
        this.ramBytesUsed = serialized != null ? serialized.length() + BASE_RAM_BYTES_USED : columnsRamBytes(columnData);
        this.root = this;
        this.refs = AbstractRefCounted.of(this::release);
    }

    /** Slice construction — shares backing data with the parent via adjusted column bases. */
    private EscfBatch(SourceSchema schema, int docCount, EscfColumn[] columns, @Nullable BytesReference serialized, EscfBatch root) {
        this.schema = schema;
        this.docCount = docCount;
        this.columnData = null; // slice views share the parent's RAM; no separate accounting
        this.columns = columns;
        this.releasable = () -> {};
        this.serialized = serialized;
        this.ramBytesUsed = BASE_RAM_BYTES_USED;
        this.root = root;
        this.refs = root.refs;
    }

    private static EscfColumn[] buildColumns(EscfColumnData[] data) {
        EscfColumn[] cols = new EscfColumn[data.length];
        for (int i = 0; i < data.length; i++) {
            cols[i] = EscfColumn.from(data[i]);
        }
        return cols;
    }

    /** Serialized construction path: parse a batch from its wire/translog bytes via {@link EscfBatchCodec}. */
    public static EscfBatch parse(BytesReference data, Releasable releasable) {
        return EscfBatchCodec.parse(data, releasable);
    }

    @Override
    public int docCount() {
        return docCount;
    }

    @Override
    public SourceSchema schema() {
        return schema;
    }

    @Override
    public BytesReference data() {
        assertOpen();
        // TODO: Eventually optimize to be more stream like on the serialization path.
        if (serialized == null) {
            EscfColumnData[] dataForSerialize = new EscfColumnData[columns.length];
            for (int i = 0; i < columns.length; i++) {
                dataForSerialize[i] = columns[i].toColumnData();
            }
            serialized = EscfBatchCodec.serialize(schema, docCount, dataForSerialize);
        }
        return serialized;
    }

    @Override
    public int columnCount() {
        return schema.leafCount();
    }

    @Override
    public SourceRow row(int docIndex) {
        assertOpen();
        if (docIndex < 0 || docIndex >= docCount) {
            throw new IndexOutOfBoundsException("docIndex " + docIndex + " out of range [0, " + docCount + ")");
        }
        return new EscfRow(this, docIndex);
    }

    /**
     * {@inheritDoc}
     *
     * <p>A slice view sizes only its own rows: its columns are already windowed to the slice, so every
     * column adds exactly {@link #docCount()} entries.
     */
    @Override
    public int[] rowSizesInBytes() {
        assertOpen();
        final int[] sizes = new int[docCount];
        for (EscfColumn column : columns) {
            column.addSizesInBytes(sizes);
        }
        return sizes;
    }

    /**
     * {@inheritDoc}
     *
     * <p>Each column is charged in one sweep, and whether its root field is excluded is decided once per column, from the leaf's
     * full name, rather than once per row. A slice view meters only its own rows, as its columns are already windowed to the slice.
     */
    @Override
    public long[] meteredRowSizes(MeteringModel model) {
        assertOpen();
        final long[] sizes = new long[docCount];
        for (int c = 0; c < columns.length; c++) {
            if (model.hasExcludedRootField(schema.getFullPath(c)) == false) {
                columns[c].addMeteredSizes(sizes, model);
            }
        }
        return sizes;
    }

    /** The typed view for {@code columnIndex}. */
    public EscfColumn column(int columnIndex) {
        assertOpen();
        return columns[columnIndex];
    }

    @Override
    public boolean isEmptyObjectColumn(int columnIndex) {
        assertOpen();
        return EscfColumnTransforms.allNullOrEmptyObject(columns[columnIndex]);
    }

    @Override
    public SourceBatch slice(int from, int to) {
        assertOpen();
        if (from < 0 || to > docCount || from > to) {
            throw new IndexOutOfBoundsException("slice [" + from + ", " + to + ") out of [0, " + docCount + ")");
        }
        int newDocCount = to - from;
        EscfColumn[] slicedColumns = new EscfColumn[columns.length];
        for (int c = 0; c < columns.length; c++) {
            slicedColumns[c] = columns[c].sliceInternal(from, newDocCount);
        }
        // Preserve the cached serialized bytes only for a full-range slice; partial slices must be
        // re-serialized at their new base (slices must not inherit mismatched wire bytes).
        BytesReference slicedSerialized = (from == 0 && to == docCount) ? serialized : null;
        return new EscfBatch(schema, newDocCount, slicedColumns, slicedSerialized, root);
    }

    /** Closing a slice releases nothing. */
    @Override
    public void close() {
        assert closed == false : "batch already closed";
        closed = true;
        if (root == this) {
            refs.decRef();
        }
    }

    private void release() {
        released = true;
        releasable.close();
    }

    @Override
    public void incRef() {
        refs.incRef();
    }

    @Override
    public boolean tryIncRef() {
        return refs.tryIncRef();
    }

    @Override
    public boolean decRef() {
        return refs.decRef();
    }

    @Override
    public boolean hasReferences() {
        return refs.hasReferences();
    }

    /**
     * Asserts that this batch is open and its memory is not released. Does not check columns taken before the release.
     */
    private void assertOpen() {
        if (root == this) {
            assert released == false : "batch already closed";
        } else {
            assert closed == false : "batch already closed";
            assert root.released == false : "slice read after its batch closed";
        }
    }

    /**
     * Estimates the bytes this batch contributes to the Lucene indexing buffer.
     */
    @Override
    public int estimatedBytes() {
        assertOpen();
        int size = schemaBytes(schema);
        if (columnData != null) {
            for (EscfColumnData col : columnData) {
                size += valueBytes(col);
            }
            return size;
        }
        // Slice views share the parent's backing; materialize each column's parent's data.
        for (EscfColumn column : columns) {
            size += valueBytes(column.toColumnData());
        }
        return size;
    }

    /** Raw value bytes of one column: the payload ref length, or the kind-specific equivalent when there is no payload. */
    private static int valueBytes(EscfColumnData col) {
        return switch (col.kind()) {
            case EscfColumnKind.LONG, EscfColumnKind.FLOAT, EscfColumnKind.STRING, EscfColumnKind.BINARY, EscfColumnKind.UNION ->
                (int) refLen(col.data());
            // account for stored spellings too
            case EscfColumnKind.DOUBLE -> (int) (refLen(col.data()) + (col.lexicalForms() == null ? 0 : refLen(col.lexicalForms().data())));
            // BOOL has no byte payload: values are one bit per document
            case EscfColumnKind.BOOL -> EscfBatchCodec.bitsetBytes(col.docCount());
            // ARRAY has no payload of its own: the elements live in the child column
            case EscfColumnKind.ARRAY -> valueBytes(col.child());
            default -> throw new IllegalStateException("Unknown ESCF column kind: " + EscfColumnKind.name(col.kind()));
        };
    }

    /** UTF-8 bytes of every leaf's full field path. */
    private static int schemaBytes(SourceSchema schema) {
        int size = 0;
        for (int i = 0; i < schema.leafCount(); i++) {
            String path = schema.getFullPath(i);
            size += UnicodeUtil.calcUTF16toUTF8Length(path, 0, path.length());
        }
        return size;
    }

    /**
     * The memory of the batch: its columns when built, its bytes when received. A slice shares its parent's memory and only
     * counts its base.
     */
    @Override
    public long ramBytesUsed() {
        return ramBytesUsed;
    }

    private static long columnsRamBytes(EscfColumnData[] columnData) {
        long total = BASE_RAM_BYTES_USED;
        for (EscfColumnData col : columnData) {
            total += columnRamBytes(col);
        }
        return total;
    }

    /** Sums a column's own live storage plus, for ARRAY, its nested {@code child} column's storage. */
    private static long columnRamBytes(EscfColumnData col) {
        long total = bitsetRam(col.validity()) + bitsetRam(col.values()) + (col.typeVector() != null ? col.typeVector().length : 0L) + (col
            .offsets() != null ? col.offsets().length * 4L : 0L) + refLen(col.data());
        if (col.child() != null) {
            total += columnRamBytes(col.child());
        }
        if (col.lexicalForms() != null) {
            total += columnRamBytes(col.lexicalForms());
        }
        return total;
    }

    private static long bitsetRam(FixedBitSet bs) {
        return bs == null ? 0L : (long) bs.getBits().length * 8;
    }

    private static long refLen(BytesReference ref) {
        return ref == null ? 0L : ref.length();
    }
}
