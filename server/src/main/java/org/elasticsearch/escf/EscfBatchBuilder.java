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
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.simdjson.JsonParsingException;
import org.elasticsearch.simdjson.Utf8Value;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentString;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

/**
 * Shared backend for ESCF column-major encoding. Owns a {@link SourceSchema}, per-partition
 * {@link EscfColumnBuilder} lists, and a reusable {@link EscfRowBuffer}.
 *
 * <p>Usage per row: call {@link #beginRow()} to get the row buffer, populate it, call
 * {@link EscfRowBuffer#finishRow()} to mark the row complete, then {@link #commit(int)} to flush
 * into the partition's column builders. Call
 * {@link #buildPartition(int)} once all rows for a partition are committed; the resulting
 * {@link EscfBatch} owns the column buffers and must be closed to release them.
 *
 * <p>A caller whose rows are already held column by column can skip the row buffer: it writes each column of a run of rows
 * straight into the builder that {@link #column(int, int, String)} returns, then calls {@link #commitRows(int, int)}. Both ways of
 * writing can be used on the same partition, between rows.
 *
 * <p>Partition keys must be non-negative integers (e.g., shard indices).
 */
public final class EscfBatchBuilder implements Releasable {

    private static final int INITIAL_CAPACITY = 16;
    private static final int INITIAL_PARTITION_CAPACITY = 4;
    private static final int NO_PARTITION = -1;
    /** Parent index of top-level fields. */
    public static final int ROOT = 0;

    private final SourceSchema schema;
    private final Recycler<BytesRef> recycler;
    private final EscfRowBuffer rowBuffer;
    private Partition[] partitions;
    /** The partition whose columns are being written and are not committed yet, or {@link #NO_PARTITION}. */
    private int columnsPartition = NO_PARTITION;
    private String[] cachedPath;

    /** Creates a builder using the non-recycling recycler (suitable for tests). */
    public EscfBatchBuilder() {
        this(BytesRefRecycler.NON_RECYCLING_INSTANCE);
    }

    /** Creates a builder using {@code recycler} to back column byte buffers for high-throughput paths. */
    public EscfBatchBuilder(Recycler<BytesRef> recycler) {
        this.recycler = recycler;
        this.schema = new SourceSchema();
        this.rowBuffer = new EscfRowBuffer(schema);
        this.partitions = new Partition[INITIAL_PARTITION_CAPACITY];
        this.cachedPath = new String[INITIAL_CAPACITY];
    }

    /**
     * Resets the row buffer for a new row and returns it. Populate fields, then call
     * {@link EscfRowBuffer#finishRow()} before {@link #commit(int)}.
     */
    public EscfRowBuffer beginRow() {
        assert columnsPartition == NO_PARTITION : "row staged while the columns of partition [" + columnsPartition + "] are not committed";
        rowBuffer.beginRow();
        return rowBuffer;
    }

    /**
     * Drains the staged row into {@code partitionKey}'s column builders and returns its
     * zero-based row index within that partition.
     *
     * @throws IllegalStateException if {@link EscfRowBuffer#finishRow()} was not called for the current row
     * @throws JsonParsingException if copying a staged string value finds it malformed; the row is discarded and the
     *     partition is left as it was before this call
     */
    public int commit(int partitionKey) {
        if (rowBuffer.isStarted() == false) {
            throw new IllegalStateException("commit called without a staged row");
        }
        final Partition partition = getOrCreatePartition(partitionKey);
        final int leafCount = schema.leafCount();
        ensurePartitionBuilders(partition, leafCount);
        final int rowIndex = partition.docCount;
        int c = 0;
        try {
            for (; c < leafCount; c++) {
                drainScratchValue(partition.builders.get(c), c);
            }
        } catch (JsonParsingException e) {
            for (int i = 0; i <= c; i++) {
                partition.builders.get(i).discardRow(rowIndex);
            }
            if (rowIndex == 0) {
                // Partitions are only created here and have a row once a commit completes, so this commit created it.
                Releasables.close(partition.builders);
                partitions[partitionKey] = null;
            }
            rowBuffer.rowStarted = false;
            throw e;
        }
        partition.docCount++;
        rowBuffer.rowStarted = false;
        return rowIndex;
    }

    /** Returns the index of the object {@code name} under {@code parent}, adding it to the schema if it is new. */
    public int object(int parent, String name) {
        return schema.appendNonLeaf(name, parent);
    }

    /** Returns the builder of the top-level leaf {@code name}, see {@link #column(int, int, String)}. */
    public EscfColumnBuilder column(int partitionKey, String name) {
        return column(partitionKey, ROOT, name);
    }

    /**
     * Returns the builder of the leaf {@code name} under the object {@code parent}, which is {@link #ROOT} or what
     * {@link #object(int, String)} returned, in {@code partitionKey}, adding the leaf to the schema if it is new. The builder
     * is at the partition's row count, with every row committed so far absent if the leaf is new. The caller appends one value
     * for each row of a run of rows to it, in row order, with {@link EscfColumnBuilder#addAbsent()} for a row that has none, and
     * then calls {@link #commitRows(int, int)} with the number of rows. A leaf whose builder is not asked for is absent in those
     * rows.
     *
     * <p>The values land in the column right away, so a caller that fails before {@link #commitRows(int, int)} must discard
     * this builder.
     */
    public EscfColumnBuilder column(int partitionKey, int parent, String name) {
        return leafBuilder(partitionKey, parent, name, true);
    }

    /**
     * As {@link #column(int, int, String)}, for a leaf that only some rows of the run have a value for, such as a field of an
     * object whose fields change from one row to the next. The caller makes the rows before a value absent itself, and does not
     * have to write the rows after the last value: {@link #commitRows(int, int)} makes those absent.
     */
    public EscfColumnBuilder sparseColumn(int partitionKey, int parent, String name) {
        return leafBuilder(partitionKey, parent, name, false);
    }

    private EscfColumnBuilder leafBuilder(int partitionKey, int parent, String name, boolean everyRow) {
        assert rowBuffer.isStarted() == false : "column written while a staged row is not committed";
        assert columnsPartition == NO_PARTITION || columnsPartition == partitionKey
            : "columns of partition [" + partitionKey + "] written while those of [" + columnsPartition + "] are not committed";
        columnsPartition = partitionKey;
        final int leaf = schema.appendLeaf(name, parent);
        // A row staged later reads its scratch for every leaf, this one included.
        rowBuffer.ensureScratchCapacity(leaf + 1);
        final Partition partition = getOrCreatePartition(partitionKey);
        ensurePartitionBuilders(partition, schema.leafCount());
        if (everyRow) {
            partition.written.set(leaf);
        }
        return partition.builders.get(leaf);
    }

    /**
     * Commits {@code rows} rows written through the builders that {@link #column} and {@link #sparseColumn} returned, and returns the
     * zero-based index of the first of them within the partition.
     *
     * @throws IllegalStateException if a column was given more than {@code rows} values. Fewer is as much of a mistake for a
     *     {@link #column}, as the values after the row that was skipped are then one row early, but it is only asserted on.
     */
    public int commitRows(int partitionKey, int rows) {
        assert rows > 0 : "no rows to commit";
        final Partition partition = getOrCreatePartition(partitionKey);
        ensurePartitionBuilders(partition, schema.leafCount());
        final int firstRow = partition.docCount;
        final int docCount = firstRow + rows;
        for (int c = 0; c < partition.builders.size(); c++) {
            EscfColumnBuilder builder = partition.builders.get(c);
            int missing = docCount - builder.nextAppendRow();
            if (missing < 0) {
                throw new IllegalStateException(
                    "column [" + schema.getFullPath(c) + "] has [" + -missing + "] more rows than the [" + rows + "] committed"
                );
            }
            assert missing == 0 || partition.written.get(c) == false
                : "column [" + schema.getFullPath(c) + "] was given [" + (rows - missing) + "] values for [" + rows + "] rows";
            builder.addAbsents(missing);
        }
        partition.written.clear();
        columnsPartition = NO_PARTITION;
        partition.docCount = docCount;
        return firstRow;
    }

    /**
     * Finalizes all column builders for {@code partitionKey} and returns the resulting
     * {@link EscfBatch}. The batch owns the column buffers; close it to release them.
     * The partition entry is cleared; calling this twice for the same key is an error.
     */
    public EscfBatch buildPartition(int partitionKey) {
        final Partition partition = partitionKey < partitions.length ? partitions[partitionKey] : null;
        if (partition == null) {
            throw new IllegalStateException("no committed rows for partition [" + partitionKey + "] (already built or never written)");
        }
        final int leafCount = schema.leafCount();
        ensurePartitionBuilders(partition, leafCount);
        final EscfColumnData[] columns = new EscfColumnData[leafCount];
        for (int c = 0; c < leafCount; c++) {
            columns[c] = partition.builders.get(c).finish(partition.docCount);
        }
        // Clear the partition so close() skips it; a second call throws above.
        partitions[partitionKey] = null;
        // Each column owns its recycler-backed buffers; the batch releases them all on close.
        return new EscfBatch(schema, partition.docCount, columns, Releasables.wrap(columns));
    }

    /** Returns the number of rows committed to {@code partitionKey}, or 0 if none. */
    public int docCount(int partitionKey) {
        Partition partition = partitionKey < partitions.length ? partitions[partitionKey] : null;
        return partition == null ? 0 : partition.docCount;
    }

    /**
     * The memory of the partitions not built yet, heap and recycled pages. It is never less than what their batches report.
     */
    public long ramBytesUsed() {
        long bytes = 0;
        for (Partition partition : partitions) {
            if (partition != null) {
                bytes += EscfBatch.BASE_RAM_BYTES_USED;
                for (EscfColumnBuilder builder : partition.builders) {
                    bytes += builder.ramBytesUsed();
                }
            }
        }
        return bytes;
    }

    /** Returns {@code true} if at least one row has been committed to {@code partitionKey}. */
    public boolean hasPartition(int partitionKey) {
        return partitionKey < partitions.length && partitions[partitionKey] != null;
    }

    /** Returns the full dot-separated path for leaf column {@code columnIndex}, with caching. */
    public String columnPath(int columnIndex) {
        if (columnIndex >= cachedPath.length) {
            cachedPath = Arrays.copyOf(cachedPath, ArrayUtil.oversize(columnIndex + 1, RamUsageEstimator.NUM_BYTES_OBJECT_REF));
        }
        String path = cachedPath[columnIndex];
        if (path == null) {
            path = schema.getFullPath(columnIndex);
            cachedPath[columnIndex] = path;
        }
        return path;
    }

    /** Releases all uncommitted and unbuilt column builders, freeing their recycler-backed buffers. */
    @Override
    public void close() {
        for (Partition partition : partitions) {
            if (partition != null) {
                Releasables.close(partition.builders);
            }
        }
        Arrays.fill(partitions, null);
    }

    private void drainScratchValue(EscfColumnBuilder builder, int col) {
        final byte type = rowBuffer.scratchType(col);
        switch (type) {
            case SourceValueType.ABSENT -> builder.addAbsent();
            case SourceValueType.NULL -> builder.addNull();
            case SourceValueType.TRUE -> builder.addBoolean(true);
            case SourceValueType.FALSE -> builder.addBoolean(false);
            case SourceValueType.INT, SourceValueType.LONG -> builder.addLong(rowBuffer.scratchNumeric(col));
            case SourceValueType.FLOAT, SourceValueType.DOUBLE -> builder.addDouble(
                Double.longBitsToDouble(rowBuffer.scratchNumeric(col)),
                (XContentString.UTF8Bytes) rowBuffer.scratchVar(col) // the stored spelling, or null
            );
            case SourceValueType.STRING -> builder.addUtf8String((Utf8Value) rowBuffer.scratchVar(col));
            case EscfRowBuffer.UTF8_STRING_ARRAY -> builder.addUtf8StringArray((Utf8Value[]) rowBuffer.scratchVar(col));
            case SourceValueType.BINARY -> addBinary(builder, rowBuffer.scratchVar(col));
            case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> {
                if (rowBuffer.isFloatArray(col)) {
                    builder.addFloatArray(type, (byte[]) rowBuffer.scratchVar(col));
                } else {
                    builder.addArray(type, (byte[]) rowBuffer.scratchVar(col), rowBuffer.scratchLexicalForms(col));
                }
            }
            case SourceValueType.KEY_VALUE -> builder.addKeyValue((byte[]) rowBuffer.scratchVar(col));
            default -> throw new IllegalStateException("unexpected scratch type [" + SourceValueType.name(type) + "]");
        }
    }

    @SuppressWarnings("unchecked") // EscfRowBuffer#binaryField stages either the bytes or their writer
    private static void addBinary(EscfColumnBuilder builder, Object value) {
        if (value instanceof BytesRef bytes) {
            builder.addBinary(bytes);
            return;
        }
        try {
            builder.addBinary((CheckedConsumer<StreamOutput, IOException>) value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Partition getOrCreatePartition(int partitionKey) {
        assert partitionKey >= 0 : "partition key must be a non-negative shard index, got " + partitionKey;
        if (partitionKey >= partitions.length) {
            // Shard indices are bounded well below Integer.MAX_VALUE, so newCap never overflows.
            int newCap = partitions.length;
            while (partitionKey >= newCap) {
                newCap <<= 1;
            }
            partitions = Arrays.copyOf(partitions, newCap);
        }
        Partition partition = partitions[partitionKey];
        if (partition == null) {
            partition = new Partition();
            partitions[partitionKey] = partition;
        }
        return partition;
    }

    /**
     * Ensures the partition has a builder for every leaf. Newly added builders are backfilled with
     * absent rows for prior commits via {@link EscfColumnBuilder#addAbsents(int)}.
     */
    private void ensurePartitionBuilders(Partition partition, int size) {
        while (partition.builders.size() < size) {
            EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT, recycler);
            builder.addAbsents(partition.docCount);
            partition.builders.add(builder);
        }
    }

    private static final class Partition {
        final List<EscfColumnBuilder> builders = new ArrayList<>(INITIAL_CAPACITY);
        /** The leaves whose builders {@link #column} returned since the last {@link #commitRows}, which have a value for every row. */
        final BitSet written = new BitSet();
        int docCount;
    }
}
