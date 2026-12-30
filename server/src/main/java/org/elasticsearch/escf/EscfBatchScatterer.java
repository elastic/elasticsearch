/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IntsRef;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

import java.util.Arrays;

/**
 * Scatters a single {@link EscfBatch} into per-partition batches, where {@code partitionIds[row]}
 * gives the destination partition for each row.
 *
 * <p>Values are never decoded into Java scalars and re-encoded — BOOL uses bitset reads, fixed
 * 64-bit kinds (LONG, DOUBLE) copy raw words, and var-width kinds (STRING, BINARY, UNION) copy
 * opaque byte payloads. Kind hints are applied up front so all-absent partitions preserve the
 * source column's kind, and UNION stays UNION in every partition.
 *
 * <p>Reusable: scratch arrays grow as needed; call {@link #close()} to release in-flight state.
 * The recycler is not owned by this class. Must live in {@code org.elasticsearch.escf} for
 * package-private access to {@link EscfBatch}, {@link EscfColumn} subtypes, and
 * {@link EscfColumnBuilder}.
 */
public final class EscfBatchScatterer implements Releasable {

    private final Recycler<BytesRef> recycler;

    /** Per-partition column builders; grown as needed; nulled out after scatter. */
    private EscfColumnBuilder[] builders = new EscfColumnBuilder[0];

    /** {@code columns[p][c]} holds finished column data for partition {@code p}, column {@code c}. */
    private EscfColumnData[][] columns = new EscfColumnData[0][];

    public EscfBatchScatterer(Recycler<BytesRef> recycler) {
        this.recycler = recycler;
    }

    /**
     * Scatters {@code source}'s rows into {@code partitionCount} new batches.
     *
     * <p>Returns an array of length {@code partitionCount}; partitions with no rows have a
     * {@code null} entry. Each non-null batch owns its buffers and must be closed by the caller.
     * The schema is shared, not copied. The source may be closed immediately after this returns.
     *
     * @throws IllegalArgumentException if any partitionId is outside {@code [0, partitionCount)} or
     *                                  if {@code partitionIds.length < source.docCount()}
     */
    public EscfBatch[] scatter(EscfBatch source, int[] partitionIds, int partitionCount) {
        if (partitionCount <= 0) {
            throw new IllegalArgumentException("partitionCount must be positive, got " + partitionCount);
        }
        final int docCount = source.docCount();
        if (partitionIds.length < docCount) {
            throw new IllegalArgumentException(
                "partitionIds length " + partitionIds.length + " is shorter than source docCount " + docCount
            );
        }

        // Count pass: validate partitionIds and build per-partition row counts.
        int[] destCounts = new int[partitionCount];
        for (int row = 0; row < docCount; row++) {
            int p = partitionIds[row];
            if (p < 0 || p >= partitionCount) {
                throw new IllegalArgumentException("partitionIds[" + row + "] = " + p + " is out of [0, " + partitionCount + ")");
            }
            destCounts[p]++;
        }

        // columnCount() == schema.leafCount(); columns array must match.
        final int columnCount = source.columnCount();

        // Grow scratch arrays if needed.
        if (builders.length < partitionCount) {
            builders = new EscfColumnBuilder[partitionCount];
        }
        if (columns.length < partitionCount) {
            columns = new EscfColumnData[partitionCount][];
        }
        for (int p = 0; p < partitionCount; p++) {
            if (destCounts[p] > 0) {
                columns[p] = new EscfColumnData[columnCount];
            }
        }

        // Scatter all columns. Track per-partition "next row" counters so positional writes work.
        int[] destRow = new int[partitionCount];
        try {
            for (int c = 0; c < columnCount; c++) {
                EscfColumn col = source.column(c);
                scatterColumn(col, partitionIds, destCounts, destRow, c);
            }
        } catch (Exception e) {
            releaseInFlight();
            throw e;
        }

        // All columns built. Now construct EscfBatch objects in a non-throwing loop.
        // After handoff, null the columns field so close() does not double-release them.
        EscfBatch[] results = new EscfBatch[partitionCount];
        for (int p = 0; p < partitionCount; p++) {
            if (destCounts[p] > 0) {
                EscfColumnData[] partCols = columns[p];
                columns[p] = null;
                results[p] = new EscfBatch(source.schema(), destCounts[p], partCols, Releasables.wrap(partCols));
            }
        }
        return results;
    }

    /** Releases in-flight builders and column data not yet handed off. Safe to call at any point. */
    @Override
    public void close() {
        releaseInFlight();
    }

    private void scatterColumn(EscfColumn col, int[] partitionIds, int[] destCounts, int[] destRow, int columnIndex) {
        // Reset per-partition row counters for this column pass.
        Arrays.fill(destRow, 0, destCounts.length, 0);

        // Create one builder per non-empty partition and apply the kind hint so that all-absent
        // partitions finish with the source column's kind rather than the default all-absent LONG.
        int partitionCount = destCounts.length;
        for (int p = 0; p < partitionCount; p++) {
            if (destCounts[p] > 0) {
                EscfColumnBuilder b = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.SPLIT, recycler);
                applyHint(b, col);
                builders[p] = b;
            }
        }

        byte kind = col.kind();
        switch (kind) {
            // Branch 1: bitset
            case EscfColumnKind.BOOL -> scatterBool(col, partitionIds, destRow);
            // Branch 2: fixed 64-bit words (LONG and DOUBLE share one loop via setRawFixed64)
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE -> scatterFixed64((AbstractFixed64Column) col, partitionIds, destRow);
            case EscfColumnKind.ARRAY -> scatterArray((EscfArrayColumn) col, partitionIds, destRow);
            // Branch 3: var-width byte ranges (STRING, BINARY, UNION)
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> scatterVarWidth(col, partitionIds, destRow);
            case EscfColumnKind.UNION -> scatterUnion((EscfUnionColumn) col, partitionIds, destRow);
            default -> throw new IllegalStateException("Unknown column kind: " + EscfColumnKind.name(kind));
        }

        // Finish all builders for this column, storing in columns[p][columnIndex].
        for (int p = 0; p < partitionCount; p++) {
            if (builders[p] != null) {
                try {
                    columns[p][columnIndex] = builders[p].finish(destCounts[p]);
                } finally {
                    builders[p] = null;
                }
            }
        }
    }

    /** Applies a kind hint so all-absent partitions preserve the source column's kind. */
    private static void applyHint(EscfColumnBuilder builder, EscfColumn col) {
        switch (col.kind()) {
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE, EscfColumnKind.BOOL, EscfColumnKind.STRING, EscfColumnKind.BINARY -> builder
                .hintScalar(col.kind());
            case EscfColumnKind.ARRAY -> builder.hintArray(((EscfArrayColumn) col).child().kind());
            case EscfColumnKind.UNION -> builder.hintUnion();
            default -> throw new IllegalStateException("Unknown column kind: " + EscfColumnKind.name(col.kind()));
        }
    }

    private void scatterBool(EscfColumn col, int[] partitionIds, int[] destRow) {
        EscfColumnCursor rows = col.cursor();
        while (rows.next()) {
            int p = partitionIds[rows.row()];
            if (rows.isPresent()) {
                builders[p].setBoolean(destRow[p], rows.booleanValue());
            }
            // Absent rows: fillGapTo in finish() will back-fill.
            destRow[p]++;
        }
    }

    /**
     * Scatters a LONG or DOUBLE column. Both store raw 64-bit LE words, so they share a loop via
     * {@link EscfColumnBuilder#setRawFixed64} with no decode/re-encode; and a DOUBLE value's stored spelling, if any.
     */
    private void scatterFixed64(AbstractFixed64Column col, int[] partitionIds, int[] destRow) {
        byte kind = col.kind();
        // Every fixed-64 column's cursor is a Fixed64Cursor; a DOUBLE column's is a DoubleCursor, which also reads spellings.
        AbstractFixed64Column.Fixed64Cursor rows = (AbstractFixed64Column.Fixed64Cursor) col.cursor();
        EscfDoubleColumn.DoubleCursor spellings = rows instanceof EscfDoubleColumn.DoubleCursor doubles ? doubles : null;
        BytesRef scratch = new BytesRef();
        while (rows.next()) {
            int p = partitionIds[rows.row()];
            if (rows.isPresent()) {
                BytesRef lexicalForm = spellings == null ? null : spellings.lexicalFormBytes(scratch);
                builders[p].setRawFixed64(destRow[p], kind, rows.rawLong(), lexicalForm);
            }
            // Absent rows: fillGapTo in finish() will back-fill.
            destRow[p]++;
        }
    }

    private void scatterArray(EscfArrayColumn col, int[] partitionIds, int[] destRow) {
        EscfColumn child = col.child();
        byte childKind = child.kind();

        IntsRef rowOffsets = col.rowOffsets();
        int[] offs = rowOffsets.ints;
        int base = rowOffsets.offset;

        // The child is kept unsliced by sliceInternal, so skip the first offs[base] elements
        // (which belong to rows before this window's start).
        int startElem = offs[base];
        EscfColumnCursor rows = col.cursor();

        switch (childKind) {
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE -> {
                // Both LONG and DOUBLE: raw 64-bit words via appendFixedBits (no decode/re-encode). A DOUBLE element's stored
                // spelling, if any, is looked up by its index in the unsliced child.
                var childCursor = ((AbstractFixed64Column) child).longValuesCursor();
                EscfColumnCursor spellings = spellingsCursor(child);
                BytesRef scratch = new BytesRef();
                if (startElem > 0) {
                    childCursor.skip(startElem);
                }
                int elem = startElem;
                while (rows.next()) {
                    int row = rows.row();
                    int p = partitionIds[row];
                    int elemCount = offs[base + row + 1] - offs[base + row];
                    if (rows.isPresent()) {
                        builders[p].beginArray(destRow[p]);
                        for (int e = 0; e < elemCount; e++) {
                            BytesRef lexicalForm = lexicalForm(spellings, elem + e, scratch);
                            builders[p].appendFixedBits(childKind, childCursor.nextLong(), lexicalForm);
                        }
                        builders[p].endArray();
                    }
                    elem += elemCount;
                    // Absent row: child elements take up zero space (zero-width offset range).
                    destRow[p]++;
                }
            }
            case EscfColumnKind.BOOL -> {
                EscfColumnCursor elements = child.cursor();
                while (rows.next()) {
                    int row = rows.row();
                    int p = partitionIds[row];
                    if (rows.isPresent()) {
                        builders[p].beginArray(destRow[p]);
                        for (int e = offs[base + row]; e < offs[base + row + 1]; e++) {
                            elements.advanceTo(e);
                            builders[p].appendBoolean(elements.booleanValue());
                        }
                        builders[p].endArray();
                    }
                    destRow[p]++;
                }
            }
            case EscfColumnKind.FLOAT -> {
                // Raw 32-bit float bits via appendFloatBits, so the partitions keep the 4-byte child.
                EscfFloatColumn.FloatCursor floats = new EscfFloatColumn.FloatCursor((EscfFloatColumn) child);
                int elem = startElem;
                while (rows.next()) {
                    int row = rows.row();
                    int p = partitionIds[row];
                    int elemCount = offs[base + row + 1] - offs[base + row];
                    if (rows.isPresent()) {
                        builders[p].beginArray(destRow[p]);
                        for (int e = 0; e < elemCount; e++) {
                            floats.advanceTo(elem + e);
                            builders[p].appendFloatBits(floats.rawBits());
                        }
                        builders[p].endArray();
                    }
                    elem += elemCount;
                    destRow[p]++;
                }
            }
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> {
                // Var-width children: opaque byte payloads via a dense cursor.
                var childCursor = ((AbstractVarColumn) child).bytesRefValuesCursor(false);
                if (startElem > 0) {
                    childCursor.skip(startElem);
                }
                while (rows.next()) {
                    int row = rows.row();
                    int p = partitionIds[row];
                    int elemCount = offs[base + row + 1] - offs[base + row];
                    if (rows.isPresent()) {
                        builders[p].beginArray(destRow[p]);
                        if (childKind == EscfColumnKind.STRING) {
                            for (int e = 0; e < elemCount; e++) {
                                builders[p].appendString(childCursor.nextValue());
                            }
                        } else {
                            for (int e = 0; e < elemCount; e++) {
                                builders[p].appendBinary(childCursor.nextValue());
                            }
                        }
                        builders[p].endArray();
                    }
                    destRow[p]++;
                }
            }
            default -> throw new UnsupportedOperationException(
                "EscfBatchScatterer: ARRAY scatter not supported for child kind "
                    + EscfColumnKind.name(childKind)
                    + " (ARRAY/UNION are not valid array children)"
            );
        }
    }

    /** Scatters a STRING or BINARY column; bytes are copied verbatim. */
    private void scatterVarWidth(EscfColumn col, int[] partitionIds, int[] destRow) {
        boolean isString = col.kind() == EscfColumnKind.STRING;
        EscfColumnCursor rows = col.cursor();
        BytesRef scratch = new BytesRef();
        while (rows.next()) {
            int p = partitionIds[rows.row()];
            if (rows.isPresent()) {
                BytesRef value = rows.binaryValue(scratch);
                if (isString) {
                    builders[p].setString(destRow[p], value);
                } else {
                    builders[p].setBinary(destRow[p], value);
                }
            }
            destRow[p]++;
        }
    }

    private void scatterUnion(EscfUnionColumn col, int[] partitionIds, int[] destRow) {
        EscfColumnCursor rows = col.cursor();
        BytesRef scratch = new BytesRef();
        while (rows.next()) {
            int p = partitionIds[rows.row()];
            if (rows.isPresent()) {
                builders[p].addRawUnionRow(rows.typeByte(), rows.binaryValue(scratch));
            } else {
                builders[p].addAbsent();
            }
            destRow[p]++;
        }
    }

    /** A cursor over the stored spellings of {@code column} if it is a DOUBLE column that has some, {@code null} otherwise. */
    @Nullable
    private static EscfColumnCursor spellingsCursor(EscfColumn column) {
        return column instanceof EscfDoubleColumn doubles ? doubles.lexicalFormsCursor() : null;
    }

    /**
     * The stored spelling of {@code row}, read through {@code spellings} after moving it there, or {@code null} when the row has
     * none. The returned ref may be {@code scratch} itself; the builders copy its bytes.
     */
    @Nullable
    private static BytesRef lexicalForm(@Nullable EscfColumnCursor spellings, int row, BytesRef scratch) {
        if (spellings == null) {
            return null;
        }
        spellings.advanceTo(row);
        return spellings.valueLength() > 0 ? spellings.binaryValue(scratch) : null;
    }

    private void releaseInFlight() {
        // close() on a builder is a no-op after finish(), which moved the buffers into the column data.
        for (int p = 0; p < builders.length; p++) {
            if (builders[p] != null) {
                builders[p].close();
                builders[p] = null;
            }
        }
        // Close any finished column data that has not yet been handed off to a batch.
        for (int p = 0; p < columns.length; p++) {
            if (columns[p] != null) {
                Releasables.close(columns[p]);
                columns[p] = null;
            }
        }
    }
}
