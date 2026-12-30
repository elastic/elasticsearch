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
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.transport.BytesRefRecycler;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

/**
 * Builds one {@link EscfBatch} column by column, for a writer whose rows are already held by column, such as ES|QL's
 * {@code INTO}, which writes the blocks of a page.
 *
 * <p>Unlike {@link EscfBatchBuilder}, which encodes documents that come in row by row and keeps the shape of their
 * {@code _source}, this builder only promises that each value is indexed and read back as it was written. Its columns use
 * {@link EscfColumnBuilder.CollisionPolicy#MERGE_PRESERVE_ABSENTS}: a column that holds single values and arrays of the same
 * kind is one {@link EscfColumnKind#ARRAY} column, which the batch mappers take, rather than a {@link EscfColumnKind#UNION},
 * whichever order the rows come in. A stored {@code _source} then shows a single value of such a column as an array of one.
 *
 * <p>Only {@link EscfColumnKind#LONG}, {@link EscfColumnKind#DOUBLE}, {@link EscfColumnKind#STRING} and
 * {@link EscfColumnKind#BINARY} values merge, as those are the kinds an {@link EscfColumnKind#ARRAY} column holds. A column
 * that holds an array of another kind, such as an array of booleans, or an array whose elements are of different kinds, such
 * as longs and strings, is a {@link EscfColumnKind#UNION}.
 *
 * <p>Usage: write each column of a run of rows into the builder that {@link #column(String)} returns, then call
 * {@link #commitRows(int)}. Repeat for further runs, then call {@link #build()} once.
 */
public final class EscfColumnBatchBuilder implements Releasable {

    /** Parent index of top-level fields. */
    static final int ROOT = 0;

    private final Recycler<BytesRef> recycler;
    private final SourceSchema schema = new SourceSchema();
    /** The builder of each leaf, by leaf index. */
    private final List<EscfColumnBuilder> columns = new ArrayList<>();
    /** The leaves whose builders {@link #column} returned since the last {@link #commitRows}. */
    private final BitSet written = new BitSet();
    private int docCount;
    private boolean built;

    /** Creates a builder using the non-recycling recycler (suitable for tests). */
    public EscfColumnBatchBuilder() {
        this(BytesRefRecycler.NON_RECYCLING_INSTANCE);
    }

    /** Creates a builder using {@code recycler} to back column byte buffers. */
    public EscfColumnBatchBuilder(Recycler<BytesRef> recycler) {
        this.recycler = recycler;
    }

    /**
     * Returns the builder of the top-level leaf {@code name}, adding the leaf if it is new. The builder is at the committed row
     * count, with every row committed so far absent if the leaf is new. The caller appends one value for each row of a run of
     * rows to it, in row order, with {@link EscfColumnBuilder#addAbsent()} for a row that has none, and then calls
     * {@link #commitRows(int)} with the number of rows. A leaf whose builder is not asked for is absent in those rows.
     *
     * <p>The values land in the column right away, so a caller that fails before {@link #commitRows(int)} must discard this
     * builder.
     */
    public EscfColumnBuilder column(String name) {
        return leafBuilder(ROOT, name, true);
    }

    /**
     * As {@link #column(String)}, for a field whose name is a path: the leaf is the last part of {@code path}, under an object for
     * each part before it, so that {@code a.b.c} is the leaf {@code c} of the object {@code b} of the object {@code a}.
     *
     * <p>A document parser reads a dotted name as the objects it stands for, but each name by itself: two leaves with the names
     * {@code a.values} and {@code a.counts} reach the mapper of {@code a} as an object with {@code values} and an object with
     * {@code counts}. A field that takes its values as one object, such as a {@code histogram} or an
     * {@code aggregate_metric_double}, refuses both. Under one object they reach it as one.
     *
     * <p>A name with an empty or blank part, such as {@code a..b} or {@code .a}, is not a path. It is the top-level leaf
     * {@code path}, as {@link #column(String)} adds it, and whoever reads the batch refuses it as it would any such name.
     */
    public EscfColumnBuilder pathColumn(String path) {
        if (isPath(path) == false) {
            return column(path);
        }
        int parent = ROOT;
        int start = 0;
        for (int dot = path.indexOf('.'); dot >= 0; dot = path.indexOf('.', start)) {
            parent = object(parent, path.substring(start, dot));
            start = dot + 1;
        }
        return leafBuilder(parent, path.substring(start), true);
    }

    /** Whether {@code name} has a dot, and something other than whitespace before, after and between its dots. */
    private static boolean isPath(String name) {
        boolean dotted = false;
        boolean named = false;
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c == '.') {
                if (named == false) {
                    return false;
                }
                dotted = true;
                named = false;
            } else if (Character.isWhitespace(c) == false) {
                named = true;
            }
        }
        return dotted && named;
    }

    /** Returns the index of the object {@code name} under {@code parent}, adding it if it is new. */
    int object(int parent, String name) {
        return schema.appendNonLeaf(name, parent);
    }

    /**
     * As {@link #column(String)}, for a leaf under the object {@code parent}, which is {@link #ROOT} or what
     * {@link #object(int, String)} returned, that only some rows of the run have a value for, such as a field of an object whose
     * fields change from one row to the next. The caller makes the rows before a value absent itself, and does not have to write
     * the rows after the last value: {@link #commitRows(int)} makes those absent.
     */
    EscfColumnBuilder sparseColumn(int parent, String name) {
        return leafBuilder(parent, name, false);
    }

    /**
     * Returns the columns for the top-level field {@code name} whose values are objects, see {@link EscfObjectColumns}. Nothing
     * is added until a field of an object is written.
     */
    public EscfObjectColumns objectColumns(String name) {
        return new EscfObjectColumns(this, name);
    }

    private EscfColumnBuilder leafBuilder(int parent, String name, boolean everyRow) {
        assert built == false : "column written after the batch was built";
        final int leaf = schema.appendLeaf(name, parent);
        while (columns.size() <= leaf) {
            EscfColumnBuilder column = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE_PRESERVE_ABSENTS, recycler);
            column.addAbsents(docCount);
            columns.add(column);
        }
        if (everyRow) {
            written.set(leaf);
        }
        return columns.get(leaf);
    }

    /**
     * Commits {@code rows} rows written through the builders that {@link #column} returned and through {@link #objectColumns},
     * and returns the zero-based index of the first of them.
     *
     * @throws IllegalStateException if a column was given more than {@code rows} values. Fewer is as much of a mistake for a
     *     {@link #column}, as the values after the row that was skipped are then one row early, but it is only asserted on.
     */
    public int commitRows(int rows) {
        assert rows > 0 : "no rows to commit";
        assert built == false : "rows committed after the batch was built";
        final int firstRow = docCount;
        final int newDocCount = firstRow + rows;
        for (int c = 0; c < columns.size(); c++) {
            EscfColumnBuilder column = columns.get(c);
            int missing = newDocCount - column.nextAppendRow();
            if (missing < 0) {
                throw new IllegalStateException(
                    "column [" + schema.getFullPath(c) + "] has [" + -missing + "] more rows than the [" + rows + "] committed"
                );
            }
            assert missing == 0 || written.get(c) == false
                : "column [" + schema.getFullPath(c) + "] was given [" + (rows - missing) + "] values for [" + rows + "] rows";
            column.addAbsents(missing);
        }
        written.clear();
        docCount = newDocCount;
        return firstRow;
    }

    /** The number of rows committed. */
    public int docCount() {
        return docCount;
    }

    /**
     * The memory of the columns while the batch is not built, heap and recycled pages. It is never less than what the batch
     * reports.
     */
    public long ramBytesUsed() {
        if (built) {
            return 0;
        }
        long bytes = EscfBatch.BASE_RAM_BYTES_USED;
        for (EscfColumnBuilder column : columns) {
            bytes += column.ramBytesUsed();
        }
        return bytes;
    }

    /**
     * Finishes every column and returns the batch of the committed rows. The batch owns the column buffers; close it to release
     * them. Can only be called once.
     */
    public EscfBatch build() {
        return build(() -> {});
    }

    /**
     * Like {@link #build()}, and the batch runs {@code afterClose} once it released the column buffers.
     */
    public EscfBatch build(Releasable afterClose) {
        if (built) {
            throw new IllegalStateException("batch already built");
        }
        assert written.isEmpty() : "batch built while columns are not committed";
        built = true;
        final EscfColumnData[] data = new EscfColumnData[columns.size()];
        for (int c = 0; c < data.length; c++) {
            data[c] = columns.get(c).finish(docCount);
        }
        // Each column owns its recycler-backed buffers; the batch releases them all on close.
        return new EscfBatch(schema, docCount, data, Releasables.wrap(Releasables.wrap(data), afterClose));
    }

    /** Releases the column builders, unless the batch was built, which then owns their buffers. */
    @Override
    public void close() {
        Releasables.close(columns);
    }
}
