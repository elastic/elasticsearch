/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IntsRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SourceValueType;

/**
 * An ESCF column whose values are all arrays of a single fixed primitive element kind, stored in a
 * columnar list layout: a per-row element-range offset vector ({@code offsets}) over a single dense
 * primitive {@code child} sub-column. Row {@code d}'s elements are the child elements in
 * {@code [offsets[d], offsets[d + 1])}. There are no inline arrays.
 *
 * <p>The child is a dense LONG, DOUBLE, FLOAT, BOOL, STRING or BINARY column. Arrays of other element kinds are
 * stored in a {@link EscfColumnKind#UNION} column instead.
 */
final class EscfArrayColumn extends EscfColumn {

    private final EscfColumn child;
    private final IntsRef rowOffsets;

    EscfArrayColumn(int docCount, FixedBitSet validity, EscfColumn child, IntsRef rowOffsets) {
        super(docCount, validity, SourceValueType.FIXED_ARRAY);
        assert isValidChildKind(child.kind()) : "invalid array child kind [" + EscfColumnKind.name(child.kind()) + "]";
        assert child.validity == null : "array child must not have absent rows";
        this.child = child;
        this.rowOffsets = rowOffsets;
    }

    private static boolean isValidChildKind(byte kind) {
        return switch (kind) {
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE, EscfColumnKind.FLOAT, EscfColumnKind.BOOL, EscfColumnKind.STRING,
                EscfColumnKind.BINARY -> true;
            default -> false;
        };
    }

    EscfColumn child() {
        return child;
    }

    IntsRef rowOffsets() {
        return rowOffsets;
    }

    @Override
    public byte kind() {
        return EscfColumnKind.ARRAY;
    }

    /** Ignores {@code countNulls}; over-reporting only sends the batch to the row path. */
    @Override
    public boolean hasMultiValueDoc(boolean countNulls) {
        final int[] offs = rowOffsets.ints;
        final int base = rowOffsets.offset;
        for (int d = 0; d < docCount; d++) {
            if (offs[base + d + 1] - offs[base + d] > 1) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the element (child) column kind, so callers can decide whether the array values are
     * directly usable as byte-strings (kind == {@link EscfColumnKind#STRING}) without iterating.
     */
    @Override
    public byte leafValueKind() {
        return child.kind();
    }

    @Override
    byte typeByteForPresent(int row) {
        return SourceValueType.FIXED_ARRAY;
    }

    @Override
    public ArrayReader getArrayValue(int row) {
        final int from = intAt(rowOffsets, row);
        final EscfColumnCursor elements = child.cursor();
        elements.advanceTo(from);
        return new ColumnarArrayReader(elements, intAt(rowOffsets, row + 1) - from);
    }

    @Override
    public float[] numericArrayAsFloats(int row, int length) {
        return readFloats(child.cursor(), row, length);
    }

    /**
     * The elements of {@code row} narrowed to floats, read in bulk through {@code elements}, a cursor over the child that is not
     * past the row's first element and is moved to it, or {@code null} when the child is not numeric or the row does not have
     * exactly {@code length} elements.
     */
    @Nullable
    private float[] readFloats(EscfColumnCursor elements, int row, int length) {
        final int from = intAt(rowOffsets, row);
        if (intAt(rowOffsets, row + 1) - from != length) {
            return null;
        }
        if (elements instanceof EscfFloatColumn.FloatCursor floats) {
            final float[] dst = new float[length];
            if (length > 0) {
                floats.advanceTo(from);
                floats.readFloats(dst);
            }
            return dst;
        }
        if (elements instanceof AbstractFixed64Column.Fixed64Cursor numbers) {
            final float[] dst = new float[length];
            if (length > 0) {
                numbers.advanceTo(from);
                numbers.readFloats(dst);
            }
            return dst;
        }
        return null;
    }

    @Override
    public int sizeInBytes(int row) {
        return isAbsent(row) ? 0 : elementsSizeInBytes(child.kind(), intAt(rowOffsets, row), intAt(rowOffsets, row + 1));
    }

    @Override
    public EscfColumnCursor cursor() {
        return new ArrayCursor(this);
    }

    /**
     * The cursor of an ARRAY column, which reads the run of child elements the row it is on holds. It keeps a cursor over the
     * child, which every row moves forward to its first element and hands a copy of to its {@link ColumnarArrayReader}, so the
     * element cursor walks the child once along with the rows.
     */
    private static final class ArrayCursor extends EscfColumnCursor {

        private final EscfColumnCursor elements;

        ArrayCursor(EscfArrayColumn column) {
            super(column);
            this.elements = column.child.cursor();
        }

        private ArrayCursor(ArrayCursor other) {
            super(other);
            this.elements = other.elements.copy();
        }

        private EscfArrayColumn column() {
            return (EscfArrayColumn) column;
        }

        @Override
        public ArrayCursor copy() {
            return new ArrayCursor(this);
        }

        @Override
        public ArrayReader arrayValue() {
            final int row = current();
            final IntsRef rowOffsets = column().rowOffsets;
            final int from = intAt(rowOffsets, row);
            elements.advanceTo(from);
            return new ColumnarArrayReader(elements.copy(), intAt(rowOffsets, row + 1) - from);
        }

        @Override
        public float[] numericArrayAsFloats(int length) {
            return column().readFloats(elements, current(), length);
        }

        @Override
        int sizeOfPresent() {
            final int row = current();
            final EscfArrayColumn column = column();
            return column.elementsSizeInBytes(column.child.kind(), intAt(column.rowOffsets, row), intAt(column.rowOffsets, row + 1));
        }
    }

    @Override
    public void addSizesInBytes(int[] sizes) {
        final byte childKind = child.kind();
        final int[] offs = rowOffsets.ints;
        final int base = rowOffsets.offset;
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += elementsSizeInBytes(childKind, offs[base + d], offs[base + d + 1]);
            }
            return;
        }
        final EscfColumnCursor rows = cursor();
        while (rows.nextPresent()) {
            final int d = rows.row();
            sizes[d] += elementsSizeInBytes(childKind, offs[base + d], offs[base + d + 1]);
        }
    }

    @Override
    public void addMeteredSizes(long[] sizes, MeteringModel model) {
        final byte childKind = child.kind();
        final int[] offs = rowOffsets.ints;
        final int base = rowOffsets.offset;
        if (validity == null) {
            for (int d = 0; d < docCount; d++) {
                sizes[d] += meteredElements(childKind, offs[base + d], offs[base + d + 1], model);
            }
            return;
        }
        final EscfColumnCursor rows = cursor();
        while (rows.nextPresent()) {
            final int d = rows.row();
            sizes[d] += meteredElements(childKind, offs[base + d], offs[base + d + 1], model);
        }
    }

    /**
     * The size {@code model} meters the child elements in {@code [elemFrom, elemTo)}: a string or binary child per element
     * from its offsets, as a model need not be additive over elements, a fixed-64 child from the element count.
     * Any other kind is promoted to {@link EscfColumnKind#UNION} in {@link EscfColumnBuilder#addArray}.
     */
    private long meteredElements(byte childKind, int elemFrom, int elemTo, MeteringModel model) {
        return switch (childKind) {
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> {
                final AbstractVarColumn values = (AbstractVarColumn) child;
                final boolean binary = childKind == EscfColumnKind.BINARY;
                long size = 0;
                for (int e = elemFrom; e < elemTo; e++) {
                    size += binary ? model.binaryBytes(values.valueLength(e)) : model.stringBytes(values.valueLength(e));
                }
                yield size;
            }
            case EscfColumnKind.BOOL -> (elemTo - elemFrom) * model.booleanBytes();
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE, EscfColumnKind.FLOAT -> (elemTo - elemFrom) * model.numberBytes();
            // Any other kind is promoted to a union
            default -> throw new IllegalStateException("unexpected array child kind [" + EscfColumnKind.name(childKind) + "]");
        };
    }

    /**
     * The size of the child elements in {@code [elemFrom, elemTo)}: a string element counts its UTF-8
     * bytes, a boolean counts its former inline tag and other elements count {@link SourceValueType#elemDataSize}
     * of their type (floored at 0, so a binary element counts 0 bytes). The child is a dense
     * column of one kind, so {@code childKind} settles the per-element size for the whole range: a string
     * child is sized from its cumulative offsets and a fixed-64 child from the element count, without a
     * per-element type lookup. Any other kind is promoted to {@link EscfColumnKind#UNION} in
     * {@link EscfColumnBuilder#addArray}.
     */
    private int elementsSizeInBytes(byte childKind, int elemFrom, int elemTo) {
        return switch (childKind) {
            case EscfColumnKind.STRING -> ((AbstractVarColumn) child).valueLength(elemFrom, elemTo);
            // A FLOAT child counts 8 bytes per element as well, as these elements did when they were stored as DOUBLEs, so
            // that the size does not depend on how the batch stores them.
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE, EscfColumnKind.FLOAT -> (elemTo - elemFrom) * Long.BYTES;
            // Inline boolean arrays stored a TRUE or FALSE tag per element. Keep the row size stable across upgrades.
            case EscfColumnKind.BOOL -> elemTo - elemFrom;
            case EscfColumnKind.BINARY -> 0;
            // Any other kind is promoted to a union
            default -> throw new IllegalStateException("unexpected array child kind [" + EscfColumnKind.name(childKind) + "]");
        };
    }

    /**
     * Returns an element-granular {@link LongTupleCursor} over this array column's fixed-64 element
     * values. The child column must be an {@link AbstractFixed64Column} (LONG or DOUBLE); throws
     * {@link UnsupportedOperationException} otherwise.
     *
     * <p>As with {@link AbstractFixed64Column#longCursor()}, the yielded {@code longValue()} is the
     * <em>raw 64-bit stored word</em>: the long value for a {@link EscfLongColumn} child, and
     * {@code Double.doubleToRawLongBits(d)} for a {@link EscfDoubleColumn} child.
     *
     * <p>For multi-valued rows the same row-id is returned once per element. Empty rows (zero-width
     * offset range) and absent rows (no elements) are skipped automatically.
     */
    // TODO: this cursor is what we need for Lucene integration. At the mapper level we will eventually need a cursor which maintains empty
    // arrays. Add that when needed.
    @Override
    public LongTupleCursor longCursor() {
        if (!(child instanceof AbstractFixed64Column fixedChild)) {
            throw new UnsupportedOperationException(
                "longCursor() requires a fixed-64 child column, got: " + EscfColumnKind.name(child.kind())
            );
        }
        final int numRows = docCount;
        final int[] offs = rowOffsets.ints;
        final int base = rowOffsets.offset;
        final AbstractFixed64Column.DenseLongValuesCursor values = fixedChild.longValuesCursor();
        final int startElem = offs[base];
        if (numRows > 0 && startElem > 0) {
            values.skip(startElem); // this window starts mid-child because sliceInternal keeps the child unsliced
        }
        return new LongTupleCursor() {
            private int currentDoc = -1;
            private int rowEnd = startElem;  // element index one past the last element of the current row
            private int remainingInRow;
            private long currentValue;

            @Override
            public int nextDoc() {
                // Advance past rows with no elements (empty arrays and absent rows are both zero-width).
                while (remainingInRow == 0) {
                    if (currentDoc + 1 >= numRows) {
                        return DocIdSetIterator.NO_MORE_DOCS;
                    }
                    currentDoc++;
                    // Rows are contiguous: one offset read per row, zero per mid-row element.
                    int nextEnd = offs[base + currentDoc + 1];
                    remainingInRow = nextEnd - rowEnd;
                    rowEnd = nextEnd;
                }
                remainingInRow--;
                currentValue = values.nextLong();
                return currentDoc;
            }

            @Override
            public long longValue() {
                return currentValue;
            }
        };
    }

    /**
     * Returns an element-granular {@link ObjectTupleCursor}{@code <BytesRef>} over this array
     * column's byte-string element values. The child column must be a var-width (STRING or BINARY)
     * column; throws {@link UnsupportedOperationException} otherwise.
     *
     * <p>For multi-valued rows the same row-id is returned once per element. Empty rows (zero-width
     * offset range) and absent rows (no elements) are skipped automatically.
     *
     * @param retainValues {@code false} to reuse a single {@link BytesRef} across the whole scan (valid
     *                     only until the next {@link ObjectTupleCursor#nextDoc()}, and allocation-free);
     *                     {@code true} to hand back a fresh {@link BytesRef} per element, which matters for
     *                     multi-valued rows whose elements are all held live at once
     */
    // TODO: this cursor is what we need for Lucene integration. At the mapper level we will eventually need a cursor which maintains empty
    // arrays. Add that when needed.
    @Override
    public ObjectTupleCursor<BytesRef> bytesRefCursor(boolean retainValues) {
        if (!(child instanceof AbstractVarColumn varChild)) {
            throw new UnsupportedOperationException(
                "bytesRefCursor() requires a var-width child column, got: " + EscfColumnKind.name(child.kind())
            );
        }
        final int numRows = docCount;
        final int[] offs = rowOffsets.ints;
        final int base = rowOffsets.offset;
        final AbstractVarColumn.DenseBytesRefValuesCursor values = varChild.bytesRefValuesCursor(retainValues);
        final int startElem = offs[base];
        if (numRows > 0 && startElem > 0) {
            values.skip(startElem); // this window starts mid-child because sliceInternal keeps the child unsliced
        }
        return new ObjectTupleCursor<>() {
            private int currentDoc = -1;
            private int rowEnd = startElem;  // element index one past the last element of the current row
            private int remainingInRow;
            private BytesRef currentValue;

            @Override
            public int nextDoc() {
                // Advance past rows with no elements (empty arrays and absent rows are both zero-width).
                while (remainingInRow == 0) {
                    if (currentDoc + 1 >= numRows) {
                        return DocIdSetIterator.NO_MORE_DOCS;
                    }
                    currentDoc++;
                    // Rows are contiguous: one offset read per row, zero per mid-row element.
                    int nextEnd = offs[base + currentDoc + 1];
                    remainingInRow = nextEnd - rowEnd;
                    rowEnd = nextEnd;
                }
                remainingInRow--;
                currentValue = values.nextValue();
                return currentDoc;
            }

            @Override
            public BytesRef value() {
                return currentValue;
            }
        };
    }

    @Override
    EscfColumn sliceInternal(@Nullable EscfColumnCursor fromCursor, EscfColumnCursor toCursor) {
        final int from = fromCursor == null ? 0 : fromCursor.row();
        final int count = toCursor.row() - from;
        // Child stays full/unsliced — the element cursors walk it by absolute element indices.
        return new EscfArrayColumn(count, windowValidity(validity, from, count), child, sliceOffsets(rowOffsets, from, count));
    }

    @Override
    @Nullable
    BytesReference payload() {
        return null;
    }

    @Override
    EscfColumnData toColumnData() {
        int[] newRowOffsets = rebasedOffsets(rowOffsets, docCount);
        int elemFrom = intAt(rowOffsets, 0);
        int elemTo = intAt(rowOffsets, docCount);
        // Slice the child to the element range referenced by this window, then materialize it.
        // TODO: remove once sliceInternal slices the child too, so that it holds only the elements of this window: part 9 of
        // https://github.com/elastic/elasticsearch/issues/170160
        EscfColumnCursor elements = child.cursor();
        elements.advanceTo(elemFrom);
        EscfColumnCursor start = elements.copy();
        elements.advanceTo(elemTo);
        EscfColumnData childData = elements.slice(start).toColumnData();
        return EscfColumnData.ofArray(docCount, validity, newRowOffsets, childData);
    }
}
