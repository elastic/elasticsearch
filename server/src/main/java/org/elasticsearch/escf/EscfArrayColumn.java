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
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SourceValueType;

/**
 * An ESCF column whose values are all arrays of a single fixed primitive element kind, stored in a
 * columnar list layout: a per-row element-range offset vector ({@code offsets}) over a single dense
 * primitive {@code child} sub-column. Row {@code d}'s elements are the child elements in
 * {@code [offsets[d], offsets[d + 1])}, counted from {@code offsets[0]}: a slice shares the offsets of the column it was cut from
 * but holds only its own elements. There are no inline arrays.
 */
final class EscfArrayColumn extends EscfColumn {

    private final EscfColumn child;
    private final IntsRef rowOffsets;

    EscfArrayColumn(int docCount, FixedBitSet validity, EscfColumn child, IntsRef rowOffsets) {
        super(docCount, validity);
        this.child = child;
        this.rowOffsets = rowOffsets;
        assert child.docCount() == intAt(rowOffsets, docCount) - intAt(rowOffsets, 0) : "child holds other elements than the rows";
    }

    /** The index into {@link #child} of the first element of row {@code row}, or of the end for {@code row == docCount}. */
    private int elementStart(int row) {
        return intAt(rowOffsets, row) - intAt(rowOffsets, 0);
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
    public EscfColumnCursor cursor() {
        return new ArrayCursor();
    }

    /**
     * The cursor of an ARRAY column. Rows hold consecutive runs of the child's elements, so one cursor over the child walks along
     * with the rows, kept on the first element of the current row. Each {@link ArrayReader} reads a copy of it, which lets a row be
     * read again.
     */
    private final class ArrayCursor extends EscfColumnCursor {

        private final EscfColumnCursor elements;

        ArrayCursor() {
            super(EscfArrayColumn.this);
            this.elements = child.cursor();
        }

        private ArrayCursor(ArrayCursor other) {
            super(other);
            this.elements = other.elements.copy();
        }

        @Override
        public ArrayCursor copy() {
            return new ArrayCursor(this);
        }

        /** The element cursor, moved to the first element at the boundary this cursor stands at. */
        EscfColumnCursor elements() {
            elements.advanceTo(elementStart(boundary()));
            return elements;
        }

        private int elementCount() {
            final int row = current();
            return elementStart(row + 1) - elementStart(row);
        }

        @Override
        byte typeByteForPresent() {
            return SourceValueType.FIXED_ARRAY;
        }

        @Override
        public ArrayReader arrayValue() {
            final int count = elementCount();
            return new ColumnarArrayReader(elements().copy(), count);
        }

        @Override
        public float[] numericArrayAsFloats(int length) {
            if (elementCount() != length) {
                return null;
            }
            if (length == 0) {
                return new float[0];
            }
            final EscfColumnCursor values = elements().copy();
            if (values instanceof EscfFloatColumn.FloatCursor floats) {
                final float[] dst = new float[length];
                floats.readFloats(dst);
                return dst;
            }
            if (values instanceof AbstractFixed64Column.Fixed64Cursor numbers) {
                final float[] dst = new float[length];
                numbers.readFloats(dst);
                return dst;
            }
            return null;
        }

        @Override
        int sizeOfPresent() {
            final int row = current();
            return elementsSizeInBytes(child.kind(), elementStart(row), elementStart(row + 1), elements);
        }
    }

    @Override
    public void addSizesInBytes(int[] sizes) {
        final byte childKind = child.kind();
        final EscfColumnCursor elements = child.cursor();
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            final int d = present.row();
            sizes[d] += elementsSizeInBytes(childKind, elementStart(d), elementStart(d + 1), elements);
        }
    }

    @Override
    public void addMeteredSizes(long[] sizes, MeteringModel model) {
        final byte childKind = child.kind();
        final EscfColumnCursor elements = child.cursor();
        final EscfColumnCursor present = cursor();
        while (present.nextPresent()) {
            final int d = present.row();
            sizes[d] += meteredElements(childKind, elementStart(d), elementStart(d + 1), elements, model);
        }
    }

    /**
     * The size {@code model} meters the child elements in {@code [elemFrom, elemTo)}: a string or binary child per element
     * from its offsets, as a model need not be additive over elements, a fixed-64 child from the element count.
     * Any other kind is promoted to {@link EscfColumnKind#UNION} in {@link EscfColumnBuilder#addArray}.
     *
     * @param elements a cursor over the child that is not past {@code elemFrom}, which this walks forward over the elements
     */
    private static long meteredElements(byte childKind, int elemFrom, int elemTo, EscfColumnCursor elements, MeteringModel model) {
        return switch (childKind) {
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> {
                final boolean binary = childKind == EscfColumnKind.BINARY;
                long size = 0;
                for (int e = elemFrom; e < elemTo; e++) {
                    elements.advanceTo(e);
                    size += binary ? model.binaryBytes(elements.valueLength()) : model.stringBytes(elements.valueLength());
                }
                yield size;
            }
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE, EscfColumnKind.FLOAT -> (elemTo - elemFrom) * model.numberBytes();
            // Any other kind is promoted to a union
            default -> throw new IllegalStateException("unexpected array child kind [" + EscfColumnKind.name(childKind) + "]");
        };
    }

    /**
     * The size of the child elements in {@code [elemFrom, elemTo)}: a string element counts its UTF-8
     * bytes and any other element {@link SourceValueType#elemDataSize} of its type (floored at 0, so a
     * binary element counts 0 bytes, as it is not a fixed-width element type). The child is a dense
     * column of one kind, so {@code childKind} settles the per-element size for the whole range: a string
     * child is sized from its cumulative offsets and a fixed-64 child from the element count, without a
     * per-element type lookup. Other child kinds, which the encoder does not produce, fall back to
     * walking a copy of {@code elements}.
     *
     * @param elements a cursor over the child that is not past {@code elemFrom}, which this moves to {@code elemFrom}
     */
    private int elementsSizeInBytes(byte childKind, int elemFrom, int elemTo, EscfColumnCursor elements) {
        return switch (childKind) {
            case EscfColumnKind.STRING -> ((AbstractVarColumn) child).valueLength(elemFrom, elemTo);
            // A FLOAT child counts 8 bytes per element as well, as these elements did when they were stored as DOUBLEs, so
            // that the size does not depend on how the batch stores them.
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE, EscfColumnKind.FLOAT -> (elemTo - elemFrom) * Long.BYTES;
            case EscfColumnKind.BINARY -> 0;
            default -> {
                int size = 0;
                elements.advanceTo(elemFrom);
                ArrayReader array = new ColumnarArrayReader(elements.copy(), elemTo - elemFrom);
                while (array.next()) {
                    byte type = array.type();
                    size += type == SourceValueType.STRING
                        ? array.textValue().bytes().length()
                        : Math.max(SourceValueType.elemDataSize(type), 0);
                }
                yield size;
            }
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

    /** Cuts the child between the element cursors of {@code from} and {@code to}, so the slice holds only its own elements. */
    @Override
    EscfColumn sliceInternal(EscfColumnCursor from, EscfColumnCursor to) {
        final int start = from.boundary();
        final int count = to.boundary() - start;
        final EscfColumnCursor fromElements = ((ArrayCursor) from).elements();
        final EscfColumn slicedChild = ((ArrayCursor) to).elements().slice(fromElements);
        return new EscfArrayColumn(count, windowValidity(validity, start, count), slicedChild, sliceOffsets(rowOffsets, start, count));
    }

    @Override
    EscfColumnData toColumnData() {
        return EscfColumnData.ofArray(docCount, validity, rebasedOffsets(rowOffsets, docCount), child.toColumnData());
    }
}
