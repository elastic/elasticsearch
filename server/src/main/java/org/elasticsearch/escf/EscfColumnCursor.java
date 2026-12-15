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
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;

/**
 * A forward-only cursor over the rows of an {@link EscfColumn}, and the only way to read a column's values one document at a
 * time. The cursor visits rows in ascending order, absent ones included, and never moves back; the readers answer for the row it
 * is on and can be called any number of times while it stays there. Each column kind has its own cursor, which decodes the values
 * from the column's storage. Keeping reads to a forward walk leaves the column free to hold encodings that cannot be addressed by
 * row.
 *
 * <p>A cursor starts before the first row. {@link #next()}, {@link #nextPresent()} and {@link #advanceTo(int)} return whether the
 * cursor is on a row afterwards, present or absent, and {@code false} once it is past the last one; {@link #row()} tells which
 * row it is on. Calling a reader while the cursor is not on a row throws. A value reader is only valid for a row of a matching
 * type, as {@link #typeByte()} reports it, and an {@link ArrayReader} or {@link KeyValueReader} must be consumed before the
 * cursor moves on.
 *
 * <p>A cursor that has to come back to where it stands, to read a row again or to read ahead, {@link #copy() copies} itself:
 * a copy carries the cursor's decoding state, so it costs the same whatever the column's encoding. A cursor also cuts the rows it
 * has moved past since a copy was taken: {@link #slice} returns them as a column of their own.
 */
public abstract class EscfColumnCursor {

    private final EscfColumn column;
    private int row = -1;
    /**
     * The index into the column's payload, which holds the values of the present rows only, of the current row's value when the
     * row is present, and of the last present row's value before it otherwise; {@code -1} before the first present row. Undefined
     * once the cursor is past the last row.
     */
    private int denseRowIndex = -1;
    /** Whether the cursor is on a present row, read from the validity bitset once, when the cursor moves to the row. */
    private boolean present;

    EscfColumnCursor(EscfColumn column) {
        this.column = column;
    }

    /** A cursor standing where {@code other} stands, for {@link #copy()}. */
    EscfColumnCursor(EscfColumnCursor other) {
        this.column = other.column;
        this.row = other.row;
        this.denseRowIndex = other.denseRowIndex;
        this.present = other.present;
    }

    /** The column this cursor walks. */
    final EscfColumn column() {
        return column;
    }

    /** The row the cursor is on: {@code -1} before the first row, {@link EscfColumn#docCount()} once past the last. */
    public final int row() {
        return row;
    }

    /** Moves to the next row, present or absent, and returns whether there is one. */
    public final boolean next() {
        final int next = row + 1;
        if (next >= column.docCount) {
            return moveToEnd();
        }
        row = next;
        present = isPresentRow(next);
        if (present) {
            denseRowIndex++;
        }
        return true;
    }

    /**
     * Moves to the next row that has a value, as calling {@link #next()} until it returns {@code false} or lands on a present row
     * would, and returns whether there is one.
     */
    public final boolean nextPresent() {
        int next = row + 1;
        if (next < column.docCount && column.validity != null) {
            next = column.validity.nextSetBit(next);
        }
        if (next >= column.docCount) {
            return moveToEnd();
        }
        row = next;
        present = true;
        denseRowIndex++;
        return true;
    }

    /**
     * Moves forward to row {@code target}, which must not be before the row the cursor is on, and returns whether it is a row: a
     * target past the last row leaves the cursor past the end. Staying on the current row is allowed, so a caller can read a row
     * again.
     */
    public final boolean advanceTo(int target) {
        if (target < row || target < 0) {
            throw backwards(target);
        }
        if (target >= column.docCount) {
            return moveToEnd();
        }
        if (target == row + 1) {
            return next();
        }
        if (target != row) {
            // the present rows passed on the way, the target included
            final FixedBitSet validity = column.validity;
            denseRowIndex += validity == null ? target - row : validity.cardinality(row + 1, target + 1);
            row = target;
            present = isPresentRow(target);
        }
        return true;
    }

    /** Moves past the last row. Returns {@code false}, as there is no row there. */
    private boolean moveToEnd() {
        row = column.docCount;
        present = false;
        return false;
    }

    private IllegalArgumentException backwards(int target) {
        return new IllegalArgumentException("cannot move an ESCF column cursor from row [" + row + "] back to row [" + target + "]");
    }

    private boolean isPresentRow(int r) {
        return column.validity == null || column.validity.get(r);
    }

    /** The number of rows in front of the cursor: the row it is on, {@code 0} before the first row, the row count past the last. */
    final int boundary() {
        return Math.max(row, 0);
    }

    /** The number of values in front of the cursor, that is of present rows before {@link #boundary()}. */
    final int valuesBefore() {
        if (row >= column.docCount) {
            return column.valueCount;
        }
        return present ? denseRowIndex : denseRowIndex + 1;
    }

    /** An independent cursor standing where this one stands, which takes constant time whatever the column's encoding. */
    public abstract EscfColumnCursor copy();

    /**
     * Returns the rows from where {@code start} stands up to where this cursor stands, as a view sharing the column's backing data.
     * {@code start} is typically a {@link #copy()} of this cursor taken where the slice is to begin.
     *
     * @throws IllegalArgumentException if {@code start} walks another column or stands after this cursor
     */
    public final EscfColumn slice(EscfColumnCursor start) {
        if (start.column != column) {
            throw new IllegalArgumentException("cannot slice a column from a cursor of another column");
        }
        if (start.boundary() > boundary()) {
            throw new IllegalArgumentException("cannot slice from row [" + start.boundary() + "] back to row [" + boundary() + "]");
        }
        return column.sliceInternal(start, this);
    }

    /** The row the cursor is on, which the readers decode; throws when the cursor is not on a row. */
    final int current() {
        if (row < 0 || row >= column.docCount) {
            throw new IllegalStateException("ESCF column cursor is not on a row (row [" + row + "] of [" + column.docCount + "])");
        }
        return row;
    }

    /** Whether the current row has a value. */
    public final boolean isPresent() {
        current();
        return present;
    }

    /**
     * The index of the current row's value in the column's payload, which holds the values of the present rows only. The current
     * row must be present.
     */
    final int denseRowIndex() {
        assert isPresent() : "row " + row + " has no value";
        return denseRowIndex;
    }

    /** Whether the current row holds an explicit JSON {@code null}. */
    public final boolean isNull() {
        return isPresent() && typeByteForPresent() == SourceValueType.NULL;
    }

    /** The {@link SourceValueType} of the current row, {@link SourceValueType#ABSENT} when it has no value. */
    public final byte typeByte() {
        return isPresent() ? typeByteForPresent() : SourceValueType.ABSENT;
    }

    /** The {@link SourceValueType} of the current row, which is known to be present. */
    abstract byte typeByteForPresent();

    public boolean booleanValue() {
        throw notA("boolean");
    }

    /** The current value narrowed to an {@code int}, throwing if out of range. */
    public int intValue() {
        return Math.toIntExact(longValue());
    }

    /** The current value narrowed to a {@code float}. */
    public float floatValue() {
        return (float) doubleValue();
    }

    public long longValue() {
        throw notA("long");
    }

    public double doubleValue() {
        throw notA("double");
    }

    /**
     * The current value as text. A DOUBLE column answers with the value's stored spelling when it has one and with its canonical
     * {@code Double.toString} rendering otherwise; a FLOAT element renders the widened double.
     */
    public Text stringValue() {
        throw notA("string");
    }

    public BytesRef binaryValue() {
        throw notA("binary");
    }

    /** The payload length in bytes of the current value; only a string or binary column has one. */
    int valueLength() {
        throw notA("variable-length");
    }

    public ArrayReader arrayValue() {
        throw notA("array");
    }

    public KeyValueReader keyValue() {
        throw notA("key-value");
    }

    /**
     * The number elements of the current array narrowed to floats, read in bulk, or {@code null} when the column does not keep that
     * array as a run of numbers (only an ARRAY column of a {@code LONG}, {@code DOUBLE} or {@code FLOAT} element kind does) or when
     * the array does not have exactly {@code length} elements. Callers that get {@code null} read the array element by element with
     * {@link #arrayValue()}, which can stop at the first element past what they expect, so an overlong array is never decoded, or
     * allocated for, in full.
     *
     * <p>A double element narrows with a cast, as {@code (float) arrayValue().doubleValue()} would: exact for the elements an
     * encoder parsed as floats, and otherwise rounded a second time (see {@link org.elasticsearch.sourcebatch.FloatNarrowing}).
     */
    @Nullable
    public float[] numericArrayAsFloats(int length) {
        current();
        return null;
    }

    /**
     * The size in bytes of the current value, as a proxy for the bytes it took in the original source: the payload length of a
     * variable-length value, the element sizes of a columnar array, {@link SourceValueType#elemDataSize} for a fixed-width scalar,
     * and {@code 0} for an absent, null or boolean value. {@link EscfColumn#addSizesInBytes} sums the same number for every
     * document in one column sweep, so both must apply exactly the same formula.
     */
    final int sizeInBytes() {
        return isPresent() ? sizeOfPresent() : 0;
    }

    /** {@link #sizeInBytes()} of the current row, which is known to be present. */
    abstract int sizeOfPresent();

    @Override
    public String toString() {
        return "EscfColumnCursor[" + row + "]";
    }

    final IllegalStateException notA(String what) {
        return new IllegalStateException("Column kind=" + EscfColumnKind.name(column.kind()) + " has no " + what + " values");
    }
}
