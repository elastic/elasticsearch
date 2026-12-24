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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;

/**
 * A forward-only cursor over the rows of an {@link EscfColumn}, for reading a column's values one document at a time. The cursor
 * visits rows in ascending order, absent ones included, and never moves back; the readers answer for the row it is on and can be
 * called any number of times while it stays there. Each column kind has its own cursor, which decodes the values from the
 * column's storage. Keeping reads to a forward walk leaves the column free to hold encodings that cannot be addressed by row.
 *
 * <p>A cursor starts before the first row. {@link #next()}, {@link #nextPresent()} and {@link #advanceTo(int)} return whether the
 * cursor is on a row afterwards, present or absent, and {@code false} once it is past the last one; {@link #row()} tells which
 * row it is on. Calling a reader while the cursor is not on a row throws. A value reader is only valid for a row of a matching
 * type, as {@link #typeByte()} reports it, and an {@link ArrayReader} or {@link KeyValueReader} must be consumed before the
 * cursor moves on.
 *
 * <p>A cursor that has to come back to where it stands, to read a row again or to read ahead, {@link #copy() copies} itself:
 * a copy carries the cursor's decoding state, so it costs the same whatever the column's encoding. Such a copy also marks where
 * a {@link #slice slice} of the column starts.
 *
 * <h2>Usage</h2>
 *
 * Walk the rows in one loop that switches on {@link #typeByte()}, reads the value with the matching reader and hands it to a
 * helper method:
 * <pre>{@code
 * EscfColumnCursor rows = column.cursor();
 * while (rows.next()) {
 *     switch (rows.typeByte()) {
 *         case SourceValueType.ABSENT -> addMissing(rows.row());
 *         case SourceValueType.NULL -> addNull(rows.row());
 *         case SourceValueType.LONG -> addLong(rows.row(), rows.longValue());
 *         case SourceValueType.DOUBLE -> addDouble(rows.row(), rows.doubleValue());
 *         case SourceValueType.STRING -> addString(rows.row(), rows.stringValue());
 *         default -> throw new IllegalArgumentException("unsupported type [" + SourceValueType.name(rows.typeByte()) + "]");
 *     }
 * }
 * }</pre>
 * A loop that has nothing to do for absent rows walks with {@link #nextPresent()} instead, which skips them.
 *
 * <p>This is cheap for every column kind. The moves are final, and for a column whose kind fixes the type of its values (all but
 * BOOL and UNION) {@link #typeByte()} answers from {@link EscfColumn#constantTypeByte} without a polymorphic call, so the switch
 * takes the same branch on every row; only the reader of that one case is a virtual call, and its call site sees one cursor
 * class per column kind.
 *
 * <p>Keep the work for each value in helper methods, as above, rather than in the loop. The JIT compiles a method, and everything
 * it inlines into it, within a fixed budget, and a loop body with every case's processing inlined can exhaust it, which leaves
 * calls in the hot loop, the cursor's own included, as real calls. A small loop of reads and calls stays well within it, and
 * large helpers are compiled on their own. Pass the values rather than the cursor to the helpers, so the cursor stays local to
 * the loop and the JIT can keep its state in registers.
 */
public abstract class EscfColumnCursor {

    // IMPORTANT: This class has been heavily optimized to be as efficient and inline friendly as possible
    // If you change something in the hot methods, make sure to run the JMH benchmarks to detect potential regressions

    /** The column this cursor walks; each kind's cursor casts it to its own column type. */
    protected final EscfColumn column;
    private int row = -1;

    EscfColumnCursor(EscfColumn column) {
        this.column = column;
    }

    /** A cursor standing where {@code other} stands, for {@link #copy()}. */
    EscfColumnCursor(EscfColumnCursor other) {
        this.column = other.column;
        this.row = other.row;
    }

    /** The row the cursor is on: {@code -1} before the first row, {@link EscfColumn#docCount()} once past the last. */
    public final int row() {
        return row;
    }

    /**
     * Whether the cursor has no row left to visit: the column has no rows, or a move returned {@code false} because the cursor went
     * past the last one.
     */
    public final boolean endReached() {
        return column.docCount == 0 || row >= column.docCount;
    }

    /** Moves to the next row, present or absent, and returns whether there is one. */
    public final boolean next() {
        return moveTo(row + 1);
    }

    /**
     * Moves to the next row that has a value, as calling {@link #next()} until it returns {@code false} or lands on a present row
     * would, and returns whether there is one.
     */
    public final boolean nextPresent() {
        int next = row + 1;
        if (column.validity != null && next < column.docCount) {
            // If no more bits are set, this returns DocIdSetIterator.NO_MORE_DOCS which will then be clamped by moveTo
            next = column.validity.nextSetBit(next);
        }
        return moveTo(next);
    }

    /**
     * Moves forward to row {@code target}, which must not be before the row the cursor is on, and returns whether it is a row: a
     * target past the last row leaves the cursor past the end. Staying on the current row is allowed, so a caller can read a row
     * again.
     */
    public final boolean advanceTo(int target) {
        if (target < row || target < 0) {
            throw cannotMoveBack(row, target);
        }
        return moveTo(target);
    }

    /**
     * Moves to row {@code target}, which the caller guarantees is not before the current row. {@link #next()} and
     * {@link #nextPresent()} skip {@link #advanceTo}'s check because the JIT cannot prove {@code row + 1} does not overflow, so
     * it would keep the check in their loops.
     */
    private boolean moveTo(int target) {
        if (target >= column.docCount) {
            row = column.docCount;
            return false;
        }
        row = target;
        return true;
    }

    /** An independent cursor standing where this one stands, which takes constant time whatever the column's encoding. */
    public abstract EscfColumnCursor copy();

    /**
     * Returns a view over the column's rows from the first one up to, not including, the one this cursor is on, sharing the
     * column's data. A cursor past the last row slices to the end of the column; one that has not moved yet cannot start or end a
     * slice.
     */
    public final EscfColumn slice() {
        if (row < 0) {
            throw new IllegalStateException("cannot slice up to an ESCF column cursor that has not moved yet");
        }
        return column.sliceInternal(null, this);
    }

    /**
     * Like {@link #slice()} but starts at the row {@code start} is on. To cut a window, {@link #copy()} the cursor where the window
     * starts, move the cursor to where it ends and slice from the copy; the cursor then stands at the start of the next window.
     *
     * @param start a cursor of the same column that has moved and is not past this one
     */
    public final EscfColumn slice(EscfColumnCursor start) {
        if (start.column != column) {
            throw new IllegalArgumentException("cannot slice a column from a cursor of another column");
        }
        if (start.row < 0) {
            throw new IllegalArgumentException("cannot slice from an ESCF column cursor that has not moved yet");
        }
        if (start.row > row) {
            throw new IllegalArgumentException("cannot slice from row [" + start.row + "] back to row [" + row + "]");
        }
        return column.sliceInternal(start, this);
    }

    /** The row the cursor is on, which the readers decode; throws when the cursor is not on a row. */
    final int current() {
        if (row < 0 || row >= column.docCount) {
            throw notOnRow(row, column.docCount);
        }
        return row;
    }

    /** Whether the current row has a value. */
    public final boolean isPresent() {
        final int r = current();
        return column.validity == null || column.validity.get(r);
    }

    /** Whether the current row holds an explicit JSON {@code null}. */
    public final boolean isNull() {
        return isPresent() && column.constantTypeByte == SourceValueType.NONE && typeByteForPresent() == SourceValueType.NULL;
    }

    /**
     * The {@link SourceValueType} of the current row, {@link SourceValueType#ABSENT} when it has no value. A column whose kind
     * fixes the type answers from {@link EscfColumn#constantTypeByte}, so only the kinds whose rows differ in type reach the virtual
     * {@link #typeByteForPresent()}, which keeps that call site's type profile to those few cursor classes.
     */
    public final byte typeByte() {
        if (isPresent() == false) {
            return SourceValueType.ABSENT;
        }
        final byte constant = column.constantTypeByte;
        return constant != SourceValueType.NONE ? constant : typeByteForPresent();
    }

    /**
     * The {@link SourceValueType} of the current row, which is known to be present. Only the cursors of columns without a
     * {@link EscfColumn#constantTypeByte} override it; the others are answered from the constant and throw if called.
     */
    byte typeByteForPresent() {
        throw new IllegalStateException(
            "typeByteForPresent must never be called for " + EscfColumnKind.name(column.kind()) + " columns, which have a constant type"
        );
    }

    public boolean booleanValue() {
        throw notA("boolean");
    }

    /** The current value as an {@code int}; a LONG value is narrowed, throwing if out of range. */
    public int intValue() {
        throw notA("int");
    }

    /** The current value as a {@code float}; a DOUBLE value is narrowed. */
    public float floatValue() {
        throw notA("float");
    }

    public long longValue() {
        throw notA("long");
    }

    public double doubleValue() {
        throw notA("double");
    }

    /**
     * The current value as text. A DOUBLE column answers with the value's stored spelling when it has one and with its canonical
     * {@code Double.toString} rendering otherwise; a FLOAT element renders the widened double. A union answers the same way for a
     * row that is a double: with the spelling of a {@link SourceValueType#DOUBLE_TEXT} row. The returned text may share the
     * column's memory, so its bytes must not be modified, but they stay valid as long as the column does.
     */
    public Text stringValue() {
        throw notA("string");
    }

    /**
     * The payload bytes of the current value. The returned ref may be {@code scratch} itself, repointed at the value, so the ref is
     * only valid until {@code scratch} is passed again. The bytes it points to are not reused, though: they are the column's
     * memory, or a copy of their own for a value that spans pages, so they must not be modified but can be held on to as long as
     * the column lives.
     */
    public final BytesRef binaryValue(BytesRef scratch) {
        return binaryValue(scratch, true);
    }

    /**
     * As {@link #binaryValue(BytesRef)}, for callers that may not need to hold on to the bytes.
     *
     * @param retainValues {@code false} if the caller is done with the bytes before it reads another value from this cursor: a value
     *                     that spans pages then goes into a buffer the cursor reuses rather than into a new array. {@code true}
     *                     gives the guarantee of {@link #binaryValue(BytesRef)}.
     */
    public BytesRef binaryValue(BytesRef scratch, boolean retainValues) {
        throw notA("binary");
    }

    /** The payload length in bytes of the current value; only a string or binary column has one. */
    public int valueLength() {
        throw notA("variable-length");
    }

    public ArrayReader arrayValue() {
        throw notA("array");
    }

    public KeyValueReader keyValue() {
        throw notA("key-value");
    }

    /**
     * The numeric elements of the current array narrowed to floats, read in bulk, or {@code null} when the column does not keep that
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
    public final int sizeInBytes() {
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

    /*
     * The exceptions are built out of line so that the methods throwing them stay within the JIT's bytecode size limits for
     * inlining, which count the throwing branch even though it is never taken.
     */

    private static IllegalArgumentException cannotMoveBack(int row, int target) {
        return new IllegalArgumentException("cannot move an ESCF column cursor from row [" + row + "] back to row [" + target + "]");
    }

    private static IllegalStateException notOnRow(int row, int docCount) {
        return new IllegalStateException("ESCF column cursor is not on a row (row [" + row + "] of [" + docCount + "])");
    }
}
