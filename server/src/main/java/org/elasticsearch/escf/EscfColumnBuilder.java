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
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.simdjson.SimdJsonSupport;
import org.elasticsearch.simdjson.Utf8Value;
import org.elasticsearch.sourcebatch.InlineArrayReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentString;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;

/**
 * Value-at-a-time accumulator for a single ESCF leaf column, serialized into an {@link EscfColumnData}
 * by {@link #finish(int)}. The {@link CollisionPolicy} governs scalar&harr;array collision behavior:
 * {@link CollisionPolicy#MERGE} coalesces a scalar and a compatible-kind array into one
 * {@link EscfColumnKind#ARRAY} column; {@link CollisionPolicy#MERGE_PRESERVE_ABSENTS} does the same but keeps absent
 * rows absent; {@link CollisionPolicy#SPLIT} promotes them to {@link EscfColumnKind#UNION} to preserve per-row shape for
 * faithful round-trip.
 *
 * <p>Two call surfaces: an <b>append</b> surface ({@code addX}/{@code addAbsent}, in row order) and a
 * <b>positional</b> surface ({@code setX(row, value)}, non-decreasing rows) plus element-append
 * ({@code beginArray}/{@code appendX}/{@code endArray}). Both share one {@code lastWrittenRow} cursor.
 *
 * <p>Not thread-safe.
 */
public final class EscfColumnBuilder implements Releasable {

    /** Selects the scalar&harr;array collision behavior; see the class Javadoc. */
    public enum CollisionPolicy {
        /**
         * Lucene: coalesce scalar and compatible array into an {@link EscfColumnKind#ARRAY} column. An absent row of an
         * {@link EscfColumnKind#ARRAY} column becomes an empty array.
         */
        MERGE(true, false),
        /**
         * As {@link #MERGE}, but an {@link EscfColumnKind#ARRAY} column keeps a validity bitset, so an absent row stays absent
         * rather than becoming an empty array. For writers that only need the values to be indexed and read back as they were
         * written, not the shape of the {@code _source}: a single value may come back as an array of one.
         */
        MERGE_PRESERVE_ABSENTS(true, true),
        /** Format: split scalar and array into a {@link EscfColumnKind#UNION}, preserving per-row shape. */
        SPLIT(false, true);

        /** Whether a scalar and an array of the same kind share an {@link EscfColumnKind#ARRAY} column rather than a union. */
        final boolean merges;
        /** Whether an {@link EscfColumnKind#ARRAY} column tells an absent row apart from an empty array. */
        final boolean splitValidity;

        CollisionPolicy(boolean merges, boolean splitValidity) {
            this.merges = merges;
            this.splitValidity = splitValidity;
        }
    }

    /**
     * Holds the padding reserved past each string written with {@link Utf8Value#copyTo}.
     * It is a separate class so that its value is computed on the first string write, not when {@link EscfColumnBuilder}
     * is loaded. Computing it can load the simdjson native library.
     */
    static final class StringPadding {
        /**
         * Only values copied by simdjson need padding ({@link SimdJsonSupport#DESTINATION_PADDING}),
         * and those only exist when {@link EscfEncoder#isSimdEnabled()}.
         */
        static final int BYTES = EscfEncoder.isSimdEnabled() ? SimdJsonSupport.DESTINATION_PADDING : 0;

        private StringPadding() {}
    }

    /** Sentinel for an array column whose child kind has not yet been resolved (only empty arrays / no element seen). */
    private static final byte UNSET_ARRAY_KIND = -1;
    /** Sentinel returned by {@link #arrayChildKind} for arrays that aren't a single fixed primitive kind. */
    private static final byte UNION_CHILD_KIND = -2;
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final String STRING_WRITE_FAILED = "a string write threw; the column must be repaired with discardRow first";
    /** Reusable zero buffer for bulk absent writes in {@link FixedNumericBuilder#addAbsents}. */
    private static final byte[] ZERO_BYTES = new byte[512];

    // The properties of the CollisionPolicy rather than a reference to it: the hot path reads a boolean of this builder, with no
    // second load through the policy, and two booleans take no more room in the object than the reference did.
    /** {@link CollisionPolicy#merges}. */
    private final boolean merges;
    /** {@link CollisionPolicy#splitValidity}. */
    private final boolean splitValidity;
    private final boolean booleanArrayColumns;
    private final Recycler<BytesRef> recycler;
    private TypedBuilder current;
    private int leadingAbsents;
    /** Row index of the last written value (not an absent gap); {@code -1} before any value. */
    private int lastWrittenRow = -1;
    /** Whether a string write threw and {@link #discardRow} has not repaired the column yet. Only maintained by assertions. */
    private boolean stringWriteFailed;
    /** {@code true} between {@link #beginArray} and {@link #endArray}. */
    private boolean arrayOpen;
    /** When set via {@link #lockScalar}, asserts that every scalar write uses this exact kind. {@code -1} = unrestricted. */
    private byte lockedKind = -1;
    private boolean finished;

    public EscfColumnBuilder(CollisionPolicy policy) {
        this(policy, BytesRefRecycler.NON_RECYCLING_INSTANCE);
    }

    public EscfColumnBuilder(CollisionPolicy policy, Recycler<BytesRef> recycler) {
        this(policy, recycler, true);
    }

    EscfColumnBuilder(CollisionPolicy policy, Recycler<BytesRef> recycler, boolean booleanArrayColumns) {
        this.booleanArrayColumns = booleanArrayColumns;
        this.merges = policy.merges;
        this.splitValidity = policy.splitValidity;
        this.recycler = recycler;
    }

    /** Returns {@code true} if no present value has been recorded (absents/hints don't count); callers may skip {@link #finish}. */
    public boolean isEmpty() {
        return lastWrittenRow == -1;
    }

    /**
     * Hints that this column is a scalar of {@code kind}.
     */
    public void hintScalar(byte kind) {
        if (canHint()) {
            current = newScalarWithBackfill(kind);
        }
    }

    /**
     * Like {@link #hintScalar}, but also locks the column to {@code kind}: any subsequent scalar write
     * of a different kind triggers an assertion error. Use when the caller statically knows the kind
     * and a type mismatch is always a programming error (e.g. Lucene column builders).
     */
    public void lockScalar(byte kind) {
        hintScalar(kind);
        lockedKind = kind;
    }

    /**
     * Hints that this column is an array with elements of {@code childKind}.
     */
    public void hintArray(byte childKind) {
        if (childKind == EscfColumnKind.BOOL && booleanArrayColumns == false) {
            hintUnion();
            return;
        }
        assert childKind == EscfColumnKind.LONG
            || childKind == EscfColumnKind.BOOL
            || childKind == EscfColumnKind.DOUBLE
            || childKind == EscfColumnKind.FLOAT
            || childKind == EscfColumnKind.STRING
            || childKind == EscfColumnKind.BINARY : "invalid array child kind: " + EscfColumnKind.name(childKind);
        if (canHint()) {
            ArrayBuilder ab = new ArrayBuilder(childKind, splitValidity, recycler);
            backfillLeadingAbsents(ab);
            current = ab;
        }
    }

    /** Hints that this column is heterogeneous. */
    public void hintUnion() {
        if (canHint()) {
            UnionBuilder union = new UnionBuilder(recycler);
            backfillLeadingAbsents(union);
            current = union;
        }
    }

    /**
     * The memory this column holds until it is finished or closed: heap and recycled pages.
     */
    public long ramBytesUsed() {
        return finished || current == null ? 0 : current.ramBytesUsed();
    }

    private boolean canHint() {
        return current == null && arrayOpen == false;
    }

    public void addAbsent() {
        assert stringWriteFailed == false : STRING_WRITE_FAILED;
        if (current == null) {
            leadingAbsents++;
        } else {
            current.addAbsent();
        }
    }

    /** Records {@code n} consecutive absent rows; more efficient than {@code n} {@link #addAbsent()} calls. */
    public void addAbsents(int n) {
        assert stringWriteFailed == false : STRING_WRITE_FAILED;
        if (n <= 0) {
            return;
        }
        if (current == null) {
            leadingAbsents += n;
        } else {
            current.addAbsents(n);
        }
    }

    public void addLong(long value) {
        setLong(nextAppendRow(), value);
    }

    public void addDouble(double value) {
        addDouble(value, null);
    }

    /**
     * Appends a double together with {@code lexicalForm}, the client's spelling when it is not the canonical
     * {@code Double.toString} rendering of {@code value}; {@code null} appends a plain double. The spelling survives
     * every promotion: it becomes a {@link SourceValueType#DOUBLE_TEXT} row or element
     * when the column turns into a union.
     */
    public void addDouble(double value, @Nullable XContentString.UTF8Bytes lexicalForm) {
        setDouble(nextAppendRow(), value, lexicalForm);
    }

    public void addBoolean(boolean value) {
        setBoolean(nextAppendRow(), value);
    }

    public void addString(XContentString.UTF8Bytes utf8) {
        setString(nextAppendRow(), utf8);
    }

    /**
     * Adds a {@code STRING} value for the next row. The {@code STRING} case of {@link #newRowScalar}, with the value written by
     * {@link Utf8Value#copyTo} so that its bytes are copied once, into the column's buffer. A column of another kind is promoted
     * only once the value has been copied out, so that a value {@link Utf8Value#copyTo} rejects leaves the column's kind as it
     * was. If {@link Utf8Value#copyTo} throws, the column must be repaired with {@link #discardRow} before it is written again.
     */
    void addUtf8String(Utf8Value value) {
        final int row = nextAppendRow();
        assert lockedKind == -1 || lockedKind == EscfColumnKind.STRING
            : "column locked to " + EscfColumnKind.name(lockedKind) + " but received STRING";
        assert row > lastWrittenRow : nonDecreasing(row);
        assert setStringWriteFailed(true);
        fillGapTo(row);
        if (current == null) {
            current = newScalarWithBackfill(EscfColumnKind.STRING);
            current.addString(value);
        } else if (current instanceof ArrayBuilder ab) {
            if (merges && ab.childKind() == EscfColumnKind.STRING) {
                ab.startRow();
                ab.appendString(value);
            } else {
                Utf8Value copied = copyOut(value);
                promoteToUnion();
                current.addString(copied);
            }
        } else if (current.kind() == EscfColumnKind.STRING || current.kind() == EscfColumnKind.UNION) {
            current.addString(value);
        } else {
            Utf8Value copied = copyOut(value);
            promoteToUnion();
            current.addString(copied);
        }
        assert setStringWriteFailed(false);
        lastWrittenRow = row;
    }

    /** Copies {@code value} into a new array; promotions do this first, as they cannot be undone (see {@link #discardRow}). */
    private static Utf8Value copyOut(Utf8Value value) {
        byte[] bytes = new byte[value.maxLength() + StringPadding.BYTES];
        return Utf8Value.of(bytes, 0, value.copyTo(bytes, 0));
    }

    /**
     * Adds a string array row of {@code values}, each written by {@link Utf8Value#copyTo}. A columnar {@code STRING} array
     * column receives the elements straight into its buffer; any other column takes them packed as a {@code FIXED_ARRAY}, packed
     * before the column is promoted, as {@link #addUtf8String} does. If {@link Utf8Value#copyTo} throws, the column must be
     * repaired with {@link #discardRow} before it is written again.
     */
    void addUtf8StringArray(Utf8Value[] values) {
        final int row = nextAppendRow();
        assert row > lastWrittenRow : nonDecreasing(row);
        assert setStringWriteFailed(true);
        fillGapTo(row);
        if (current == null
            || current instanceof ArrayBuilder columnar
                && (columnar.childKind() == EscfColumnKind.STRING || columnar.childKind() == UNSET_ARRAY_KIND)) {
            appendStringRow(prepareColumnarArrayRow(EscfColumnKind.STRING), values);
        } else {
            PackedStringArray packed = packStringArray(values);
            ArrayBuilder ab = prepareColumnarArrayRow(EscfColumnKind.STRING);
            if (ab != null) {
                // MERGE promotes a string column to an array rather than a union
                appendStringRow(ab, values);
            } else {
                ((UnionBuilder) current).addInlineArray(SourceValueType.FIXED_ARRAY, packed.bytes(), packed.length());
            }
        }
        assert setStringWriteFailed(false);
        lastWrittenRow = row;
    }

    private static void appendStringRow(ArrayBuilder ab, Utf8Value[] values) {
        ab.startRow();
        for (Utf8Value value : values) {
            ab.appendString(value);
        }
    }

    /** {@code bytes[0, length)} hold a string array in the {@code FIXED_ARRAY} layout; see {@link #packStringArray}. */
    private record PackedStringArray(byte[] bytes, int length) {}

    /** Packs {@code values} in the {@code FIXED_ARRAY} layout of {@code STRING} elements: the type, then each length and bytes. */
    private static PackedStringArray packStringArray(Utf8Value[] values) {
        int maxLength = 1;
        for (Utf8Value value : values) {
            maxLength += Integer.BYTES + value.maxLength();
        }
        byte[] packed = new byte[maxLength + StringPadding.BYTES];
        packed[0] = SourceValueType.STRING;
        int pos = 1;
        for (Utf8Value value : values) {
            int length = value.copyTo(packed, pos + Integer.BYTES);
            ByteUtils.writeIntLE(length, packed, pos);
            pos += Integer.BYTES + length;
        }
        return new PackedStringArray(packed, pos);
    }

    /**
     * Restores the column to {@code row} rows after the write for {@code row}, of any value or an absent row, either completed
     * or threw (only {@link #addUtf8String} and {@link #addUtf8StringArray} can). Absent rows that write filled in before
     * {@code row} stay, as does a builder it created for a column that had none. A write that throws does so before it would
     * promote the column, so the rows before {@code row} are unchanged.
     */
    void discardRow(int row) {
        assert merges == false : "absent rows are only told apart from present ones by validity under SPLIT";
        assert arrayOpen == false : "discardRow while an array is open";
        assert row == nextAppendRowUnchecked() || row == nextAppendRowUnchecked() - 1 : "row " + row + " is not the last row written";
        if (current == null) {
            leadingAbsents = Math.min(leadingAbsents, row);
        } else {
            current.truncate(row);
            lastWrittenRow = current.lastPresentRow();
        }
        assert setStringWriteFailed(false);
    }

    /**
     * Sets {@link #stringWriteFailed}: {@code true} before a string write copies, {@code false} once it completes or is
     * discarded, so it stays {@code true} only if the write threw. Returns {@code true}, to run inside an assert.
     */
    private boolean setStringWriteFailed(boolean failed) {
        stringWriteFailed = failed;
        return true;
    }

    public void addBinary(BytesRef value) {
        setBinary(nextAppendRow(), value);
    }

    /**
     * Adds a {@code BINARY} value for the next row that {@code writer} writes straight into the column's buffer. A column that
     * already mixes kinds takes a copy instead. The builder is unusable if {@code writer} throws.
     */
    public void addBinary(CheckedConsumer<StreamOutput, IOException> writer) throws IOException {
        final int row = nextAppendRow();
        assert lockedKind == -1 || lockedKind == EscfColumnKind.BINARY
            : "column locked to " + EscfColumnKind.name(lockedKind) + " but received BINARY";
        if (current == null) {
            fillGapTo(row);
            current = newScalarWithBackfill(EscfColumnKind.BINARY);
        }
        if (current instanceof VarBuilder var && var.kind() == EscfColumnKind.BINARY) {
            var.addStreamed(writer);
            lastWrittenRow = row;
            return;
        }
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            writer.accept(out);
            setBinary(row, out.bytes().toBytesRef());
        }
    }

    /**
     * Adds a packed inline array. Fixed single-kind arrays are decoded into the columnar child;
     * heterogeneous/nested arrays, or a child-kind mismatch, go inline on a union (rewriting if needed).
     */
    public void addArray(byte arrayType, byte[] packed) {
        addArray(arrayType, packed, null);
    }

    /**
     * Like {@link #addArray(byte, byte[])}, with the stored spellings of the elements of a fixed array of doubles, one
     * entry per element and {@code null} for an element without one; {@code null} when no element has one. They go into
     * the DOUBLE child's sidecar, or into {@link SourceValueType#DOUBLE_TEXT} elements when the array goes inline on a union.
     */
    public void addArray(byte arrayType, byte[] packed, @Nullable XContentString.UTF8Bytes[] lexicalForms) {
        int row = nextAppendRow();
        fillGapTo(row);
        byte childKind = arrayChildKind(arrayType, packed);
        if (childKind == UNION_CHILD_KIND) {
            promoteToUnion();
            ((UnionBuilder) current).addInlineArray(arrayType, packed);
        } else {
            ArrayBuilder ab = prepareColumnarArrayRow(childKind);
            if (ab != null) {
                ab.startRow();
                if (childKind == EscfColumnKind.BOOL) {
                    // The tag is the whole element in a packed boolean array.
                    for (byte type : packed) {
                        ab.appendBoolean(type == SourceValueType.TRUE);
                    }
                } else if (packed.length > 0) {
                    InlineArrayReader reader = new InlineArrayReader(packed, 0, packed.length, true);
                    int e = 0;
                    while (reader.next()) {
                        appendReaderElement(ab, childKind, reader, lexicalForms == null ? null : lexicalForms[e]);
                        e++;
                    }
                    assert lexicalForms == null || e == lexicalForms.length
                        : "spellings for " + lexicalForms.length + " elements, array has " + e;
                }
            } else if (lexicalForms != null && packed[0] == SourceValueType.DOUBLE) {
                addInlineArrayWithLexicalForms((UnionBuilder) current, packed, lexicalForms);
            } else {
                // also an array of FLOAT that came with spellings, which is one of float32 tokens of a binary format
                ((UnionBuilder) current).addInlineArray(arrayType, packed);
            }
        }
        lastWrittenRow = row;
    }

    /**
     * Writes a fixed array of doubles that came with its elements' spellings as an inline row of a union. A fixed array has
     * no room for a spelling, so the row is a {@code UNION_ARRAY} whose spelled elements are
     * {@link SourceValueType#DOUBLE_TEXT}.
     */
    private static void addInlineArrayWithLexicalForms(UnionBuilder union, byte[] packed, XContentString.UTF8Bytes[] lexicalForms) {
        union.beginInlineSlot(SourceValueType.UNION_ARRAY);
        InlineArrayReader reader = new InlineArrayReader(packed, 0, packed.length, true);
        for (int e = 0; reader.next(); e++) {
            long bits = Double.doubleToRawLongBits(reader.doubleValue());
            XContentString.UTF8Bytes text = lexicalForms[e];
            // If thhere are no lexical forms, add just the value
            // If there are, add both the value and the text and change the type to DOUBLE_TEXT
            if (text == null) {
                union.slotByte(SourceValueType.DOUBLE);
                union.slotLongLE(bits);
            } else {
                union.slotByte(SourceValueType.DOUBLE_TEXT);
                union.slotIntLE(Long.BYTES + text.length());
                union.slotLongLE(bits);
                union.slotBytes(text.bytes(), text.offset(), text.length());
            }
        }
        union.endInlineSlot();
    }

    /**
     * Adds a {@code LONG} array row from {@code values[0, size)}, avoiding a packed {@code byte[]}
     * intermediate. The buffer may be larger than {@code size}. Its values are copied, so the caller may reuse it.
     */
    public void addLongArray(long[] values, int size) {
        addColumnarFixedArray(EscfColumnKind.LONG, values, size);
    }

    /**
     * Adds a {@code DOUBLE} array row from raw-bit values ({@link Double#doubleToRawLongBits}).
     * See {@link #addLongArray} for buffer constraints.
     */
    public void addDoubleArray(long[] rawBits, int size) {
        addColumnarFixedArray(EscfColumnKind.DOUBLE, rawBits, size);
    }

    /**
     * Adds a packed inline array whose number elements were parsed straight to float, as for a {@code float}
     * {@code dense_vector}. An array of floats only ({@code FIXED_ARRAY} of {@link SourceValueType#FLOAT}) keeps its elements
     * in a {@link EscfColumnKind#FLOAT} child, 4 bytes each, rather than widened to the 8-byte {@code DOUBLE}s that
     * {@link #addArray} stores them as; any other array is added as {@link #addArray} adds it.
     *
     * <p>Only an encoder that knows every node reads {@link EscfColumnKind#FLOAT} children may call this.
     */
    public void addFloatArray(byte arrayType, byte[] packed) {
        if (arrayType != SourceValueType.FIXED_ARRAY || packed.length == 0 || packed[0] != SourceValueType.FLOAT) {
            addArray(arrayType, packed);
            return;
        }
        int row = nextAppendRow();
        fillGapTo(row);
        ArrayBuilder ab = prepareColumnarArrayRow(EscfColumnKind.FLOAT);
        if (ab != null) {
            ab.startRow();
            // packed is the shared type byte followed by the elements' raw LE float bits: the FLOAT child's own layout
            ab.appendFloatBytes(packed, 1, packed.length - 1);
        } else {
            ((UnionBuilder) current).addInlineArray(arrayType, packed);
        }
        lastWrittenRow = row;
    }

    private void addColumnarFixedArray(byte elemKind, long[] values, int size) {
        int row = nextAppendRow();
        fillGapTo(row);
        ArrayBuilder ab = prepareColumnarArrayRow(elemKind);
        if (ab != null) {
            ab.startRow();
            for (int i = 0; i < size; i++) {
                // Only raw bits, no lexical form associated with it
                ab.appendFixedBits(elemKind, values[i], null, 0, 0);
            }
        } else {
            // Column is (or became) a union — scalar+array under SPLIT, or a child-kind mismatch.
            // Stream the array inline on the union as a FIXED_ARRAY slot, matching the byte layout of
            // rewriteArrayToUnion / SourceBatchEncodeHelper.packFixedArray ([elemType][raw LE values]).
            UnionBuilder ub = (UnionBuilder) current;
            ub.beginInlineSlot(SourceValueType.FIXED_ARRAY);
            ub.slotByte(childInlineType(elemKind));
            for (int i = 0; i < size; i++) {
                ub.slotLongLE(values[i]);
            }
            ub.endInlineSlot();
        }
        lastWrittenRow = row;
    }

    public void addNull() {
        setNull(nextAppendRow());
    }

    /** Adds an object's entries in inline kv form. No native key-value column kind; promotes to union. */
    public void addKeyValue(byte[] packed) {
        int row = nextAppendRow();
        fillGapTo(row);
        promoteToUnion();
        ((UnionBuilder) current).addInlineArray(SourceValueType.KEY_VALUE, packed);
        lastWrittenRow = row;
    }

    public void setLong(int row, long value) {
        if (row == lastWrittenRow) {
            sameRowScalar(EscfColumnKind.LONG, value, 0.0, null, 0, 0);
            return;
        }
        newRowScalar(row, EscfColumnKind.LONG, value, 0.0, null, 0, 0);
    }

    public void setDouble(int row, double value) {
        setDouble(row, value, null);
    }

    /** Positional form of {@link #addDouble(double, XContentString.UTF8Bytes)}. */
    public void setDouble(int row, double value, @Nullable XContentString.UTF8Bytes lexicalForm) {
        byte[] text = lexicalForm == null ? null : lexicalForm.bytes();
        // Position is needed to store the spellings when available.
        int off = lexicalForm == null ? 0 : lexicalForm.offset();
        int len = lexicalForm == null ? 0 : lexicalForm.length();
        if (row == lastWrittenRow) {
            sameRowScalar(EscfColumnKind.DOUBLE, 0L, value, text, off, len);
            return;
        }
        newRowScalar(row, EscfColumnKind.DOUBLE, 0L, value, text, off, len);
    }

    public void setBoolean(int row, boolean value) {
        if (row == lastWrittenRow) {
            if (booleanArrayColumns == false) {
                throw new IllegalStateException("a second same-row boolean is not representable");
            }
            sameRowScalar(EscfColumnKind.BOOL, value ? 1L : 0L, 0.0, null, 0, 0);
            return;
        }
        newRowScalar(row, EscfColumnKind.BOOL, value ? 1L : 0L, 0.0, null, 0, 0);
    }

    public void setString(int row, XContentString.UTF8Bytes value) {
        setBytes(row, EscfColumnKind.STRING, value.bytes(), value.offset(), value.length());
    }

    public void setString(int row, BytesRef value) {
        setBytes(row, EscfColumnKind.STRING, value.bytes, value.offset, value.length);
    }

    public void setString(int row, byte[] bytes, int offset, int length) {
        setBytes(row, EscfColumnKind.STRING, bytes, offset, length);
    }

    public void setBinary(int row, BytesRef value) {
        setBytes(row, EscfColumnKind.BINARY, value.bytes, value.offset, value.length);
    }

    public void setNull(int row) {
        assert row > lastWrittenRow : nonDecreasing(row);
        fillGapTo(row);
        promoteToUnion();
        current.addNull();
        lastWrittenRow = row;
    }

    /**
     * Positional raw-bits write for a fixed-64 (LONG or DOUBLE) column. The {@code bits} parameter
     * is the raw 64-bit little-endian word: for LONG that is the value itself; for DOUBLE it is
     * {@link Double#doubleToRawLongBits(double)}.
     */
    public void setRawFixed64(int row, byte kind, long bits) {
        setRawFixed64(row, kind, bits, null);
    }

    /** Like {@link #setRawFixed64(int, byte, long)}, carrying a DOUBLE value's stored spelling when it has one. */
    public void setRawFixed64(int row, byte kind, long bits, @Nullable BytesRef lexicalForm) {
        assert kind == EscfColumnKind.LONG || kind == EscfColumnKind.DOUBLE;
        assert lexicalForm == null || kind == EscfColumnKind.DOUBLE : "only doubles carry a lexical form";
        byte[] text = lexicalForm == null ? null : lexicalForm.bytes;
        int off = lexicalForm == null ? 0 : lexicalForm.offset;
        int len = lexicalForm == null ? 0 : lexicalForm.length;
        if (row == lastWrittenRow) {
            sameRowScalar(kind, bits, Double.longBitsToDouble(bits), text, off, len);
            return;
        }
        newRowScalar(row, kind, bits, Double.longBitsToDouble(bits), text, off, len);
    }

    /**
     * Appends a raw UNION row verbatim, bypassing all type-dispatch and value decoding. The column
     * must have been primed as a UNION via {@link #hintUnion()} before any row is written.
     *
     * <p>The type byte is stamped directly into the type vector; the payload bytes are copied into the
     * data buffer without interpretation. Zero-payload types ({@link SourceValueType#NULL},
     * {@link SourceValueType#TRUE}, {@link SourceValueType#FALSE}, {@link SourceValueType#ABSENT})
     * must be passed with a zero-length {@code payload}; numeric types must carry exactly 8 bytes, except
     * {@link SourceValueType#DOUBLE_TEXT}, which carries the double followed by its spelling.
     *
     * <p>Absent rows do not advance the write cursor ({@code lastWrittenRow} is not updated), matching
     * the convention of {@link #addAbsent()}.
     */
    public void addRawUnionRow(byte type, BytesRef payload) {
        assert current instanceof UnionBuilder : "addRawUnionRow requires hintUnion() to have been called first";
        UnionBuilder ub = (UnionBuilder) current;
        int row = ub.rowsConsumed();
        ub.beginInlineSlot(type);
        if (payload.length > 0) {
            ub.slotBytes(payload.bytes, payload.offset, payload.length);
        }
        if (type == SourceValueType.ABSENT) {
            ub.endAbsentSlot();
        } else {
            ub.endInlineSlot();
            lastWrittenRow = row;
        }
    }

    private void setBytes(int row, byte kind, byte[] bytes, int off, int len) {
        if (row == lastWrittenRow) {
            sameRowScalar(kind, 0L, 0.0, bytes, off, len);
            return;
        }
        newRowScalar(row, kind, 0L, 0.0, bytes, off, len);
    }

    /** Returns {@code true} between {@link #beginArray} and {@link #endArray}. */
    public boolean isArrayOpen() {
        return arrayOpen;
    }

    /** Opens an array cell for {@code row}; elements are supplied via {@code appendX} until {@link #endArray}. */
    public void beginArray(int row) {
        assert arrayOpen == false : "beginArray without a matching endArray";
        assert row > lastWrittenRow : nonDecreasing(row);
        fillGapTo(row);
        ArrayBuilder ab = prepareColumnarArrayRow(UNSET_ARRAY_KIND);
        if (ab == null) {
            // A scalar column in SPLIT met an array: open an inline UNION_ARRAY slot on the union instead.
            ((UnionBuilder) current).beginInlineSlot(SourceValueType.UNION_ARRAY);
        } else {
            ab.startRow();
        }
        arrayOpen = true;
        lastWrittenRow = row;
    }

    /** Appends a boolean to an open row, preserving its type tag if the row has to go inline. */
    public void appendBoolean(boolean value) {
        byte type = value ? SourceValueType.TRUE : SourceValueType.FALSE;
        if (current instanceof ArrayBuilder ab) {
            if (booleanArrayColumns && (ab.childKind() == UNSET_ARRAY_KIND || ab.childKind() == EscfColumnKind.BOOL)) {
                ab.appendBoolean(value);
                return;
            }
            heterogeneousArrayElement(type, 0L, 0.0, null, 0, 0);
        } else {
            appendUnionArrayElement(type, 0L, 0.0, null, 0, 0);
        }
    }

    public void appendLong(long value) {
        if (current instanceof ArrayBuilder ab) {
            if (ab.childKind() == UNSET_ARRAY_KIND || ab.childKind() == EscfColumnKind.LONG) {
                ab.appendLong(value);
                return;
            }
            heterogeneousArrayElement(SourceValueType.LONG, value, 0.0, null, 0, 0);
        } else {
            appendUnionArrayElement(SourceValueType.LONG, value, 0.0, null, 0, 0);
        }
    }

    public void appendDouble(double value) {
        if (current instanceof ArrayBuilder ab) {
            if (ab.childKind() == UNSET_ARRAY_KIND || ab.childKind() == EscfColumnKind.DOUBLE) {
                ab.appendDouble(value, null, 0, 0);
                return;
            }
            heterogeneousArrayElement(SourceValueType.DOUBLE, 0L, value, null, 0, 0);
        } else {
            appendUnionArrayElement(SourceValueType.DOUBLE, 0L, value, null, 0, 0);
        }
    }

    public void appendString(BytesRef value) {
        appendBytesElement(EscfColumnKind.STRING, SourceValueType.STRING, value.bytes, value.offset, value.length);
    }

    public void appendString(XContentString.UTF8Bytes value) {
        appendBytesElement(EscfColumnKind.STRING, SourceValueType.STRING, value.bytes(), value.offset(), value.length());
    }

    /**
     * Appends a BINARY element to the current array row. Counterpart to {@link #appendString(BytesRef)}.
     */
    public void appendBinary(BytesRef value) {
        appendBytesElement(EscfColumnKind.BINARY, SourceValueType.BINARY, value.bytes, value.offset, value.length);
    }

    /**
     * Appends a raw 64-bit element to the current array row. Unlike {@link #appendLong} and
     * {@link #appendDouble}, takes a raw bit pattern and passes it through to the builder without a
     * {@code Double.longBitsToDouble → doubleToRawLongBits} round trip.
     *
     * @param childKind the element kind ({@link EscfColumnKind#LONG} or {@link EscfColumnKind#DOUBLE})
     * @param bits      the raw 64-bit value (for DOUBLE: {@link Double#doubleToRawLongBits(double)})
     */
    public void appendFixedBits(byte childKind, long bits) {
        appendFixedBits(childKind, bits, null);
    }

    /**
     * Like {@link #appendFixedBits(byte, long)}, carrying a DOUBLE element's stored spelling when it has one. An element
     * that goes into a DOUBLE child keeps it in the child's sidecar; one that goes inline on a union keeps it as a
     * {@link SourceValueType#DOUBLE_TEXT} element.
     */
    public void appendFixedBits(byte childKind, long bits, @Nullable BytesRef lexicalForm) {
        assert childKind == EscfColumnKind.LONG || childKind == EscfColumnKind.DOUBLE;
        assert lexicalForm == null || childKind == EscfColumnKind.DOUBLE : "only doubles carry a lexical form";
        byte[] text = lexicalForm == null ? null : lexicalForm.bytes;
        int off = lexicalForm == null ? 0 : lexicalForm.offset;
        int len = lexicalForm == null ? 0 : lexicalForm.length;
        byte typeByte = childKind == EscfColumnKind.LONG ? SourceValueType.LONG : doubleTypeByte(text);
        if (current instanceof ArrayBuilder ab) {
            if (ab.childKind() == UNSET_ARRAY_KIND || ab.childKind() == childKind) {
                ab.appendFixedBits(childKind, bits, text, off, len);
                return;
            }
            heterogeneousArrayElement(typeByte, bits, Double.longBitsToDouble(bits), text, off, len);
        } else {
            appendUnionArrayElement(typeByte, bits, Double.longBitsToDouble(bits), text, off, len);
        }
    }

    /**
     * Appends a raw 32-bit float element ({@link Float#floatToRawIntBits}) to the current array row, which keeps it in a
     * {@link EscfColumnKind#FLOAT} child. Counterpart to {@link #appendFixedBits} for that child kind.
     */
    public void appendFloatBits(int bits) {
        if (current instanceof ArrayBuilder ab) {
            if (ab.childKind() == UNSET_ARRAY_KIND || ab.childKind() == EscfColumnKind.FLOAT) {
                ab.appendFloatBits(bits);
                return;
            }
            // a union keeps the element widened to a DOUBLE, as it did before FLOAT children existed
            heterogeneousArrayElement(SourceValueType.DOUBLE, 0L, Float.intBitsToFloat(bits), null, 0, 0);
        } else {
            appendUnionArrayElement(SourceValueType.DOUBLE, 0L, Float.intBitsToFloat(bits), null, 0, 0);
        }
    }

    /** The inline type byte of a double: {@code DOUBLE_TEXT} when it carries its spelling. */
    private static byte doubleTypeByte(@Nullable byte[] lexicalForm) {
        return lexicalForm == null ? SourceValueType.DOUBLE : SourceValueType.DOUBLE_TEXT;
    }

    private void appendBytesElement(byte childKind, byte typeByte, byte[] bytes, int off, int len) {
        if (current instanceof ArrayBuilder ab) {
            if (ab.childKind() == UNSET_ARRAY_KIND || ab.childKind() == childKind) {
                ab.appendBytes(childKind, bytes, off, len);
                return;
            }
            heterogeneousArrayElement(typeByte, 0L, 0.0, bytes, off, len);
        } else {
            appendUnionArrayElement(typeByte, 0L, 0.0, bytes, off, len);
        }
    }

    public void endArray() {
        assert arrayOpen : "endArray without a matching beginArray";
        if (current instanceof UnionBuilder ub) {
            ub.endInlineSlot();
        }
        arrayOpen = false;
    }

    /**
     * Appends {@code additionalCopies} more copies of the last row, which is typically more efficient than just
     * re-encoding the value multiple times.
     * Write the value once (closing an array cell with {@link #endArray()} if one was opened), then
     * call this to materialise the remaining copies.
     *
     * <p>An absent last row is repeated as {@code additionalCopies} more absent rows. Because the copies are byte-level,
     * every value of a row must be written before it is repeated: a same-row write after a repeat (the
     * {@link CollisionPolicy#MERGE} multi-value path) extends the last copy only.
     */
    public void repeatLastRow(int additionalCopies) {
        assert arrayOpen == false : "repeatLastRow while an array is open";
        assert finished == false : "repeatLastRow after finish";
        assert additionalCopies >= 0 : "additionalCopies must not be negative, got " + additionalCopies;
        assert (current == null ? leadingAbsents : current.rowsConsumed()) > 0 : "repeatLastRow before any row was written";
        if (additionalCopies == 0) {
            return;
        }
        if (current != null && lastWrittenRow == current.rowsConsumed() - 1) {
            current.repeatLastRow(additionalCopies);
            lastWrittenRow += additionalCopies;
        } else {
            addAbsents(additionalCopies);
        }
    }

    /**
     * Determines the column kind and serialises it. An all-absent (or empty) column finishes as
     * {@link EscfColumnKind#LONG} with an all-absent bitset.
     */
    public EscfColumnData finish(int docCount) {
        assert arrayOpen == false : "finish while an array is open";
        assert finished == false : "finish called twice";
        assert stringWriteFailed == false : STRING_WRITE_FAILED;
        if (current == null) {
            FixedNumericBuilder allAbsent = new FixedNumericBuilder(EscfColumnKind.LONG, recycler);
            backfillLeadingAbsents(allAbsent);
            current = allAbsent;
        }
        // A column of only empty arrays and absents cannot be a typed ARRAY; finish it as a union.
        if (current instanceof ArrayBuilder ab && ab.childKind() == UNSET_ARRAY_KIND) {
            current = rewriteArrayToUnion(ab);
        }
        // Fill trailing absent rows: the positional surface leaves rows after the last written value implicit.
        while (current.rowsConsumed() < docCount) {
            current.addAbsent();
        }
        EscfColumnData data = current.finish(docCount);
        finished = true;
        return data;
    }

    /**
     * Releases the buffers this builder still owns. A no-op after a successful {@link #finish(int)},
     * which moves ownership of every buffer to the returned {@link EscfColumnData}. Idempotent, so a
     * builder can be declared in a try-with-resources header and finished inside the block.
     */
    @Override
    public void close() {
        if (finished == false && current != null) {
            current.discard();
            current = null;
        }
    }

    /**
     * Returns the next fresh row index for the append surface, i.e. the number of rows (present + absent)
     * recorded so far — the row index the next {@code addX}/{@code addAbsent} call would land on.
     */
    public int nextAppendRow() {
        assert stringWriteFailed == false : STRING_WRITE_FAILED;
        return nextAppendRowUnchecked();
    }

    private int nextAppendRowUnchecked() {
        return current == null ? leadingAbsents : current.rowsConsumed();
    }

    /** Fills the absent gap so that the number of consumed rows becomes {@code row}. */
    private void fillGapTo(int row) {
        if (current == null) {
            assert row >= leadingAbsents : "cannot write row " + row + " below leading absents " + leadingAbsents;
            leadingAbsents = row;
        } else {
            assert row >= current.rowsConsumed() : "row " + row + " already consumed " + current.rowsConsumed();
            int gap = row - current.rowsConsumed();
            if (gap > 0) {
                current.addAbsents(gap);
            }
        }
    }

    private void backfillLeadingAbsents(TypedBuilder builder) {
        builder.addAbsents(leadingAbsents);
        leadingAbsents = 0;
    }

    /**
     * Writes a scalar into a new row. {@code bytes/off/len} is the value for STRING and BINARY, and the optional stored
     * spelling ({@code null} = none) for DOUBLE.
     */
    private void newRowScalar(int row, byte kind, long longBits, double dbl, byte[] bytes, int off, int len) {
        assert lockedKind == -1 || kind == lockedKind
            : "column locked to " + EscfColumnKind.name(lockedKind) + " but received " + EscfColumnKind.name(kind);
        assert row > lastWrittenRow : nonDecreasing(row);
        fillGapTo(row);
        if (current == null) {
            current = newScalarWithBackfill(kind);
            writeScalar(current, kind, longBits, dbl, bytes, off, len);
        } else if (current instanceof ArrayBuilder ab) {
            // A scalar row meeting an existing ARRAY column.
            boolean resolvesEmpty = ab.childKind() == UNSET_ARRAY_KIND && kind == EscfColumnKind.BOOL && booleanArrayColumns;
            if (merges && (ab.childKind() == kind || resolvesEmpty)) {
                ab.startRow();
                appendScalarAsElement(ab, kind, longBits, dbl, bytes, off, len);
            } else {
                // SPLIT scalar-after-array, or MERGE child-kind mismatch → rewrite the array to a union.
                promoteToUnion();
                writeScalar(current, kind, longBits, dbl, bytes, off, len);
            }
        } else if (current.kind() == kind || current.kind() == EscfColumnKind.UNION) {
            writeScalar(current, kind, longBits, dbl, bytes, off, len);
        } else {
            promoteToUnion();
            writeScalar(current, kind, longBits, dbl, bytes, off, len);
        }
        lastWrittenRow = row;
    }

    /** Applies a second value for the last written row (multi-value). */
    private void sameRowScalar(byte kind, long longBits, double dbl, byte[] bytes, int off, int len) {
        assert lockedKind == -1 || kind == lockedKind
            : "column locked to " + EscfColumnKind.name(lockedKind) + " but received " + EscfColumnKind.name(kind);
        if (current instanceof ArrayBuilder ab) {
            if (ab.childKind() == kind || ab.childKind() == UNSET_ARRAY_KIND) {
                appendScalarAsElement(ab, kind, longBits, dbl, bytes, off, len);
            } else {
                // A same-row element of a different kind → heterogeneous inline array for this row.
                heterogeneousArrayElement(scalarTypeByte(kind, longBits), longBits, dbl, bytes, off, len);
            }
        } else if (merges && current != null && current.kind() == kind) {
            ArrayBuilder ab = current.promoteToArray(splitValidity, recycler);
            current = ab;
            appendScalarAsElement(ab, kind, longBits, dbl, bytes, off, len);
        } else {
            // SPLIT never legitimately sees a same-row second scalar (the row buffer rejects duplicate keys).
            throw new IllegalStateException(
                merges
                    ? "a second same-row scalar of a different kind is not representable"
                    : "a second same-row scalar is not representable under SPLIT"
            );
        }
    }

    private TypedBuilder newScalarWithBackfill(byte kind) {
        TypedBuilder b = newScalar(kind, recycler);
        backfillLeadingAbsents(b);
        return b;
    }

    private static void writeScalar(TypedBuilder b, byte kind, long longBits, double dbl, byte[] bytes, int off, int len) {
        switch (kind) {
            case EscfColumnKind.BOOL -> b.addBoolean(longBits != 0);
            case EscfColumnKind.LONG -> b.addLong(longBits);
            case EscfColumnKind.DOUBLE -> b.addDouble(dbl, bytes, off, len);
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> b.addBytes(kind, bytes, off, len);
            default -> throw new AssertionError("not a scalar kind: " + EscfColumnKind.name(kind));
        }
    }

    private static void appendScalarAsElement(ArrayBuilder ab, byte kind, long longBits, double dbl, byte[] bytes, int off, int len) {
        switch (kind) {
            case EscfColumnKind.BOOL -> ab.appendBoolean(longBits != 0);
            case EscfColumnKind.LONG -> ab.appendLong(longBits);
            case EscfColumnKind.DOUBLE -> ab.appendDouble(dbl, bytes, off, len);
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> ab.appendBytes(kind, bytes, off, len);
            default -> throw new AssertionError("not a scalar kind: " + EscfColumnKind.name(kind));
        }
    }

    /** Appends the element under {@code reader} to {@code ab}, with its stored spelling when it is a double that has one. */
    private static void appendReaderElement(
        ArrayBuilder ab,
        byte childKind,
        InlineArrayReader reader,
        @Nullable XContentString.UTF8Bytes lexicalForm
    ) {
        switch (childKind) {
            case EscfColumnKind.LONG -> ab.appendLong(reader.type() == SourceValueType.INT ? reader.intValue() : reader.longValue());
            case EscfColumnKind.DOUBLE -> {
                double value = reader.type() == SourceValueType.FLOAT ? reader.floatValue() : reader.doubleValue();
                // The spelling came beside the packed array, or the element holds it itself
                XContentString.UTF8Bytes text = lexicalForm == null && reader.type() == SourceValueType.DOUBLE_TEXT
                    ? reader.textValue().bytes()
                    : lexicalForm;
                if (text == null) {
                    ab.appendDouble(value, null, 0, 0);
                } else {
                    ab.appendDouble(value, text.bytes(), text.offset(), text.length());
                }
            }
            case EscfColumnKind.STRING -> {
                XContentString.UTF8Bytes b = reader.textValue().bytes();
                ab.appendBytes(EscfColumnKind.STRING, b.bytes(), b.offset(), b.length());
            }
            default -> throw new AssertionError("not a columnar array child kind: " + EscfColumnKind.name(childKind));
        }
    }

    /**
     * Prepares {@code current} to accept a columnar array row of {@code childKind}. Returns the
     * {@link ArrayBuilder}, or {@code null} if the value must go inline on a union (in which case
     * {@code current} is a {@link UnionBuilder}).
     */
    private ArrayBuilder prepareColumnarArrayRow(byte childKind) {
        if (current == null) {
            ArrayBuilder ab = new ArrayBuilder(childKind, splitValidity, recycler);
            backfillLeadingAbsents(ab);
            current = ab;
            return ab;
        }
        if (current instanceof ArrayBuilder ab) {
            if (childKind == UNSET_ARRAY_KIND || ab.childKind() == UNSET_ARRAY_KIND || ab.childKind() == childKind) {
                return ab;
            }
            // Child-kind change → rewrite the columnar array to a union; the new array goes inline.
            current = rewriteArrayToUnion(ab);
            return null;
        }
        if (current.kind() == EscfColumnKind.UNION) {
            return null;
        }
        if (merges
            && (childKind == UNSET_ARRAY_KIND || current.kind() == childKind)
            && (current.kind() != EscfColumnKind.BOOL || booleanArrayColumns)) {
            ArrayBuilder ab = current.promoteToArray(splitValidity, recycler);
            current = ab;
            return ab;
        }
        // SPLIT scalar+array, or MERGE kind mismatch → union.
        promoteToUnion();
        return null;
    }

    /**
     * Handles a heterogeneous element inside an open element-append array: rewrites the columnar array to a
     * union, re-opens the current row as a {@code UNION_ARRAY} slot, then appends the conflicting element.
     */
    private void heterogeneousArrayElement(byte typeByte, long longBits, double dbl, byte[] bytes, int off, int len) {
        assert current instanceof ArrayBuilder;
        ArrayBuilder ab = (ArrayBuilder) current;
        // The open row is the last one; capture its elements before the rewrite consumes the child buffer.
        int openRow = ab.rowsConsumed() - 1;
        UnionBuilder union = rewriteArrayToUnion(ab, openRow); // rewrites rows [0, openRow) as committed slots
        // Re-open the current row as a UNION_ARRAY slot and replay its homogeneous elements with per-element types.
        union.beginInlineSlot(SourceValueType.UNION_ARRAY);
        replayRowAsUnionElements(union, ab, openRow);
        current = union;
        appendUnionArrayElement(typeByte, longBits, dbl, bytes, off, len);
    }

    /** Appends one element into the currently-open inline {@code UNION_ARRAY} slot on the union. */
    private void appendUnionArrayElement(byte typeByte, long longBits, double dbl, byte[] bytes, int off, int len) {
        UnionBuilder union = (UnionBuilder) current;
        union.slotByte(typeByte);
        switch (typeByte) {
            case SourceValueType.TRUE, SourceValueType.FALSE -> {
            } // The tag carries the value.
            case SourceValueType.LONG -> union.slotLongLE(longBits);
            case SourceValueType.DOUBLE -> union.slotLongLE(Double.doubleToRawLongBits(dbl));
            case SourceValueType.DOUBLE_TEXT -> {
                union.slotIntLE(Long.BYTES + len);
                union.slotLongLE(Double.doubleToRawLongBits(dbl));
                union.slotBytes(bytes, off, len);
            }
            case SourceValueType.STRING, SourceValueType.BINARY -> {
                union.slotIntLE(len);
                union.slotBytes(bytes, off, len);
            }
            default -> throw new AssertionError("unexpected union array element type " + SourceValueType.name(typeByte));
        }
    }

    private void promoteToUnion() {
        if (current != null && current.kind() == EscfColumnKind.UNION) {
            return;
        }
        if (current == null) {
            UnionBuilder union = new UnionBuilder(recycler);
            backfillLeadingAbsents(union);
            current = union;
        } else if (current instanceof ArrayBuilder ab) {
            current = rewriteArrayToUnion(ab);
        } else {
            current = current.promote(recycler);
        }
    }

    /** Rewrites all rows of {@code ab} into a union of inline arrays. */
    private UnionBuilder rewriteArrayToUnion(ArrayBuilder ab) {
        return rewriteArrayToUnion(ab, ab.rowsConsumed());
    }

    /**
     * Rewrites the first {@code upToRow} rows of {@code ab} into a fresh {@link UnionBuilder}: present
     * non-empty rows become {@code FIXED_ARRAY} slots except for booleans and doubles with stored spellings,
     * which need per-element tags in a {@code UNION_ARRAY}. Empty arrays become empty {@code UNION_ARRAY}
     * slots and absents stay absent.
     * Rows {@code [upToRow, rowsConsumed)} are left for the caller.
     */
    private UnionBuilder rewriteArrayToUnion(ArrayBuilder ab, int upToRow) {
        ab.seal();
        UnionBuilder union = new UnionBuilder(recycler);
        BytesReference childBytes = ab.childData.bytes();
        BytesReference childLexicalFormBytes = ab.childLexicalForms == null ? null : ab.childLexicalForms.data.bytes();
        int width = fixedWidth(ab.childKind);
        // Unresolved kind (only empty arrays/absents) never reaches the typed slot branch below.
        byte elemType = ab.childKind == UNSET_ARRAY_KIND || ab.childKind == EscfColumnKind.BOOL ? 0 : childInlineType(ab.childKind);
        for (int r = 0; r < upToRow; r++) {
            int from = ab.rowOffsets[r];
            int to = ab.rowOffsets[r + 1];
            if (ab.isAbsentRow(r, from, to)) {
                union.addAbsent();
            } else if (from == to) {
                union.addInlineArray(SourceValueType.UNION_ARRAY, EMPTY_BYTES); // present empty array
            } else if (ab.childKind == EscfColumnKind.BOOL) {
                union.beginInlineSlot(SourceValueType.UNION_ARRAY);
                ab.writeBooleanTags(union, from, to);
                union.endInlineSlot();
            } else if (ab.anyLexicalForm(from, to)) {
                // if there is a lexical form, we store array as [DOUBLE, DOUBLE_TEXT, ...]
                // This needs to be a UNION_ARRAY
                union.beginInlineSlot(SourceValueType.UNION_ARRAY);
                for (int i = from; i < to; i++) {
                    slotDoubleElement(union, ab, childBytes, childLexicalFormBytes, i);
                }
                union.endInlineSlot();
            } else {
                union.beginInlineSlot(SourceValueType.FIXED_ARRAY);
                union.slotByte(elemType);
                if (ab.childKind == EscfColumnKind.FLOAT) {
                    appendWidenedFloats(union, childBytes, from, to);
                } else if (width > 0) {
                    union.slotSlice(childBytes, from * width, (to - from) * width);
                } else {
                    for (int e = from; e < to; e++) {
                        int bf = ab.childOffsets[e];
                        int bt = ab.childOffsets[e + 1];
                        union.slotIntLE(bt - bf);
                        union.slotSlice(childBytes, bf, bt - bf);
                    }
                }
                union.endInlineSlot();
            }
        }
        if (upToRow == ab.rowsConsumed()) {
            ab.release();
        }
        return union;
    }

    /**
     * Writes element {@code row} of a DOUBLE child into the open {@code UNION_ARRAY} slot, typed by whether it has a spelling.
     * {@code childLexicalFormBytes} are the bytes of the child's spellings, {@code null} when it has none. The caller takes them once
     * for all the elements it writes, because building that view of a buffer walks all the pages of the buffer.
     */
    private static void slotDoubleElement(
        UnionBuilder union,
        ArrayBuilder ab,
        BytesReference childBytes,
        @Nullable BytesReference childLexicalFormBytes,
        int row
    ) {
        assert ab.childKind == EscfColumnKind.DOUBLE;
        int textLen = ab.lexicalFormLength(row);
        if (textLen == 0) {
            // If there is no lexical form associated with the DOUBLE, store it as a DOUBLE
            union.slotByte(SourceValueType.DOUBLE);
            union.slotSlice(childBytes, row * 8, 8);
        } else {
            // When lexical diverges from canonical it as a DOUBLE_TEXT
            // First 8 bytes are the double value and then the text
            union.slotByte(SourceValueType.DOUBLE_TEXT);
            union.slotIntLE(Long.BYTES + textLen);
            union.slotSlice(childBytes, row * 8, 8);
            union.slotSlice(childLexicalFormBytes, ab.childLexicalForms.offsets[row], textLen);
        }
    }

    /** Replays row {@code r} of {@code ab} into the currently-open union slot as typed elements. */
    private void replayRowAsUnionElements(UnionBuilder union, ArrayBuilder ab, int r) {
        int from = ab.rowOffsets[r];
        int to = ab.elemCount;
        if (from == to) {
            ab.release();
            return;
        }
        if (ab.childKind == EscfColumnKind.BOOL) {
            ab.writeBooleanTags(union, from, to);
            ab.release();
            return;
        }
        int width = fixedWidth(ab.childKind);
        byte elemType = childInlineType(ab.childKind);
        BytesReference childBytes = ab.childData.bytes();
        BytesReference childLexicalFormBytes = ab.childLexicalForms == null ? null : ab.childLexicalForms.data.bytes();
        if (ab.childKind == EscfColumnKind.FLOAT) {
            EscfFloatColumn.forEachRawBits(childBytes.slice(from * Float.BYTES, (to - from) * Float.BYTES), bits -> {
                union.slotByte(elemType);
                union.slotLongLE(widen(bits));
            });
        } else {
            for (int i = from; i < to; i++) {
                if (ab.childKind == EscfColumnKind.DOUBLE) {
                    slotDoubleElement(union, ab, childBytes, childLexicalFormBytes, i);
                    continue;
                }
                union.slotByte(elemType);
                if (width > 0) {
                    union.slotSlice(childBytes, i * width, width);
                } else {
                    int bf = ab.childOffsets[i];
                    int bt = ab.childOffsets[i + 1];
                    union.slotIntLE(bt - bf);
                    union.slotSlice(childBytes, bf, bt - bf);
                }
            }
        }
        ab.release();
    }

    /**
     * The bytes an element of a fixed-width array child of {@code childKind} takes, or {@code -1} for a variable-width (or
     * unresolved) child. Each fixed-width child stores its elements in the inline array layout of its element type.
     */
    private static int fixedWidth(byte childKind) {
        return switch (childKind) {
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE -> Long.BYTES;
            case EscfColumnKind.FLOAT -> Float.BYTES;
            default -> -1;
        };
    }

    /**
     * Appends the elements {@code [from, to)} of a FLOAT child to the open inline slot of {@code union}, widened to doubles. A FLOAT
     * child rewritten to a union keeps its elements as the DOUBLEs it held before FLOAT children existed, so that the union, and the
     * row sizes estimated from it, are the same whichever child kind the encoder used.
     */
    private static void appendWidenedFloats(UnionBuilder union, BytesReference childBytes, int from, int to) {
        EscfFloatColumn.forEachRawBits(
            childBytes.slice(from * Float.BYTES, (to - from) * Float.BYTES),
            bits -> union.slotLongLE(widen(bits))
        );
    }

    /** The raw bits of the double that the float with raw bits {@code bits} widens to. */
    private static long widen(int bits) {
        return Double.doubleToRawLongBits(Float.intBitsToFloat(bits));
    }

    private static byte childInlineType(byte childKind) {
        return switch (childKind) {
            case EscfColumnKind.LONG -> SourceValueType.LONG;
            case EscfColumnKind.DOUBLE -> SourceValueType.DOUBLE;
            // A union keeps the elements of a FLOAT child widened to DOUBLEs (see appendWidenedFloats)
            case EscfColumnKind.FLOAT -> SourceValueType.DOUBLE;
            case EscfColumnKind.STRING -> SourceValueType.STRING;
            case EscfColumnKind.BINARY -> SourceValueType.BINARY;
            default -> throw new AssertionError("not a columnar array child kind: " + EscfColumnKind.name(childKind));
        };
    }

    private static byte scalarTypeByte(byte kind, long longBits) {
        return switch (kind) {
            case EscfColumnKind.BOOL -> longBits != 0 ? SourceValueType.TRUE : SourceValueType.FALSE;
            case EscfColumnKind.LONG -> SourceValueType.LONG;
            case EscfColumnKind.DOUBLE -> SourceValueType.DOUBLE;
            case EscfColumnKind.STRING -> SourceValueType.STRING;
            case EscfColumnKind.BINARY -> SourceValueType.BINARY;
            default -> throw new AssertionError("not a scalar kind: " + EscfColumnKind.name(kind));
        };
    }

    private String nonDecreasing(int row) {
        return "rows must be non-decreasing: " + row + " is not greater than the last written row " + lastWrittenRow;
    }

    private static TypedBuilder newScalar(byte kind, Recycler<BytesRef> recycler) {
        return switch (kind) {
            case EscfColumnKind.LONG, EscfColumnKind.DOUBLE -> new FixedNumericBuilder(kind, recycler);
            case EscfColumnKind.BOOL -> new BoolBuilder();
            case EscfColumnKind.STRING, EscfColumnKind.BINARY -> new VarBuilder(kind, recycler);
            default -> throw new IllegalArgumentException("No scalar builder for kind " + EscfColumnKind.name(kind));
        };
    }

    /**
     * Returns the fixed columnar child kind for a packed array, {@link #UNSET_ARRAY_KIND} for an empty
     * array, or {@link #UNION_CHILD_KIND} if the array must go inline.
     */
    private byte arrayChildKind(byte arrayType, byte[] packed) {
        int len = packed.length;
        if (len == 0) {
            return UNSET_ARRAY_KIND;
        }
        if (arrayType == SourceValueType.UNION_ARRAY && booleanArrayColumns) {
            // TRUE and FALSE have no payload, so even an all-true array has one tag per element.
            for (byte type : packed) {
                if (type != SourceValueType.TRUE && type != SourceValueType.FALSE) {
                    return UNION_CHILD_KIND;
                }
            }
            return EscfColumnKind.BOOL;
        }
        if (arrayType != SourceValueType.FIXED_ARRAY) {
            return UNION_CHILD_KIND;
        }
        return switch (packed[0]) {
            case SourceValueType.INT, SourceValueType.LONG -> EscfColumnKind.LONG;
            case SourceValueType.FLOAT, SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> EscfColumnKind.DOUBLE;
            case SourceValueType.STRING -> EscfColumnKind.STRING;
            default -> UNION_CHILD_KIND;
        };
    }

    private interface TypedBuilder {

        byte kind();

        /** Number of rows accumulated so far (present + absent). */
        int rowsConsumed();

        void addLong(long value);

        /** {@code lexicalForm/off/len} is the double's stored spelling, or {@code null} when its canonical rendering is its spelling. */
        void addDouble(double value, byte[] lexicalForm, int off, int len);

        void addBoolean(boolean value);

        void addBytes(byte kind, byte[] bytes, int offset, int length);

        void addString(Utf8Value value);

        void addNull();

        void addAbsent();

        /** Records {@code n} consecutive absent rows. Default falls back to repeated {@link #addAbsent()}; override for bulk efficiency. */
        default void addAbsents(int n) {
            for (int i = 0; i < n; i++) {
                addAbsent();
            }
        }

        /**
         * Appends {@code additionalCopies} more copies of the last row by replicating its bytes and offsets rather than
         * re-encoding its value. The last row must be present.
         */
        void repeatLastRow(int additionalCopies);

        /**
         * Drops the rows from {@code rows} on, and any bytes written past the end of the last row kept, such as those of a
         * value whose write threw.
         */
        void truncate(int rows);

        /** The last present row, or {@code -1} if none; only meaningful under SPLIT, where validity marks every absent row. */
        int lastPresentRow();

        /** Near-free promotion to a union (adopts the value buffer where the layout allows). */
        UnionBuilder promote(Recycler<BytesRef> recycler);

        /**
         * Promotion to a columnar ARRAY (scalar buffer becomes the array child); only scalar builders support it. The array keeps
         * the absent rows of the scalar column absent when {@code splitValidity} is set, and makes them empty arrays otherwise.
         */
        default ArrayBuilder promoteToArray(boolean splitValidity, Recycler<BytesRef> recycler) {
            throw new AssertionError("column kind " + EscfColumnKind.name(kind()) + " cannot promote to array");
        }

        EscfColumnData finish(int docCount);

        void discard();

        /** The memory held, recycled pages included. */
        long ramBytesUsed();
    }

    private abstract static class BaseBuilder implements TypedBuilder {

        int count;
        FixedBitSet validity;

        final long validityBytes() {
            return validity == null ? 0 : validity.ramBytesUsed();
        }

        final long stringScratchBytes() {
            return stringScratch == null ? 0 : RamUsageEstimator.sizeOf(stringScratch);
        }

        @Override
        public int rowsConsumed() {
            return count;
        }

        /** Marks the current row absent, materialising the validity bitset on first absence. */
        final void advanceAbsent() {
            if (validity == null) {
                validity = new FixedBitSet(Math.max(64, count + 1));
                validity.set(0, count); // [0, count) present
            } else {
                validity = FixedBitSet.ensureCapacity(validity, count + 1);
            }
            count++;
        }

        /** Marks {@code n} consecutive rows absent; materialises and grows the validity bitset once. */
        final void bulkAdvanceAbsent(int n) {
            if (n == 0) return;
            if (validity == null) {
                validity = new FixedBitSet(Math.max(64, count + n));
                validity.set(0, count); // [0, count) are present
            } else {
                validity = FixedBitSet.ensureCapacity(validity, count + n);
            }
            // bits [count, count+n) remain 0 (absent)
            count += n;
        }

        /** Holds a string that does not fit in the stream's current page; see {@link #writeString}. */
        private byte[] stringScratch;

        /**
         * Writes {@code value} to {@code out} and returns its length. The value goes straight into the stream's current page
         * when {@link Utf8Value#maxLength()} plus {@link StringPadding#BYTES} fits there, and through a scratch buffer otherwise.
         */
        final int writeString(RecyclerBytesStreamOutput out, Utf8Value value) {
            final int reserve = value.maxLength() + StringPadding.BYTES;
            final BytesRef page = out.tryGetPageForWrite(reserve);
            if (page != null) {
                final int length = value.copyTo(page.bytes, page.offset);
                out.unreserve(reserve - length);
                return length;
            }
            return writeStringAcrossPages(out, value, reserve);
        }

        /**
         * Write to a temp buffer and use the existing writeBytes route (which handles cross-page correctly)
         *
         * <p>Kept out of {@link #writeString} so that its common path stays small enough for C2 to inline.
         */
        private int writeStringAcrossPages(RecyclerBytesStreamOutput out, Utf8Value value, int reserve) {
            if (stringScratch == null || stringScratch.length < reserve) {
                stringScratch = new byte[ArrayUtil.oversize(reserve, Byte.BYTES)];
            }
            final int length = value.copyTo(stringScratch, 0);
            writeBytes(out, stringScratch, 0, length);
            return length;
        }

        /** Marks the current document present and advances {@code count}. */
        final void advancePresent() {
            if (validity != null) {
                validity = FixedBitSet.ensureCapacity(validity, count + 1);
                validity.set(count);
            }
            count++;
        }

        /** Marks {@code n} consecutive rows present; grows and fills the validity bitset once, if one exists. */
        final void bulkAdvancePresent(int n) {
            if (validity != null) {
                validity = FixedBitSet.ensureCapacity(validity, count + n);
                validity.set(count, count + n);
            }
            count += n;
        }

        @Override
        public final int lastPresentRow() {
            if (count == 0) {
                return -1;
            }
            return validity == null ? count - 1 : validity.prevSetBit(count - 1);
        }

        /** Clears the validity bits of the rows from {@code rows} on, which later writes expect to be clear. */
        final void clearValidity(int rows) {
            if (validity != null) {
                validity.clear(rows, count);
            }
        }

        final boolean isAbsentAt(int d) {
            return validity != null && validity.get(d) == false;
        }

        @Override
        public void addLong(long value) {
            throw unsupported("long");
        }

        @Override
        public void addDouble(double value, byte[] lexicalForm, int off, int len) {
            throw unsupported("double");
        }

        @Override
        public void addBoolean(boolean value) {
            throw unsupported("boolean");
        }

        @Override
        public void addBytes(byte kind, byte[] bytes, int offset, int length) {
            throw unsupported("bytes");
        }

        @Override
        public void addString(Utf8Value value) {
            throw unsupported("string");
        }

        @Override
        public void addNull() {
            throw unsupported("null");
        }

        @Override
        public void discard() {}

        private AssertionError unsupported(String type) {
            return new AssertionError("column kind " + EscfColumnKind.name(kind()) + " cannot accept a " + type + " value");
        }
    }

    /**
     * LONG / DOUBLE: 8-byte slots (LE), one per document; absent slots are written as zero. A DOUBLE column keeps
     * the stored spellings of its values in a {@link VarBuilder} sidecar that is created on the first spelling and
     * kept in lockstep (one row per document, zero-length where there is none) from then on.
     */
    private static final class FixedNumericBuilder extends BaseBuilder {
        @Override
        public long ramBytesUsed() {
            return allocatedBytes(data) + (lexicalForms == null ? 0 : lexicalForms.ramBytesUsed()) + validityBytes();
        }

        private final byte kind;
        private final Recycler<BytesRef> recycler;
        private RecyclerBytesStreamOutput data;
        /** DOUBLE only; {@code null} while no value has a stored spelling. */
        private VarBuilder lexicalForms;

        FixedNumericBuilder(byte kind, Recycler<BytesRef> recycler) {
            this.kind = kind;
            this.recycler = recycler;
            this.data = newStream(recycler);
        }

        @Override
        public byte kind() {
            return kind;
        }

        @Override
        public void addLong(long value) {
            writeLongLE(data, value);
            advancePresent();
        }

        @Override
        public void addDouble(double value, byte[] lexicalForm, int off, int len) {
            writeLongLE(data, Double.doubleToRawLongBits(value));
            if (lexicalForm != null) {
                lexicalForms().addBytes(EscfColumnKind.STRING, lexicalForm, off, len);
            } else if (lexicalForms != null) {
                // Add empty to indicate the lack of spelling in a particular row
                lexicalForms.addEmpty();
            }
            advancePresent();
        }

        @Override
        public void addAbsent() {
            writeLongLE(data, 0L);
            if (lexicalForms != null) {
                // Add empty to indicate the lack of spelling in a missing row
                lexicalForms.addEmpty();
            }
            advanceAbsent();
        }

        @Override
        public void addAbsents(int n) {
            // Write n * 8 zero bytes in one shot, avoiding per-row stream-call overhead.
            int remaining = n * Long.BYTES;
            while (remaining > 0) {
                int chunk = Math.min(remaining, ZERO_BYTES.length);
                writeBytes(data, ZERO_BYTES, 0, chunk);
                remaining -= chunk;
            }
            if (lexicalForms != null) {
                // Add empty to indicate the lack of spelling in absent rows
                lexicalForms.addEmpties(n);
            }
            bulkAdvanceAbsent(n);
        }

        /** The spellings sidecar, created on first use with an empty entry for every row written so far. */
        private VarBuilder lexicalForms() {
            if (lexicalForms == null) {
                assert kind == EscfColumnKind.DOUBLE : "only doubles carry a lexical form";
                lexicalForms = new VarBuilder(EscfColumnKind.STRING, recycler);
                lexicalForms.addEmpties(count);
            }
            return lexicalForms;
        }

        @Override
        public void repeatLastRow(int additionalCopies) {
            data.repeatLastBytes(Long.BYTES, additionalCopies);
            if (lexicalForms != null) {
                // One sidecar row per value: the copies need its spelling, or its empty entry, too.
                lexicalForms.repeatLastRow(additionalCopies);
            }
            bulkAdvancePresent(additionalCopies);
        }

        @Override
        public void truncate(int rows) {
            assert rows <= count : "cannot truncate " + count + " rows to " + rows;
            if (rows < count) {
                clearValidity(rows);
                count = rows;
            }
            data.seek((long) rows * Long.BYTES);
            if (lexicalForms != null) {
                lexicalForms.truncate(rows);
                if (lexicalForms.dataLen == 0) {
                    // A stored spelling is never empty, so the sidecar holds none: it was created by a dropped row.
                    lexicalForms.discard();
                    lexicalForms = null;
                }
            }
        }

        @Override
        public UnionBuilder promote(Recycler<BytesRef> recycler) {
            if (lexicalForms != null) {
                // If there were lexical forms, promote with them
                return promoteWithLexicalForms(recycler);
            }
            byte present = kind == EscfColumnKind.LONG ? SourceValueType.LONG : SourceValueType.DOUBLE;
            byte[] typeVec = new byte[count];
            int[] offsets = new int[count + 1];
            for (int i = 0; i < count; i++) {
                typeVec[i] = isAbsentAt(i) ? SourceValueType.ABSENT : present;
                offsets[i] = i * 8;
            }
            offsets[count] = count * 8;
            // Adopts the positional data buffer verbatim; null out to prevent double-close via discard().
            RecyclerBytesStreamOutput adopted = data;
            data = null;
            return new UnionBuilder(adopted, typeVec, offsets, count * 8, count, validity);
        }

        /**
         * Rows with a stored spelling become variable-length {@code DOUBLE_TEXT} slots, so the positional buffer
         * cannot be adopted; every row is copied into a fresh union instead.
         */
        private UnionBuilder promoteWithLexicalForms(Recycler<BytesRef> recycler) {
            UnionBuilder union = new UnionBuilder(recycler);
            BytesReference values = data.bytes();
            BytesReference text = lexicalForms.data.bytes();
            for (int i = 0; i < count; i++) {
                if (isAbsentAt(i)) {
                    union.addAbsent();
                    continue;
                }
                int textLen = lexicalForms.length(i);
                // If there is a lexical form stored, store it as a DOUBLE_TEXT
                // Then store both the value (8 bytes) and the text so that independent readers can
                // read without parsing
                union.beginInlineSlot(textLen == 0 ? SourceValueType.DOUBLE : SourceValueType.DOUBLE_TEXT);
                union.slotSlice(values, i * 8, 8);
                if (textLen > 0) {
                    union.slotSlice(text, lexicalForms.offsets[i], textLen);
                }
                union.endInlineSlot();
            }
            discard();
            data = null;
            lexicalForms = null;
            return union;
        }

        @Override
        public ArrayBuilder promoteToArray(boolean splitValidity, Recycler<BytesRef> recycler) {
            // Only the MERGE policies promote a scalar column to an array, and spellings are only recorded under SPLIT (the
            // encoder and the scatterer); a merging builder therefore never has a sidecar to carry over.
            assert lexicalForms == null : "a column with stored spellings is never promoted to an array";
            int[] rowOffsets = new int[Math.max(16, count + 1)];
            if (validity == null) {
                // Dense: positional == element-packed. Adopt the data buffer; null out to prevent double-close via discard().
                int[] childOffsets = new int[Math.max(16, count + 2)];
                for (int i = 0; i < count; i++) {
                    rowOffsets[i] = i;
                }
                RecyclerBytesStreamOutput adopted = data;
                data = null;
                return new ArrayBuilder(kind, adopted, childOffsets, rowOffsets, count, count * 8, count, null, splitValidity, recycler);
            }
            // Sparse: compact present slots into a fresh element-packed stream (the [swap]).
            BytesReference positional = data.bytes();
            RecyclerBytesStreamOutput childData = newStream(recycler);
            int[] childOffsets = new int[Math.max(16, count + 2)];
            int elemCount = 0;
            int childDataLen = 0;
            try {
                for (int r = 0; r < count; r++) {
                    rowOffsets[r] = elemCount;
                    if (validity.get(r)) {
                        childOffsets[elemCount] = childDataLen;
                        positional.slice(r * 8, 8).writeTo(childData);
                        childDataLen += 8;
                        elemCount++;
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            data.close();
            data = null; // handed off to the fresh childData above; null out so discard() does not double-close.
            return new ArrayBuilder(
                kind,
                childData,
                childOffsets,
                rowOffsets,
                elemCount,
                childDataLen,
                count,
                validity,
                splitValidity,
                recycler
            );
        }

        @Override
        public EscfColumnData finish(int docCount) {
            assert count == docCount : "builder count " + count + " != docCount " + docCount;
            if (lexicalForms != null) {
                return EscfColumnData.ofDouble(docCount, validity, data.moveToBytesReference(), lexicalForms.finish(docCount));
            }
            return EscfColumnData.ofFixed64(kind, docCount, validity, data.moveToBytesReference());
        }

        @Override
        public void discard() {
            if (data != null) data.close();
            if (lexicalForms != null) lexicalForms.discard();
        }
    }

    /** BOOL: a value bitset (bit set = true). */
    private static final class BoolBuilder extends BaseBuilder {
        @Override
        public long ramBytesUsed() {
            return (values == null ? 0 : values.ramBytesUsed()) + validityBytes();
        }

        /**
         * Value bitset (bit set = {@code true}), or {@code null} while every value so far is {@code false}.
         * <p>
         * It is grown only far enough to hold its last {@code true} (and never below 64 bits), so unlike the
         * validity bitset it does <b>not</b> cover {@code [0, count)}: a column whose trues all fall early is
         * routinely longer than its own bitset. That keeps an all-false column free, at the cost of making
         * every read of this field bounds-sensitive. Read it through {@link #valueAt} rather than directly;
         * {@code values.get(row)} throws once {@code row} passes the end. Readers downstream of
         * {@link #finish} have the same obligation &mdash; see {@link EscfColumn#windowBitSet} and
         * {@link EscfBatchCodec#bitsetToRef}, which both pad the tail with zeroes.
         */
        private FixedBitSet values;

        @Override
        public byte kind() {
            return EscfColumnKind.BOOL;
        }

        /** The value at {@code row}, reading the tail past the end of the bitset as {@code false}. */
        private boolean valueAt(int row) {
            assert row >= 0 && row < count : "row " + row + " out of bounds for " + count + " rows";
            return values != null && row < values.length() && values.get(row);
        }

        @Override
        public void addBoolean(boolean value) {
            if (value) {
                values = values == null ? new FixedBitSet(Math.max(64, count + 1)) : FixedBitSet.ensureCapacity(values, count + 1);
                values.set(count);
            }
            advancePresent();
        }

        @Override
        public void addAbsent() {
            advanceAbsent();
        }

        @Override
        public void addAbsents(int n) {
            bulkAdvanceAbsent(n);
        }

        @Override
        public void repeatLastRow(int additionalCopies) {
            // A last value of false needs no bits set at all.
            if (valueAt(count - 1)) {
                values = FixedBitSet.ensureCapacity(values, count + additionalCopies);
                values.set(count, count + additionalCopies);
            }
            bulkAdvancePresent(additionalCopies);
        }

        @Override
        public void truncate(int rows) {
            assert rows <= count : "cannot truncate " + count + " rows to " + rows;
            if (rows < count) {
                if (values != null && rows < values.length()) {
                    values.clear(rows, Math.min(count, values.length()));
                }
                clearValidity(rows);
                count = rows;
            }
        }

        @Override
        public UnionBuilder promote(Recycler<BytesRef> recycler) {
            byte[] typeVec = new byte[count];
            for (int i = 0; i < count; i++) {
                if (isAbsentAt(i)) {
                    typeVec[i] = SourceValueType.ABSENT;
                } else {
                    typeVec[i] = valueAt(i) ? SourceValueType.TRUE : SourceValueType.FALSE;
                }
            }
            return new UnionBuilder(newStream(recycler), typeVec, new int[count + 1], 0, count, validity);
        }

        @Override
        public ArrayBuilder promoteToArray(boolean splitValidity, Recycler<BytesRef> recycler) {
            ArrayBuilder array = new ArrayBuilder(EscfColumnKind.BOOL, splitValidity, recycler);
            // A missing row takes no element, so a value's bit can move when the column is sparse.
            for (int row = 0; row < count; row++) {
                if (isAbsentAt(row)) {
                    array.addAbsent();
                } else {
                    array.startRow();
                    array.appendBoolean(valueAt(row));
                }
            }
            return array;
        }

        @Override
        public EscfColumnData finish(int docCount) {
            assert count == docCount : "builder count " + count + " != docCount " + docCount;
            return EscfColumnData.ofBool(docCount, validity, values);
        }
    }

    /** STRING / BINARY: raw bytes plus an offset vector. */
    private static final class VarBuilder extends BaseBuilder {
        @Override
        public long ramBytesUsed() {
            return allocatedBytes(data) + arrayBytes(offsets) + validityBytes() + stringScratchBytes();
        }

        private final byte kind;
        private RecyclerBytesStreamOutput data;
        private int[] offsets = new int[16];
        private int dataLen;

        VarBuilder(byte kind, Recycler<BytesRef> recycler) {
            this.kind = kind;
            this.data = newStream(recycler);
        }

        @Override
        public byte kind() {
            return kind;
        }

        @Override
        public void addBytes(byte kind, byte[] bytes, int offset, int length) {
            assert kind == this.kind : "VarBuilder of " + EscfColumnKind.name(this.kind) + " given " + EscfColumnKind.name(kind);
            recordOffset();
            writeBytes(data, bytes, offset, length);
            dataLen += length;
            advancePresent();
        }

        @Override
        public void addString(Utf8Value value) {
            assert kind == EscfColumnKind.STRING : "VarBuilder of " + EscfColumnKind.name(kind) + " given STRING";
            recordOffset();
            dataLen += writeString(data, value);
            advancePresent();
        }

        void addStreamed(CheckedConsumer<StreamOutput, IOException> writer) throws IOException {
            recordOffset();
            final long start = data.position();
            writer.accept(data);
            dataLen += Math.toIntExact(data.position() - start);
            advancePresent();
        }

        @Override
        public void addAbsent() {
            recordOffset();
            advanceAbsent();
        }

        @Override
        public void addAbsents(int n) {
            // VarBuilder writes no bytes for absent rows; bulk-fill the offset slots and advance.
            offsets = ensureIntCapacity(offsets, count + n);
            Arrays.fill(offsets, count, count + n, dataLen);
            bulkAdvanceAbsent(n);
        }

        @Override
        public void repeatLastRow(int additionalCopies) {
            int blockBytes = dataLen - offsets[count - 1];
            offsets = ensureIntCapacity(offsets, count + additionalCopies);
            repeatIntBlock(offsets, count - 1, additionalCopies, blockBytes);
            data.repeatLastBytes(blockBytes, additionalCopies);
            dataLen += blockBytes * additionalCopies;
            bulkAdvancePresent(additionalCopies);
        }

        @Override
        public void truncate(int rows) {
            assert rows <= count : "cannot truncate " + count + " rows to " + rows;
            if (rows < count) {
                dataLen = offsets[rows];
                clearValidity(rows);
                count = rows;
            }
            data.seek(dataLen);
        }

        /** Records a present, zero-length row. Used for the spellings sidecar of a value that has none. */
        void addEmpty() {
            recordOffset();
            advancePresent();
        }

        /** Records {@code n} present, zero-length rows. */
        void addEmpties(int n) {
            offsets = ensureIntCapacity(offsets, count + n);
            Arrays.fill(offsets, count, count + n, dataLen);
            bulkAdvancePresent(n);
        }

        /** The byte length of row {@code row}, valid before {@link #finish}. */
        int length(int row) {
            // if there is a next row, take its offset; else take the last byte position.
            int end = row + 1 < count ? offsets[row + 1] : dataLen;
            return end - offsets[row];
        }

        private void recordOffset() {
            offsets = ensureIntCapacity(offsets, count + 1);
            offsets[count] = dataLen;
        }

        @Override
        public UnionBuilder promote(Recycler<BytesRef> recycler) {
            byte present = kind == EscfColumnKind.STRING ? SourceValueType.STRING : SourceValueType.BINARY;
            byte[] typeVec = new byte[count];
            for (int i = 0; i < count; i++) {
                typeVec[i] = isAbsentAt(i) ? SourceValueType.ABSENT : present;
            }
            offsets = ensureIntCapacity(offsets, count + 1);
            offsets[count] = dataLen;
            // Adopts both the data buffer and the offset array; null out to prevent double-close via discard().
            RecyclerBytesStreamOutput adopted = data;
            data = null;
            return new UnionBuilder(adopted, typeVec, offsets, dataLen, count, validity);
        }

        @Override
        public ArrayBuilder promoteToArray(boolean splitValidity, Recycler<BytesRef> recycler) {
            // The data buffer already holds only present bytes (absent rows wrote none), so it is adopted
            // as-is in both dense and sparse cases; only the per-element offsets and row offsets differ.
            offsets = ensureIntCapacity(offsets, count + 1);
            offsets[count] = dataLen;
            int[] rowOffsets = new int[Math.max(16, count + 1)];
            // Adopts data; null out to prevent double-close via discard().
            RecyclerBytesStreamOutput adopted = data;
            data = null;
            if (validity == null) {
                // Dense: one element per row. Reuse the per-doc offsets as the per-element child offsets.
                for (int i = 0; i < count; i++) {
                    rowOffsets[i] = i;
                }
                return new ArrayBuilder(kind, adopted, offsets, rowOffsets, count, dataLen, count, null, splitValidity, recycler);
            }
            int[] childOffsets = new int[Math.max(16, count + 2)];
            int elemCount = 0;
            for (int r = 0; r < count; r++) {
                rowOffsets[r] = elemCount;
                if (validity.get(r)) {
                    childOffsets[elemCount] = offsets[r];
                    elemCount++;
                }
            }
            childOffsets[elemCount] = dataLen;
            return new ArrayBuilder(kind, adopted, childOffsets, rowOffsets, elemCount, dataLen, count, validity, splitValidity, recycler);
        }

        @Override
        public EscfColumnData finish(int docCount) {
            assert count == docCount : "builder count " + count + " != docCount " + docCount;
            offsets = ensureIntCapacity(offsets, count + 1);
            offsets[count] = dataLen;
            return EscfColumnData.ofVarWidth(kind, docCount, validity, Arrays.copyOf(offsets, docCount + 1), data.moveToBytesReference());
        }

        @Override
        public void discard() {
            if (data != null) data.close();
        }
    }

    /**
     * ARRAY: per-row element-range offsets over a dense element-packed child. Under SPLIT and MERGE_PRESERVE_ABSENTS a
     * validity bitset distinguishes a present empty array from absent; under MERGE an absent row is an empty range.
     */
    private static final class ArrayBuilder extends BaseBuilder {
        @Override
        public long ramBytesUsed() {
            long buffers = (consumed ? 0 : allocatedBytes(childData)) + arrayBytes(childOffsets) + arrayBytes(rowOffsets);
            long booleans = childBooleans == null ? 0 : childBooleans.ramBytesUsed();
            return buffers + booleans + validityBytes() + stringScratchBytes() + (childLexicalForms == null
                ? 0
                : childLexicalForms.ramBytesUsed());
        }

        private byte childKind;
        /** Whether to emit the validity bitset (SPLIT and MERGE_PRESERVE_ABSENTS: distinguishes {@code []} from absent). */
        private final boolean splitValidity;
        private final Recycler<BytesRef> recycler;
        private final RecyclerBytesStreamOutput childData;
        private int[] childOffsets;
        private int[] rowOffsets;
        private int elemCount;
        private int childDataLen;
        private boolean sealed;
        /** Set once {@code childData} has been closed by a rewrite/replay; makes {@link #discard()} idempotent. */
        private boolean consumed;
        /**
         * DOUBLE child only: the elements' stored spellings, one row per element (zero-length where there is none),
         * created on the first spelling; {@code null} while no element has one.
         */
        private VarBuilder childLexicalForms;
        /** BOOL child only. Each position in this bitset is an element, not a row. */
        private BoolBuilder childBooleans;

        ArrayBuilder(byte childKind, boolean splitValidity, Recycler<BytesRef> recycler) {
            this.childKind = childKind;
            this.splitValidity = splitValidity;
            this.recycler = recycler;
            this.childData = newStream(recycler);
            this.childOffsets = new int[16];
            this.rowOffsets = new int[16];
        }

        /** Adoption constructor for {@link TypedBuilder#promoteToArray} (MERGE policies only); takes ownership of {@code childData}. */
        ArrayBuilder(
            byte childKind,
            RecyclerBytesStreamOutput childData,
            int[] childOffsets,
            int[] rowOffsets,
            int elemCount,
            int childDataLen,
            int rows,
            FixedBitSet validity,
            boolean splitValidity,
            Recycler<BytesRef> recycler
        ) {
            this.childKind = childKind;
            this.splitValidity = splitValidity;
            this.recycler = recycler;
            this.childData = childData;
            this.childOffsets = childOffsets;
            this.rowOffsets = rowOffsets;
            this.elemCount = elemCount;
            this.childDataLen = childDataLen;
            this.count = rows;
            this.validity = validity;
        }

        @Override
        public byte kind() {
            return EscfColumnKind.ARRAY;
        }

        byte childKind() {
            return childKind;
        }

        @Override
        public void addAbsent() {
            rowOffsets = ensureIntCapacity(rowOffsets, count + 1);
            rowOffsets[count] = elemCount;
            advanceAbsent();
        }

        @Override
        public void addAbsents(int n) {
            rowOffsets = ensureIntCapacity(rowOffsets, count + n);
            Arrays.fill(rowOffsets, count, count + n, elemCount);
            bulkAdvanceAbsent(n);
        }

        @Override
        public void repeatLastRow(int additionalCopies) {
            assert sealed == false : "repeatLastRow would invalidate the sealed row and child fences";
            // Only the OTLP builder repeats rows, and its batches carry no spellings; a sidecar would have to be replicated too.
            assert childLexicalForms == null : "a repeated array row cannot carry spellings yet";
            final int firstElem = rowOffsets[count - 1];
            final int blockElems = elemCount - firstElem;
            rowOffsets = ensureIntCapacity(rowOffsets, count + additionalCopies);
            repeatIntBlock(rowOffsets, count - 1, additionalCopies, blockElems);
            if (blockElems > 0 && childKind == EscfColumnKind.BOOL) {
                // The source range extends into the copies, so it repeats the original run.
                for (int i = 0; i < blockElems * additionalCopies; i++) {
                    childBooleans.addBoolean(childBooleans.valueAt(firstElem + i));
                }
                elemCount += blockElems * additionalCopies;
            } else if (blockElems > 0) {
                final int blockBytes;
                final int width = fixedWidth(childKind);
                if (width > 0) {
                    // A fixed child keeps element e at byte e * width and never consults childOffsets, so only the
                    // payload has to be replicated.
                    blockBytes = blockElems * width;
                } else {
                    blockBytes = childDataLen - childOffsets[firstElem];
                    childOffsets = ensureIntCapacity(childOffsets, elemCount + blockElems * additionalCopies);
                    repeatIntBlock(childOffsets, firstElem, blockElems, additionalCopies, blockBytes);
                }
                childData.repeatLastBytes(blockBytes, additionalCopies);
                childDataLen += blockBytes * additionalCopies;
                elemCount += blockElems * additionalCopies;
            }
            bulkAdvancePresent(additionalCopies);
        }

        @Override
        public void truncate(int rows) {
            assert sealed == false : "truncate would invalidate the sealed row and child fences";
            assert rows <= count : "cannot truncate " + count + " rows to " + rows;
            if (rows < count) {
                final int firstElem = rowOffsets[rows];
                if (elemCount > firstElem) {
                    if (childKind == EscfColumnKind.BOOL) {
                        childBooleans.truncate(firstElem);
                    } else {
                        childDataLen = childKind == EscfColumnKind.FLOAT ? firstElem * Float.BYTES : childOffsets[firstElem];
                    }
                    elemCount = firstElem;
                    truncateLexicalForms(firstElem);
                }
                clearValidity(rows);
                count = rows;
            }
            childData.seek(childDataLen);
        }

        /** Begins a new present row; the caller then appends zero or more elements. */
        void startRow() {
            rowOffsets = ensureIntCapacity(rowOffsets, count + 1);
            rowOffsets[count] = elemCount;
            advancePresent();
        }

        void appendBoolean(boolean value) {
            resolveKind(EscfColumnKind.BOOL);
            if (childBooleans == null) {
                childBooleans = new BoolBuilder();
            }
            childBooleans.addBoolean(value);
            elemCount++;
        }

        void writeBooleanTags(UnionBuilder union, int from, int to) {
            for (int e = from; e < to; e++) {
                union.slotByte(childBooleans.valueAt(e) ? SourceValueType.TRUE : SourceValueType.FALSE);
            }
        }

        void appendLong(long value) {
            resolveKind(EscfColumnKind.LONG);
            recordElemOffset();
            writeLongLE(childData, value);
            childDataLen += Long.BYTES;
            elemCount++;
        }

        void appendDouble(double value, byte[] lexicalForm, int off, int len) {
            resolveKind(EscfColumnKind.DOUBLE);
            recordElemOffset();
            writeLongLE(childData, Double.doubleToRawLongBits(value));
            childDataLen += Long.BYTES;
            recordLexicalForm(lexicalForm, off, len);
            elemCount++;
        }

        void appendBytes(byte elemKind, byte[] bytes, int offset, int length) {
            resolveKind(elemKind);
            recordElemOffset();
            writeBytes(childData, bytes, offset, length);
            childDataLen += length;
            elemCount++;
        }

        void appendString(Utf8Value value) {
            resolveKind(EscfColumnKind.STRING);
            recordElemOffset();
            childDataLen += writeString(childData, value);
            elemCount++;
        }

        /**
         * Appends an 8-byte element from its raw bit pattern; avoids a bits→double→bits round trip. A DOUBLE element comes with
         * its stored spelling, or {@code null} when it has none.
         */
        void appendFixedBits(byte elemKind, long bits, byte[] lexicalForm, int off, int len) {
            resolveKind(elemKind);
            recordElemOffset();
            writeLongLE(childData, bits);
            childDataLen += Long.BYTES;
            recordLexicalForm(lexicalForm, off, len);
            elemCount++;
        }

        /** Appends a 4-byte element from its raw float bits. */
        void appendFloatBits(int bits) {
            resolveKind(EscfColumnKind.FLOAT);
            // no element offset: a fixed-width child never reads them (see repeatLastRow and finish)
            writeIntLE(childData, bits);
            childDataLen += Float.BYTES;
            elemCount++;
        }

        /**
         * Appends the 4-byte elements whose raw little-endian float bits are {@code bytes[offset, offset + length)}, in one
         * copy. {@code length} must be a multiple of 4.
         */
        void appendFloatBytes(byte[] bytes, int offset, int length) {
            assert length % Float.BYTES == 0 : "float element bytes " + length + " are not a multiple of 4";
            resolveKind(EscfColumnKind.FLOAT);
            // no element offsets: a fixed-width child never reads them (see repeatLastRow and finish)
            writeBytes(childData, bytes, offset, length);
            childDataLen += length;
            elemCount += length / Float.BYTES;
        }

        /** Keeps the spellings sidecar in lockstep with the elements once any element has a spelling. */
        private void recordLexicalForm(byte[] lexicalForm, int off, int len) {
            if (lexicalForm != null) {
                assert childKind == EscfColumnKind.DOUBLE : "only doubles carry a lexical form";
                if (childLexicalForms == null) {
                    childLexicalForms = new VarBuilder(EscfColumnKind.STRING, recycler);
                    childLexicalForms.addEmpties(elemCount);
                }
                childLexicalForms.addBytes(EscfColumnKind.STRING, lexicalForm, off, len);
            } else if (childLexicalForms != null) {
                childLexicalForms.addEmpty();
            }
        }

        /** Drops the spellings of the elements from {@code elemCount} on, and the sidecar itself once it holds none. */
        private void truncateLexicalForms(int elemCount) {
            if (childLexicalForms != null) {
                childLexicalForms.truncate(elemCount);
                if (childLexicalForms.dataLen == 0) {
                    // A stored spelling is never empty, so the sidecar holds none: it was created by a dropped row.
                    childLexicalForms.discard();
                    childLexicalForms = null;
                }
            }
        }

        /** The byte length of element {@code e}'s stored spelling, 0 when it has none. */
        int lexicalFormLength(int e) {
            return childLexicalForms == null ? 0 : childLexicalForms.length(e);
        }

        /** Whether any element in {@code [from, to)} has a stored spelling. */
        boolean anyLexicalForm(int from, int to) {
            if (childLexicalForms == null) {
                return false;
            }
            for (int e = from; e < to; e++) {
                if (childLexicalForms.length(e) > 0) {
                    return true;
                }
            }
            return false;
        }

        /** Closes the child buffers after a rewrite or replay copied them out. */
        void release() {
            childData.close();
            if (childLexicalForms != null) {
                childLexicalForms.discard();
                childLexicalForms = null;
            }
            consumed = true;
        }

        private void resolveKind(byte k) {
            if (childKind == UNSET_ARRAY_KIND) {
                childKind = k;
            } else {
                assert childKind == k : "array child kind " + EscfColumnKind.name(childKind) + " vs element " + EscfColumnKind.name(k);
            }
        }

        private void recordElemOffset() {
            childOffsets = ensureIntCapacity(childOffsets, elemCount + 1);
            childOffsets[elemCount] = childDataLen;
        }

        /** Whether row {@code r} (element range {@code [from, to)}) is absent. */
        boolean isAbsentRow(int r, int from, int to) {
            if (validity != null) {
                return validity.get(r) == false;
            }
            // No validity materialised: a builder that keeps absents never has absents here (empty ranges are empty
            // arrays); MERGE represents an absent row as an empty range.
            return splitValidity == false && from == to;
        }

        /** Seals the row-offset and child-offset fences up to the current position (idempotent). */
        void seal() {
            if (sealed) {
                return;
            }
            rowOffsets = ensureIntCapacity(rowOffsets, count + 1);
            rowOffsets[count] = elemCount;
            if (childKind != EscfColumnKind.BOOL) {
                childOffsets = ensureIntCapacity(childOffsets, elemCount + 1);
                childOffsets[elemCount] = childDataLen;
            }
            sealed = true;
        }

        @Override
        public UnionBuilder promote(Recycler<BytesRef> recycler) {
            throw new AssertionError("ArrayBuilder is rewritten to a union via rewriteArrayToUnion, not promote()");
        }

        @Override
        public EscfColumnData finish(int docCount) {
            assert count == docCount : "builder count " + count + " != docCount " + docCount;
            assert childKind != UNSET_ARRAY_KIND : "unresolved array child kind should be rewritten to a union before finish";
            seal();
            final EscfColumnData child;
            if (childKind == EscfColumnKind.BOOL) {
                release();
                child = childBooleans == null ? EscfColumnData.ofBool(0, null, null) : childBooleans.finish(elemCount);
            } else if (childKind == EscfColumnKind.DOUBLE && childLexicalForms != null) {
                child = EscfColumnData.ofDouble(elemCount, null, childData.moveToBytesReference(), childLexicalForms.finish(elemCount));
            } else if (childKind == EscfColumnKind.LONG || childKind == EscfColumnKind.DOUBLE) {
                child = EscfColumnData.ofFixed64(childKind, elemCount, null, childData.moveToBytesReference());
            } else if (childKind == EscfColumnKind.FLOAT) {
                child = EscfColumnData.ofFloat(elemCount, null, childData.moveToBytesReference());
            } else {
                child = EscfColumnData.ofVarWidth(
                    childKind,
                    elemCount,
                    null,
                    Arrays.copyOf(childOffsets, elemCount + 1),
                    childData.moveToBytesReference()
                );
            }
            FixedBitSet arrayValidity = splitValidity ? validity : null;
            return EscfColumnData.ofArray(docCount, arrayValidity, Arrays.copyOf(rowOffsets, docCount + 1), child);
        }

        @Override
        public void discard() {
            if (consumed == false) {
                release();
            }
        }
    }

    /** UNION: a per-document {@link SourceValueType} vector, an offset vector, and a dense value buffer. */
    private static final class UnionBuilder extends BaseBuilder {
        @Override
        public long ramBytesUsed() {
            return allocatedBytes(data) + arrayBytes(offsets) + (typeVec == null ? 0 : RamUsageEstimator.sizeOf(typeVec)) + validityBytes()
                + stringScratchBytes();
        }

        private final RecyclerBytesStreamOutput data;
        private int[] offsets;
        private byte[] typeVec;
        private int dataLen;

        UnionBuilder(Recycler<BytesRef> recycler) {
            this.data = newStream(recycler);
            this.offsets = new int[16];
            this.typeVec = new byte[16];
        }

        UnionBuilder(RecyclerBytesStreamOutput data, byte[] typeVec, int[] offsets, int dataLen, int count, FixedBitSet validity) {
            this.data = data;
            this.typeVec = typeVec;
            this.offsets = offsets;
            this.dataLen = dataLen;
            this.count = count;
            this.validity = validity;
        }

        @Override
        public byte kind() {
            return EscfColumnKind.UNION;
        }

        @Override
        public void addLong(long value) {
            prep(SourceValueType.LONG);
            writeLongLE(data, value);
            dataLen += 8;
            advancePresent();
        }

        @Override
        public void addDouble(double value, byte[] lexicalForm, int off, int len) {
            prep(lexicalForm == null ? SourceValueType.DOUBLE : SourceValueType.DOUBLE_TEXT);
            writeLongLE(data, Double.doubleToRawLongBits(value));
            dataLen += 8;
            if (lexicalForm != null) {
                writeBytes(data, lexicalForm, off, len);
                dataLen += len;
            }
            advancePresent();
        }

        @Override
        public void addBoolean(boolean value) {
            prep(value ? SourceValueType.TRUE : SourceValueType.FALSE);
            advancePresent();
        }

        @Override
        public void addBytes(byte kind, byte[] bytes, int offset, int length) {
            prep(kind == EscfColumnKind.BINARY ? SourceValueType.BINARY : SourceValueType.STRING);
            writeBytes(data, bytes, offset, length);
            dataLen += length;
            advancePresent();
        }

        @Override
        public void addString(Utf8Value value) {
            prep(SourceValueType.STRING);
            dataLen += writeString(data, value);
            advancePresent();
        }

        void addInlineArray(byte arrayType, byte[] packed) {
            addInlineArray(arrayType, packed, packed.length);
        }

        /** Adds the inline array {@code packed[0, length)}. */
        void addInlineArray(byte arrayType, byte[] packed, int length) {
            prep(arrayType);
            writeBytes(data, packed, 0, length);
            dataLen += length;
            advancePresent();
        }

        // Streaming inline-slot API: begin a slot, write its payload via slotX, then close it. Avoids an
        // intermediate byte[] when rewriting a columnar array or building a heterogeneous UNION_ARRAY row.
        void beginInlineSlot(byte arrayType) {
            prep(arrayType);
        }

        void slotByte(byte b) {
            writeByte(data, b);
            dataLen += 1;
        }

        void slotIntLE(int v) {
            writeIntLE(data, v);
            dataLen += 4;
        }

        void slotLongLE(long v) {
            writeLongLE(data, v);
            dataLen += 8;
        }

        void slotBytes(byte[] bytes, int offset, int length) {
            writeBytes(data, bytes, offset, length);
            dataLen += length;
        }

        void slotSlice(BytesReference src, int offset, int length) {
            writeSlice(data, src, offset, length);
            dataLen += length;
        }

        void endInlineSlot() {
            advancePresent();
        }

        /** Counterpart to {@link #endInlineSlot()} for absent rows. */
        void endAbsentSlot() {
            advanceAbsent();
        }

        @Override
        public void addNull() {
            prep(SourceValueType.NULL);
            advancePresent();
        }

        @Override
        public void addAbsent() {
            prep(SourceValueType.ABSENT);
            advanceAbsent();
        }

        @Override
        public void addAbsents(int n) {
            offsets = ensureIntCapacity(offsets, count + n);
            typeVec = ensureByteCapacity(typeVec, count + n);
            Arrays.fill(typeVec, count, count + n, SourceValueType.ABSENT);
            Arrays.fill(offsets, count, count + n, dataLen);
            bulkAdvanceAbsent(n);
        }

        @Override
        public void repeatLastRow(int additionalCopies) {
            int blockBytes = dataLen - offsets[count - 1];
            offsets = ensureIntCapacity(offsets, count + additionalCopies);
            typeVec = ensureByteCapacity(typeVec, count + additionalCopies);
            repeatIntBlock(offsets, count - 1, additionalCopies, blockBytes);
            Arrays.fill(typeVec, count, count + additionalCopies, typeVec[count - 1]);
            data.repeatLastBytes(blockBytes, additionalCopies);
            dataLen += blockBytes * additionalCopies;
            bulkAdvancePresent(additionalCopies);
        }

        @Override
        public void truncate(int rows) {
            assert rows <= count : "cannot truncate " + count + " rows to " + rows;
            if (rows < count) {
                dataLen = offsets[rows];
                clearValidity(rows);
                count = rows;
            }
            data.seek(dataLen);
        }

        private void prep(byte type) {
            offsets = ensureIntCapacity(offsets, count + 1);
            typeVec = ensureByteCapacity(typeVec, count + 1);
            typeVec[count] = type;
            offsets[count] = dataLen;
        }

        @Override
        public UnionBuilder promote(Recycler<BytesRef> recycler) {
            throw new AssertionError("a union builder is terminal and is never promoted");
        }

        @Override
        public EscfColumnData finish(int docCount) {
            assert count == docCount : "builder count " + count + " != docCount " + docCount;
            offsets = ensureIntCapacity(offsets, count + 1);
            offsets[count] = dataLen;
            return EscfColumnData.ofUnion(
                docCount,
                validity,
                new BytesRef(Arrays.copyOf(typeVec, docCount)),
                Arrays.copyOf(offsets, docCount + 1),
                data.moveToBytesReference()
            );
        }

        @Override
        public void discard() {
            data.close();
        }
    }

    private static long allocatedBytes(RecyclerBytesStreamOutput out) {
        return out == null ? 0 : out.allocatedBytes();
    }

    private static long arrayBytes(int[] array) {
        return array == null ? 0 : RamUsageEstimator.sizeOf(array);
    }

    private static RecyclerBytesStreamOutput newStream(Recycler<BytesRef> recycler) {
        return new RecyclerBytesStreamOutput(recycler);
    }

    private static void writeLongLE(RecyclerBytesStreamOutput out, long value) {
        try {
            out.writeLongLE(value);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void writeByte(RecyclerBytesStreamOutput out, byte value) {
        out.writeByte(value);
    }

    // TODO: Add first class on RecyclerBytesStreamOutput
    private static void writeIntLE(RecyclerBytesStreamOutput out, int value) {
        out.writeByte((byte) value);
        out.writeByte((byte) (value >>> 8));
        out.writeByte((byte) (value >>> 16));
        out.writeByte((byte) (value >>> 24));
    }

    private static void writeBytes(RecyclerBytesStreamOutput out, byte[] bytes, int offset, int length) {
        out.writeBytes(bytes, offset, length);
    }

    private static void writeSlice(RecyclerBytesStreamOutput out, BytesReference src, int offset, int length) {
        try {
            src.slice(offset, length).writeTo(out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     *  Single-entry {@link #repeatIntBlock}, for the per-row vectors: one entry per repeated row.
     *  Microbenchmarking showed that this method is actually faster than the generic {@link #repeatIntBlock} one.
     */
    private static void repeatIntBlock(int[] values, int blockStart, int additionalCopies, int delta) {
        final int value = values[blockStart];
        for (int i = 1; i <= additionalCopies; i++) {
            values[blockStart + i] = value + i * delta;
        }
    }

    /**
     * Appends {@code additionalCopies} more copies of the {@code rows} entries at {@code blockStart} directly behind them,
     * adding {@code delta} per copy so that a monotonically increasing offset vector stays consistent. Used for
     * the per-element child offsets, where one repeated row carries a whole block of entries.
     */
    private static void repeatIntBlock(int[] values, int blockStart, int rows, int additionalCopies, int delta) {
        int dst = blockStart + rows;
        int shift = delta;
        for (int j = 0; j < additionalCopies; j++) {
            for (int i = 0; i < rows; i++) {
                values[dst + i] = values[blockStart + i] + shift;
            }
            dst += rows;
            shift += delta;
        }
    }

    private static int[] ensureIntCapacity(int[] array, int minSize) {
        return array.length >= minSize ? array : Arrays.copyOf(array, ArrayUtil.oversize(minSize, Integer.BYTES));
    }

    private static byte[] ensureByteCapacity(byte[] array, int minSize) {
        return array.length >= minSize ? array : Arrays.copyOf(array, Math.max(minSize, array.length * 2));
    }
}
