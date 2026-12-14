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
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.simdjson.Utf8Value;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentString;

import java.io.IOException;
import java.util.Arrays;

/**
 * Mutable single-row staging buffer for ESCF column-major encoding — the write-side dual of
 * {@link org.elasticsearch.sourcebatch.SourceRow}. Does not implement {@code SourceRow} because
 * there are no finished columns, the buffer is partial and mutable, and it grows the schema as
 * fields are encountered.
 *
 * <p>Usage: call {@link #beginRow()} (or {@link EscfBatchBuilder#beginRow()}), populate fields
 * via {@link #startObject}/{@link #endObject} and the leaf writers, call {@link #finishRow()},
 * then call {@link EscfBatchBuilder#commit} to drain into column builders.
 */
public final class EscfRowBuffer {

    private static final int INITIAL_CAPACITY = 16;
    private static final int INITIAL_PARENT_STACK_DEPTH = 8;

    /** The {@code scratchNumeric} of an array staged with {@link #floatArrayField}; arrays use no numeric value otherwise. */
    private static final long FLOAT_ARRAY = 1;

    /**
     * The {@link #scratchType} of a string array staged as its elements, a {@code Utf8Value[]}; see {@link #utf8StringArrayField}.
     * Only staged, never encoded, so it is outside the {@link SourceValueType} values.
     */
    static final byte UTF8_STRING_ARRAY = 0x40;

    private final SourceSchema schema;

    private byte[] scratchType;
    private long[] scratchNumeric;
    private Object[] scratchVar;
    /** For an array staged with its elements' spellings (see {@link #arrayField(String, byte, byte[], XContentString.UTF8Bytes[])}). */
    private XContentString.UTF8Bytes[][] scratchLexicalForms;
    private FixedBitSet columnsSet;

    private int[] parentStack;
    private int parentDepth;

    /**
     * The schema index each next field is predicted to have: right after the previous one, since rows of the same shape
     * add their fields in the same order. Saves looking the field up by name. Starts from the first leaf and the first
     * non-leaf after the root at every row.
     */
    private int predictedLeaf;
    private int predictedNonLeaf;

    /**
     * Whether {@link #finishRow()} has been called but {@link EscfBatchBuilder#commit} has not.
     * Package-private so {@link EscfBatchBuilder#commit} can reset it after draining.
     */
    boolean rowStarted;

    EscfRowBuffer(SourceSchema schema) {
        this.schema = schema;
        this.scratchType = new byte[INITIAL_CAPACITY];
        this.scratchNumeric = new long[INITIAL_CAPACITY];
        this.scratchVar = new Object[INITIAL_CAPACITY];
        this.scratchLexicalForms = new XContentString.UTF8Bytes[INITIAL_CAPACITY][];
        this.columnsSet = new FixedBitSet(Math.max(INITIAL_CAPACITY, 64));
        this.parentStack = new int[INITIAL_PARENT_STACK_DEPTH];
        // parentStack[0] = 0 (root) is already set by zero-initialization
    }

    /** Resets the buffer for a new row. Must be called before any field writes. */
    public void beginRow() {
        int columnCountBefore = schema.leafCount();
        Arrays.fill(scratchType, 0, Math.min(columnCountBefore, scratchType.length), (byte) 0);
        Arrays.fill(scratchVar, 0, Math.min(columnCountBefore, scratchVar.length), null);
        Arrays.fill(scratchLexicalForms, 0, Math.min(columnCountBefore, scratchLexicalForms.length), null);
        columnsSet.clear();
        parentDepth = 0;
        predictedLeaf = 0;
        predictedNonLeaf = 1;
        rowStarted = false;
    }

    /**
     * Marks the row as fully staged and ready to commit. Must be called after all field writes
     * succeed; if parsing throws before this point, {@link EscfBatchBuilder#commit} will reject
     * the half-populated row rather than draining it silently.
     */
    public void finishRow() {
        rowStarted = true;
    }

    /** Descends into a named nested object, pushing the parent context. Pair with {@link #endObject()}. */
    public void startObject(String name) {
        int nonLeafIdx = schema.appendNonLeaf(name, parentStack[parentDepth], predictedNonLeaf);
        predictedNonLeaf = nonLeafIdx + 1;
        parentDepth++;
        ensureParentStackCapacity();
        parentStack[parentDepth] = nonLeafIdx;
    }

    /** Exits the current nested object, restoring the parent context. */
    public void endObject() {
        assert parentDepth > 0 : "endObject called without matching startObject";
        parentDepth--;
    }

    /** Encodes an empty object as a zero-byte {@code KEY_VALUE} leaf, keeping it distinct from absent. Returns the leaf column index. */
    public int emptyObject(String name) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = SourceValueType.KEY_VALUE;
        scratchVar[colIdx] = BytesRef.EMPTY_BYTES;
        return colIdx;
    }

    /** Stages a long; uses {@code INT} encoding if the value fits in int range. Returns the leaf column index. */
    public int longField(String name, long value) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = (value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) ? SourceValueType.INT : SourceValueType.LONG;
        scratchNumeric[colIdx] = value;
        return colIdx;
    }

    /** Stages a double; uses {@code FLOAT} encoding if it round-trips exactly through float. Returns the leaf column index. */
    public int doubleField(String name, double value) {
        return doubleField(name, value, null);
    }

    /**
     * Stages a double together with {@code lexicalForm}, the client's spelling when it is not the canonical
     * {@code Double.toString} rendering of {@code value}; {@code null} stages a plain double as
     * {@link #doubleField(String, double)} does. Returns the leaf column index.
     */
    public int doubleField(String name, double value, @Nullable XContentString.UTF8Bytes lexicalForm) {
        int colIdx = addLeaf(name);
        float fval = (float) value;
        scratchType[colIdx] = ((double) fval == value) ? SourceValueType.FLOAT : SourceValueType.DOUBLE;
        scratchNumeric[colIdx] = Double.doubleToRawLongBits(value);
        if (lexicalForm != null) {
            // A spelled value stays a DOUBLE so that it lands in a DOUBLE column, where the spellings sidecar lives.
            scratchType[colIdx] = SourceValueType.DOUBLE;
            scratchVar[colIdx] = lexicalForm;
        }
        return colIdx;
    }

    /**
     * Stages a string value, copied into its column on {@link EscfBatchBuilder#commit}, so its bytes must not change before then.
     * Returns the leaf column index.
     */
    int utf8StringField(String name, Utf8Value value) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = SourceValueType.STRING;
        scratchVar[colIdx] = value;
        return colIdx;
    }

    /**
     * Stages a non-empty string array as its elements, each copied into the column on {@link EscfBatchBuilder#commit}, so their
     * bytes must not change before then. Returns the leaf column index.
     */
    int utf8StringArrayField(String name, Utf8Value[] elements) {
        assert elements.length > 0 : "an empty array has no string elements to stage";
        int colIdx = addLeaf(name);
        scratchType[colIdx] = UTF8_STRING_ARRAY;
        scratchVar[colIdx] = elements;
        return colIdx;
    }

    /** Stages a UTF-8 string value. Returns the leaf column index. */
    public int stringField(String name, XContentString.UTF8Bytes value) {
        return stringField(name, value.bytes(), value.offset(), value.length());
    }

    /** Stages a UTF-8 string value from a raw byte slice. Returns the leaf column index. */
    public int stringField(String name, byte[] bytes, int offset, int length) {
        return utf8StringField(name, Utf8Value.of(bytes, offset, length));
    }

    /**
     * Stages a raw binary value. The bytes are copied on {@link EscfBatchBuilder#commit}, so they must not change before.
     * Returns the leaf column index.
     */
    public int binaryField(String name, BytesRef value) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = SourceValueType.BINARY;
        scratchVar[colIdx] = value;
        return colIdx;
    }

    /**
     * Stages a raw binary value that {@code writer} writes into the column on {@link EscfBatchBuilder#commit}, without an
     * intermediate copy. Returns the leaf column index.
     */
    public int binaryField(String name, CheckedConsumer<StreamOutput, IOException> writer) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = SourceValueType.BINARY;
        scratchVar[colIdx] = writer;
        return colIdx;
    }

    /**
     * Encodes a packed KEY_VALUE object. The bytes are copied on commit, so {@code packed} must not change before then.
     */
    public int keyValueField(String name, byte[] packed) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = SourceValueType.KEY_VALUE;
        scratchVar[colIdx] = packed;
        return colIdx;
    }

    /** Stages a boolean value. Returns the leaf column index. */
    public int booleanField(String name, boolean value) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = value ? SourceValueType.TRUE : SourceValueType.FALSE;
        return colIdx;
    }

    /** Stages an explicit null. Returns the leaf column index. */
    public int nullField(String name) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = SourceValueType.NULL;
        return colIdx;
    }

    /**
     * Stages a packed inline array ({@link SourceValueType#FIXED_ARRAY} or
     * {@link SourceValueType#UNION_ARRAY}). Returns the leaf column index.
     */
    public int arrayField(String name, byte arrayType, byte[] packed) {
        return arrayField(name, arrayType, packed, null);
    }

    /**
     * Like {@link #arrayField(String, byte, byte[])}, with the stored spellings of the elements of a fixed array of doubles
     * (see {@link SourceBatchEncodeHelper.PackedArray#lexicalForms()}); {@code null} when no element has one.
     */
    public int arrayField(String name, byte arrayType, byte[] packed, @Nullable XContentString.UTF8Bytes[] lexicalForms) {
        int colIdx = addLeaf(name);
        scratchType[colIdx] = arrayType;
        scratchNumeric[colIdx] = 0;
        scratchVar[colIdx] = packed;
        scratchLexicalForms[colIdx] = lexicalForms;
        return colIdx;
    }

    /**
     * Stages a packed inline array whose number elements were parsed straight to float, which the column builder may keep in
     * a 4-byte {@link EscfColumnKind#FLOAT} child (see {@link EscfColumnBuilder#addFloatArray}). Returns the leaf column index.
     */
    public int floatArrayField(String name, byte arrayType, byte[] packed) {
        int colIdx = arrayField(name, arrayType, packed);
        scratchNumeric[colIdx] = FLOAT_ARRAY;
        return colIdx;
    }

    /** Whether the array staged for {@code col} was staged with {@link #floatArrayField}. */
    boolean isFloatArray(int col) {
        return scratchNumeric[col] == FLOAT_ARRAY;
    }

    byte scratchType(int col) {
        return scratchType[col];
    }

    long scratchNumeric(int col) {
        return scratchNumeric[col];
    }

    Object scratchVar(int col) {
        return scratchVar[col];
    }

    /** The elements' spellings staged with the array for {@code col}, or {@code null}. */
    @Nullable
    XContentString.UTF8Bytes[] scratchLexicalForms(int col) {
        return scratchLexicalForms[col];
    }

    boolean isStarted() {
        return rowStarted;
    }

    private int addLeaf(String name) {
        int colIdx = schema.appendLeaf(name, parentStack[parentDepth], predictedLeaf);
        predictedLeaf = colIdx + 1;
        ensureScratchCapacity(colIdx + 1);
        if (columnsSet.getAndSet(colIdx)) {
            throw duplicateField(name);
        }
        return colIdx;
    }

    private static IllegalArgumentException duplicateField(String name) {
        return new IllegalArgumentException("Duplicate field [" + name + "]");
    }

    private void ensureScratchCapacity(int size) {
        if (size <= scratchType.length) {
            return;
        }
        growScratch(size);
    }

    private void growScratch(int size) {
        int cap = ArrayUtil.oversize(size, Byte.BYTES);
        scratchType = Arrays.copyOf(scratchType, cap);
        scratchNumeric = Arrays.copyOf(scratchNumeric, cap);
        scratchVar = Arrays.copyOf(scratchVar, cap);
        scratchLexicalForms = Arrays.copyOf(scratchLexicalForms, cap);
        columnsSet = FixedBitSet.ensureCapacity(columnsSet, cap);
    }

    private void ensureParentStackCapacity() {
        if (parentDepth < parentStack.length) {
            return;
        }
        parentStack = Arrays.copyOf(parentStack, parentStack.length * 2);
    }
}
