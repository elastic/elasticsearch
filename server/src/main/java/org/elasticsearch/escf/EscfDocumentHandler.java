/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.simdjson.JsonDocumentHandler;
import org.elasticsearch.simdjson.JsonParsingException;
import org.elasticsearch.simdjson.SimdJsonSupport;
import org.elasticsearch.simdjson.Utf8Value;
import org.elasticsearch.sourcebatch.FloatNarrowing;
import org.elasticsearch.sourcebatch.KeyValueWriter;
import org.elasticsearch.sourcebatch.LeafSink;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper.PackedArray;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentString;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Set;

/**
 * Implements {@link JsonDocumentHandler} by delegating to {@link EscfRowBuffer}
 * for column storage and to {@link LeafSink} for routing/extraction callbacks.
 *
 * <p>Array elements are accumulated into {@link EscfArrayAccumulators}. A top-level array of only strings is
 * staged as its elements; other arrays are packed via {@link SourceBatchEncodeHelper}. Nested
 * objects within arrays are serialized through {@link KeyValueWriter}.
 *
 * <p><strong>Not thread-safe.</strong> One instance per document walk.
 */
final class EscfDocumentHandler implements JsonDocumentHandler {

    /**
     * The {@link #elemTypes} of a string element still held as the {@link Utf8Value} given to {@link #rawArrayElemString}; see
     * {@link #materializeRawElements}. Never packed, so it is outside the {@link SourceValueType} values.
     */
    private static final byte RAW_STRING_ELEMENT = 0x40;

    private final EscfRowBuffer row;
    private final EscfBatchBuilder backend;
    private final LeafSink sink;
    private final boolean rawTextMode;
    private final boolean firePathSink;
    /**
     * Where the canonical rendering of a floating-point value is written, to compare it with the value's token.
     * It belongs to the encoder, which hands the same buffer to the handler of every document.
     */
    private final StringBuilder doubleBuffer;

    /** See {@link EscfEncoder#EscfEncoder(org.elasticsearch.common.recycler.Recycler, Set)}. */
    private final Set<String> floatElementPaths;
    /** Whether the arrays at {@link #floatElementPaths} are kept in 4-byte float children, see {@link EscfColumnKind#FLOAT}. */
    private final boolean floatArrayColumns;
    /** The full paths of the objects entered at the row level, innermost last; empty for the root. Only when paths are tracked. */
    private final ArrayList<String> objectPaths = new ArrayList<>();
    /** Whether the top-level array being accumulated is one whose number elements are parsed as floats. */
    private boolean floatElements;

    // ---- Array accumulation state ----
    private final EscfArrayAccumulators arrayAccumulators;
    private EscfArrayAccumulators.Level elemLevel;
    private byte[] elemTypes;
    private long[] elemNumeric;
    private Object[] elemVar;
    private int elemCount;
    private boolean forceUnion;
    private String arrayFieldName;
    /** How many of the accumulated elements are {@link #RAW_STRING_ELEMENT}s, and the sum of their {@link Utf8Value#maxLength}. */
    private int rawElemCount;
    private int rawElemMaxBytes;

    // Stack for nested arrays within arrays
    private int[] nestedElemCounts;
    private boolean[] nestedForceUnion;
    private int[] nestedRawElemCounts;
    private int[] nestedRawElemMaxBytes;
    private int arrayDepth;

    // KV serialization for nested objects within arrays
    private KeyValueWriter kvWriter;
    private int kvDepth;
    private KeyValueWriter[] kvWriterStack;
    private int kvWriterStackDepth;
    private KeyValueWriter[] kvWriters;
    /** True while serializing an inline array field value inside a KEY_VALUE blob. */
    private boolean kvInlineArrayBuild;
    /** {@link #arrayDepth} at which the current {@link #kvInlineArrayBuild} started. */
    private int kvInlineArrayDepth;
    /** Field name for a deferred {@link KeyValueWriter#writeArrayField} call. */
    private String pendingKvArrayFieldName;
    /**
     * Stack for nested inline-array-within-KV states. When a second {@link #writeKvStartArray}
     * fires while {@link #kvInlineArrayBuild} is already true (e.g. a {@code values:[...]} field
     * inside a {@code criteria:[{...}]} element that is itself inside a top-level array), the outer
     * state must be saved so it can be restored after the inner {@link #writeKvEndArray}.
     */
    private String[] kvInlineArrayFieldNameStack;
    private int[] kvInlineArrayDepthStack;
    private int kvInlineArrayStackDepth;

    EscfDocumentHandler(EscfRowBuffer row, EscfBatchBuilder backend, LeafSink sink, boolean rawTextMode, StringBuilder doubleBuffer) {
        this(row, backend, sink, rawTextMode, Set.of(), doubleBuffer);
    }

    EscfDocumentHandler(
        EscfRowBuffer row,
        EscfBatchBuilder backend,
        LeafSink sink,
        boolean rawTextMode,
        Set<String> floatElementPaths,
        StringBuilder doubleBuffer
    ) {
        this(row, backend, sink, rawTextMode, floatElementPaths, false, doubleBuffer, new EscfArrayAccumulators());
    }

    /**
     * @param floatArrayColumns whether the arrays at {@code floatElementPaths} are staged with
     *                          {@link EscfRowBuffer#floatArrayField}, to be kept in 4-byte {@link EscfColumnKind#FLOAT} children
     */
    EscfDocumentHandler(
        EscfRowBuffer row,
        EscfBatchBuilder backend,
        LeafSink sink,
        boolean rawTextMode,
        Set<String> floatElementPaths,
        boolean floatArrayColumns,
        StringBuilder doubleBuffer,
        EscfArrayAccumulators arrayAccumulators
    ) {
        this.row = row;
        this.backend = backend;
        this.sink = sink;
        this.rawTextMode = rawTextMode;
        this.firePathSink = sink != LeafSink.NO_OP;
        this.floatElementPaths = floatElementPaths;
        this.floatArrayColumns = floatArrayColumns;
        this.doubleBuffer = doubleBuffer;
        this.arrayAccumulators = arrayAccumulators;
    }

    /** The full path of {@code fieldName} in the current row-level object, or {@code null} when paths are not tracked. */
    @Nullable
    private String rowLevelPath(String fieldName) {
        if (floatElementPaths.isEmpty()) {
            return null;
        }
        return EscfEncoder.childPath(objectPaths.isEmpty() ? "" : objectPaths.getLast(), fieldName);
    }

    // ---- Object field events ----

    @Override
    public void startObject(String fieldName) {
        if (kvDepth > 0) {
            kvWriter.beginObjectField(fieldName);
            kvDepth++;
            return;
        }
        row.startObject(fieldName);
        if (floatElementPaths.isEmpty() == false) {
            objectPaths.add(rowLevelPath(fieldName));
        }
    }

    @Override
    public void endObject() {
        if (kvDepth > 0) {
            kvWriter.endObjectField();
            kvDepth--;
            return;
        }
        row.endObject();
        if (floatElementPaths.isEmpty() == false) {
            objectPaths.removeLast();
        }
    }

    @Override
    public void emptyObject(String fieldName) {
        if (kvDepth > 0) {
            kvWriter.writeEmptyObjectField(fieldName);
            return;
        }
        row.emptyObject(fieldName);
    }

    @Override
    public void stringField(String fieldName, byte[] buf, int off, int len) {
        if (kvDepth > 0) {
            kvWriter.writeStringField(fieldName, buf, off, len);
            return;
        }
        int colIdx = row.stringField(fieldName, buf, off, len);
        if (firePathSink) {
            sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), SourceValueType.STRING, new XContentString.UTF8Bytes(buf, off, len));
        }
    }

    @Override
    public void rawStringField(String fieldName, Utf8Value value) {
        assert value.needsDestinationPadding() == false || EscfColumnBuilder.StringPadding.BYTES > 0
            : "raw string values need padding past each string they are copied into";
        if (kvDepth > 0) {
            kvWriter.writeStringField(fieldName, value);
            return;
        }
        int colIdx = row.utf8StringField(fieldName, value);
        if (firePathSink) {
            sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), SourceValueType.STRING, value);
        }
    }

    @Override
    public void longField(String fieldName, long value, boolean fitsInt, byte[] srcBuf, int srcOff, int srcLen) {
        if (kvDepth > 0) {
            if (fitsInt) {
                kvWriter.writeIntField(fieldName, (int) value);
            } else {
                kvWriter.writeLongField(fieldName, value);
            }
            return;
        }
        byte type = fitsInt ? SourceValueType.INT : SourceValueType.LONG;
        int colIdx = row.longField(fieldName, value);
        if (rawTextMode) {
            sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), type, new XContentString.UTF8Bytes(srcBuf, srcOff, srcLen));
        } else if (firePathSink) {
            sink.onLongPrimitive(colIdx, backend.columnPath(colIdx), type, value);
        }
    }

    @Override
    public void bigIntegerField(String fieldName, BigInteger value, byte[] srcBuf, int srcOff, int srcLen) {
        if (kvDepth > 0) {
            kvWriter.writeStringField(fieldName, srcBuf, srcOff, srcLen);
            return;
        }
        int colIdx = row.stringField(fieldName, srcBuf, srcOff, srcLen);
        if (firePathSink) {
            sink.onTextPrimitive(
                colIdx,
                backend.columnPath(colIdx),
                SourceValueType.STRING,
                new XContentString.UTF8Bytes(srcBuf, srcOff, srcLen)
            );
        }
    }

    @Override
    public void doubleField(String fieldName, double value, boolean fitsFloat, byte[] srcBuf, int srcOff, int srcLen) {
        if (kvDepth > 0) {
            // A FLOAT value has no room for a spelling, so a number that has one is written as a double
            XContentString.UTF8Bytes lexicalForm = lexicalForm(value, srcBuf, srcOff, srcLen);
            if (fitsFloat && lexicalForm == null) {
                kvWriter.writeFloatField(fieldName, (float) value);
            } else {
                kvWriter.writeDoubleField(fieldName, value, lexicalForm);
            }
            return;
        }
        byte type = fitsFloat ? SourceValueType.FLOAT : SourceValueType.DOUBLE;
        int colIdx = row.doubleField(fieldName, value, lexicalForm(value, srcBuf, srcOff, srcLen));
        if (rawTextMode) {
            sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), type, new XContentString.UTF8Bytes(srcBuf, srcOff, srcLen));
        } else if (firePathSink) {
            sink.onDoublePrimitive(colIdx, backend.columnPath(colIdx), type, value);
        }
    }

    /**
     * As {@link #doubleField(String, double, boolean, byte[], int, int)}, for a value that has no token because it was
     * not parsed, and so is spelled as {@code Double.toString} renders it. Not for raw text mode, which passes the token on.
     */
    void doubleField(String fieldName, double value, boolean fitsFloat) {
        assert rawTextMode == false : "raw text mode needs the text of the value";
        if (kvDepth > 0) {
            if (fitsFloat) {
                kvWriter.writeFloatField(fieldName, (float) value);
            } else {
                kvWriter.writeDoubleField(fieldName, value);
            }
            return;
        }
        int colIdx = row.doubleField(fieldName, value);
        if (firePathSink) {
            sink.onDoublePrimitive(colIdx, backend.columnPath(colIdx), fitsFloat ? SourceValueType.FLOAT : SourceValueType.DOUBLE, value);
        }
    }

    @Override
    public void booleanField(String fieldName, boolean value, byte[] srcBuf, int srcOff, int srcLen) {
        if (kvDepth > 0) {
            kvWriter.writeBooleanField(fieldName, value);
            return;
        }
        int colIdx = row.booleanField(fieldName, value);
        if (rawTextMode) {
            byte type = value ? SourceValueType.TRUE : SourceValueType.FALSE;
            sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), type, new XContentString.UTF8Bytes(srcBuf, srcOff, srcLen));
        } else if (firePathSink) {
            sink.onBooleanPrimitive(colIdx, backend.columnPath(colIdx), value);
        }
    }

    @Override
    public void nullField(String fieldName) {
        if (kvDepth > 0) {
            kvWriter.writeNullField(fieldName);
            return;
        }
        row.nullField(fieldName);
    }

    // ---- Array events ----

    @Override
    public void startArray(String fieldName) {
        if (kvDepth > 0) {
            writeKvStartArray(fieldName);
            return;
        }
        if (arrayDepth > 0) {
            pushArrayState();
        } else {
            floatElements = floatElementPaths.isEmpty() == false && floatElementPaths.contains(rowLevelPath(fieldName));
        }
        arrayFieldName = fieldName;
        initArrayAccumulators();
    }

    @Override
    public void endArray() {
        if (kvInlineArrayBuild && arrayDepth == kvInlineArrayDepth) {
            writeKvEndArray();
            return;
        }
        finishArrayAccumulation();
    }

    @Override
    public void arrayElemString(byte[] buf, int off, int len) {
        ensureArrayCapacity();
        elemTypes[elemCount] = SourceValueType.STRING;
        elemVar[elemCount] = new XContentString.UTF8Bytes(buf, off, len);
        elemCount++;
    }

    @Override
    public void rawArrayElemString(Utf8Value value) {
        assert value.needsDestinationPadding() == false || EscfColumnBuilder.StringPadding.BYTES > 0
            : "raw string values need padding past each string they are copied into";
        ensureArrayCapacity();
        elemTypes[elemCount] = RAW_STRING_ELEMENT;
        elemVar[elemCount] = value;
        elemCount++;
        rawElemCount++;
        rawElemMaxBytes += value.maxLength();
    }

    /**
     * Turns the {@link #RAW_STRING_ELEMENT}s accumulated so far into {@code STRING} elements, for the arrays that are packed
     * while the document is walked. They share one buffer, so an array allocates once for all its raw elements.
     */
    private void materializeRawElements() {
        if (rawElemCount == 0) {
            return;
        }
        final byte[] bytes = new byte[rawElemMaxBytes + SimdJsonSupport.DESTINATION_PADDING];
        int pos = 0;
        for (int i = 0; i < elemCount; i++) {
            if (elemTypes[i] == RAW_STRING_ELEMENT) {
                final int length = ((Utf8Value) elemVar[i]).copyTo(bytes, pos);
                elemTypes[i] = SourceValueType.STRING;
                elemVar[i] = new XContentString.UTF8Bytes(bytes, pos, length);
                pos += length;
            }
        }
        rawElemCount = 0;
        rawElemMaxBytes = 0;
    }

    /** Whether the elements being accumulated are those of a top-level array parsed as floats, rather than of an array in it. */
    private boolean inFloatElementsArray() {
        return floatElements && arrayDepth == 1;
    }

    private void addFloatElement(float value) {
        elemTypes[elemCount] = SourceValueType.FLOAT;
        elemNumeric[elemCount] = Float.floatToRawIntBits(value);
        elemCount++;
    }

    @Override
    public void arrayElemLong(long value, boolean fitsInt) {
        ensureArrayCapacity();
        if (inFloatElementsArray()) {
            // as the JSON parser converts an integer token to float
            addFloatElement((float) value);
            return;
        }
        if (fitsInt) {
            elemTypes[elemCount] = SourceValueType.INT;
            elemNumeric[elemCount] = value;
        } else {
            elemTypes[elemCount] = SourceValueType.LONG;
            elemNumeric[elemCount] = value;
        }
        elemCount++;
    }

    @Override
    public void arrayElemBigInteger(BigInteger value, byte[] srcBuf, int srcOff, int srcLen) {
        ensureArrayCapacity();
        if (inFloatElementsArray()) {
            addFloatElement(value.floatValue());
            return;
        }
        elemTypes[elemCount] = SourceValueType.STRING;
        elemVar[elemCount] = new XContentString.UTF8Bytes(srcBuf, srcOff, srcLen);
        elemCount++;
    }

    @Override
    public void arrayElemDouble(double value, boolean fitsFloat, byte[] srcBuf, int srcOff, int srcLen) {
        doubleElement(value, fitsFloat, srcBuf, srcOff, srcLen);
    }

    /**
     * As {@link #arrayElemDouble(double, boolean, byte[], int, int)}, for a value that has no token because it was not
     * parsed, and so is spelled as {@code Double.toString} renders it, which is the spelling that is not stored.
     */
    void arrayElemDouble(double value, boolean fitsFloat) {
        doubleElement(value, fitsFloat, null, 0, 0);
    }

    /** Adds a float or double element, with the text of its token or, for a value that has none, with a null {@code srcBuf}. */
    private void doubleElement(double value, boolean fitsFloat, @Nullable byte[] srcBuf, int srcOff, int srcLen) {
        ensureArrayCapacity();
        if (inFloatElementsArray()) {
            if (FloatNarrowing.isFloatMidpoint(value)) {
                // The walker hands over the double, not the text, and rounding this double to float may not give the float the
                // text rounds to. Parse the document with the JSON parser instead, which parses the text straight to float.
                throw new JsonParsingException(
                    "array element [" + value + "] of [" + arrayFieldName + "] needs its text to round to float"
                );
            }
            addFloatElement((float) value);
            return;
        }
        // Park the spelling in elemVar. A top-level array hands it on beside its bytes; a nested or key-value array is packed
        // inline and keeps it in the element (see packAccumulatedElements).
        XContentString.UTF8Bytes lexicalForm = srcBuf == null ? null : lexicalForm(value, srcBuf, srcOff, srcLen);
        if (fitsFloat && lexicalForm == null) {
            elemTypes[elemCount] = SourceValueType.FLOAT;
            elemNumeric[elemCount] = Float.floatToRawIntBits((float) value);
        } else {
            elemTypes[elemCount] = SourceValueType.DOUBLE;
            elemNumeric[elemCount] = Double.doubleToRawLongBits(value);
        }
        elemVar[elemCount] = lexicalForm;
        elemCount++;
    }

    /**
     * The token's spelling when it is not the canonical {@code Double.toString} rendering of {@code value}, which
     * readers fall back to; else {@code null}, so that nothing is stored for the common case.
     */
    @Nullable
    private XContentString.UTF8Bytes lexicalForm(double value, byte[] srcBuf, int srcOff, int srcLen) {
        // Check if we need to store the spelling, comparing the rendering against the token bytes in place.
        doubleBuffer.setLength(0);
        if (isCanonical(doubleBuffer.append(value), srcBuf, srcOff, srcLen)) {
            return null;
        }
        return new XContentString.UTF8Bytes(srcBuf, srcOff, srcLen);
    }

    /** Whether the {@code len} ASCII bytes at {@code off} read exactly as {@code canonical}. */
    private static boolean isCanonical(CharSequence canonical, byte[] bytes, int off, int len) {
        if (canonical.length() != len) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            if (canonical.charAt(i) != (char) (bytes[off + i] & 0xFF)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void arrayElemBoolean(boolean value) {
        ensureArrayCapacity();
        elemTypes[elemCount] = value ? SourceValueType.TRUE : SourceValueType.FALSE;
        elemCount++;
    }

    @Override
    public void arrayElemNull() {
        ensureArrayCapacity();
        elemTypes[elemCount] = SourceValueType.NULL;
        elemCount++;
    }

    @Override
    public void arrayElemStartObject() {
        if (kvDepth > 0) {
            ensureKvWriterStackCapacity();
            kvWriterStack[kvWriterStackDepth++] = kvWriter;
        }
        ensureArrayCapacity();
        kvWriter = kvWriterAt(kvWriterStackDepth);
        kvDepth = kvDepth == 0 ? 1 : kvDepth + 1;
    }

    private KeyValueWriter kvWriterAt(int depth) {
        if (kvWriters == null) {
            kvWriters = new KeyValueWriter[4];
        } else if (depth >= kvWriters.length) {
            kvWriters = Arrays.copyOf(kvWriters, kvWriters.length * 2);
        }
        KeyValueWriter writer = kvWriters[depth];
        if (writer == null) {
            writer = KeyValueWriter.forObjectPayload();
            kvWriters[depth] = writer;
        } else {
            writer.reset();
        }
        return writer;
    }

    @Override
    public void arrayElemEndObject() {
        byte[] nested = kvWriter.toBytes();
        if (kvDepth > 1) {
            kvWriter = kvWriterStack[--kvWriterStackDepth];
            kvDepth--;
            ensureArrayCapacity();
            elemTypes[elemCount] = SourceValueType.KEY_VALUE;
            elemVar[elemCount] = nested;
            forceUnion = true;
            elemCount++;
            return;
        }
        elemTypes[elemCount] = SourceValueType.KEY_VALUE;
        elemVar[elemCount] = nested;
        forceUnion = true;
        elemCount++;
        kvWriter = null;
        kvDepth = 0;
        kvWriterStackDepth = 0;
    }

    @Override
    public void arrayElemStartArray() {
        pushArrayState();
        initArrayAccumulators();
    }

    @Override
    public void arrayElemEndArray() {
        endArray();
    }

    // ---- Array capacity ----

    private void initArrayAccumulators() {
        useLevel(arrayAccumulators.level(arrayDepth));
        arrayDepth++;
        elemCount = 0;
        forceUnion = false;
        rawElemCount = 0;
        rawElemMaxBytes = 0;
    }

    private void useLevel(EscfArrayAccumulators.Level level) {
        elemLevel = level;
        elemTypes = level.types;
        elemNumeric = level.numerics;
        elemVar = level.vars;
    }

    private void ensureArrayCapacity() {
        if (elemCount >= elemTypes.length) {
            elemLevel.grow();
            useLevel(elemLevel);
        }
    }

    private void pushArrayState() {
        if (nestedElemCounts == null) {
            nestedElemCounts = new int[4];
            nestedForceUnion = new boolean[4];
            nestedRawElemCounts = new int[4];
            nestedRawElemMaxBytes = new int[4];
        }
        int depth = arrayDepth - 1;
        if (depth >= nestedElemCounts.length) {
            int newCap = nestedElemCounts.length * 2;
            nestedElemCounts = Arrays.copyOf(nestedElemCounts, newCap);
            nestedForceUnion = Arrays.copyOf(nestedForceUnion, newCap);
            nestedRawElemCounts = Arrays.copyOf(nestedRawElemCounts, newCap);
            nestedRawElemMaxBytes = Arrays.copyOf(nestedRawElemMaxBytes, newCap);
        }
        nestedElemCounts[depth] = elemCount;
        nestedForceUnion[depth] = forceUnion;
        nestedRawElemCounts[depth] = rawElemCount;
        nestedRawElemMaxBytes[depth] = rawElemMaxBytes;
    }

    private void popArrayState() {
        int depth = arrayDepth - 1;
        useLevel(arrayAccumulators.level(depth));
        elemCount = nestedElemCounts[depth];
        forceUnion = nestedForceUnion[depth];
        rawElemCount = nestedRawElemCounts[depth];
        rawElemMaxBytes = nestedRawElemMaxBytes[depth];
    }

    private void finishArrayAccumulation() {
        if (arrayDepth == 1 && elemCount > 0 && rawElemCount == elemCount) {
            stageStringArray();
            return;
        }
        materializeRawElements();
        // A FLOAT here is a double that fits a float, so it can be widened next to doubles (see packAccumulatedElements)
        // Only the top-level array hands its spellings on beside its bytes; a nested one is inline and keeps them in its elements.
        PackedArray packed = SourceBatchEncodeHelper.packAccumulatedElements(
            elemTypes,
            elemNumeric,
            elemVar,
            elemCount,
            forceUnion,
            true,
            arrayDepth > 1
        );
        elemLevel.finish(elemCount);

        arrayDepth--;

        if (arrayDepth > 0) {
            popArrayState();
            ensureArrayCapacity();
            elemTypes[elemCount] = packed.arrayType();
            elemVar[elemCount] = packed.packed();
            forceUnion = true;
            elemCount++;
        } else {
            int colIdx = floatElements && floatArrayColumns
                ? row.floatArrayField(arrayFieldName, packed.arrayType(), packed.packed())
                : row.arrayField(arrayFieldName, packed.arrayType(), packed.packed(), packed.lexicalForms());
            floatElements = false;
            if (firePathSink) {
                sink.onArrayLeaf(colIdx, backend.columnPath(colIdx));
            }
        }
    }

    /** Stages the top-level array of only raw string elements being accumulated, so that each is copied once, on commit. */
    private void stageStringArray() {
        final Utf8Value[] elements = new Utf8Value[elemCount];
        for (int i = 0; i < elemCount; i++) {
            elements[i] = (Utf8Value) elemVar[i];
        }
        elemLevel.finish(elemCount);
        arrayDepth--;
        floatElements = false;
        int colIdx = row.utf8StringArrayField(arrayFieldName, elements);
        if (firePathSink) {
            sink.onArrayLeaf(colIdx, backend.columnPath(colIdx));
        }
    }

    private void writeKvStartArray(String fieldName) {
        if (kvInlineArrayBuild) {
            // A nested array-field appears inside an already-active kv-inline-array (e.g. a "values"
            // field inside a "criteria" element). Save the outer depth so it can be restored after
            // the inner writeKvEndArray.
            if (kvInlineArrayFieldNameStack == null) {
                kvInlineArrayFieldNameStack = new String[4];
                kvInlineArrayDepthStack = new int[4];
            } else if (kvInlineArrayStackDepth >= kvInlineArrayFieldNameStack.length) {
                int newCap = kvInlineArrayFieldNameStack.length * 2;
                kvInlineArrayFieldNameStack = Arrays.copyOf(kvInlineArrayFieldNameStack, newCap);
                kvInlineArrayDepthStack = Arrays.copyOf(kvInlineArrayDepthStack, newCap);
            }
            kvInlineArrayFieldNameStack[kvInlineArrayStackDepth] = pendingKvArrayFieldName;
            kvInlineArrayDepthStack[kvInlineArrayStackDepth] = kvInlineArrayDepth;
            kvInlineArrayStackDepth++;
        }
        pendingKvArrayFieldName = fieldName;
        pushArrayState();
        initArrayAccumulators();
        kvInlineArrayBuild = true;
        kvInlineArrayDepth = arrayDepth;
    }

    private void writeKvEndArray() {
        materializeRawElements();
        // A FLOAT here is a double that fits a float, so it can be widened next to doubles (see packAccumulatedElements)
        // An array inside an object is inline and keeps its spellings in its elements.
        PackedArray packed = SourceBatchEncodeHelper.packAccumulatedElements(
            elemTypes,
            elemNumeric,
            elemVar,
            elemCount,
            forceUnion,
            true,
            true
        );
        elemLevel.finish(elemCount);

        arrayDepth--;
        popArrayState();

        kvWriter.writeArrayField(pendingKvArrayFieldName, packed);

        if (kvInlineArrayStackDepth > 0) {
            // Restore the enclosing kv-inline-array state that was pushed by writeKvStartArray.
            kvInlineArrayStackDepth--;
            pendingKvArrayFieldName = kvInlineArrayFieldNameStack[kvInlineArrayStackDepth];
            kvInlineArrayDepth = kvInlineArrayDepthStack[kvInlineArrayStackDepth];
            kvInlineArrayFieldNameStack[kvInlineArrayStackDepth] = null;
            // kvInlineArrayBuild stays true — we are still inside the outer inline array.
        } else {
            pendingKvArrayFieldName = null;
            kvInlineArrayBuild = false;
            kvInlineArrayDepth = 0;
        }
    }

    private void ensureKvWriterStackCapacity() {
        if (kvWriterStack == null) {
            kvWriterStack = new KeyValueWriter[4];
        } else if (kvWriterStackDepth >= kvWriterStack.length) {
            kvWriterStack = Arrays.copyOf(kvWriterStack, kvWriterStack.length * 2);
        }
    }
}
