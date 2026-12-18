/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Shared utilities for the inline binary array and key-value formats used by
 * batch encoders.
 */
public final class SourceBatchEncodeHelper {

    /**
     * The longest rendering of a double, {@code -2.2250738585072014E-308}: the capacity of a buffer handed to
     * {@link #lexicalForm} that never has to grow.
     */
    public static final int MAX_DOUBLE_RENDERING_LENGTH = 24;

    private SourceBatchEncodeHelper() {}

    /**
     * The inline array bytes and their {@code FIXED_ARRAY} / {@code UNION_ARRAY} kind, as produced
     * by {@link #packArray} and used when storing array-valued fields in a batch column.
     *
     * <p>{@code lexicalForms} are the stored spellings of the elements of a fixed array of doubles, one entry per element
     * and {@code null} for an element spelled canonically; {@code null} when no element has one, or the array is not one
     * of doubles. The packed bytes do not hold them: an inline element has nowhere to keep a spelling, so a union array
     * drops its elements' spellings, and a column builder keeps those of a fixed array in its DOUBLE child's sidecar.
     */
    public record PackedArray(byte arrayType, byte[] packed, @Nullable XContentString.UTF8Bytes[] lexicalForms) {
        public PackedArray(byte arrayType, byte[] packed) {
            this(arrayType, packed, null);
        }
    }

    /**
     * Packs the array the parser is positioned at (just after {@code START_ARRAY}) into inline
     * array bytes. Returns a {@link PackedArray} describing the wire type and packed bytes.
     */
    public static PackedArray packArray(XContentParser parser) throws IOException {
        // rejectOversizedNumbers false never rejects; no buffer, so the elements keep no spellings (see parseArray)
        return parseArray(parser, new ArrayScratch(), false, false, null);
    }

    /**
     * Like {@link #packArray(XContentParser)}, accumulating the elements in {@code scratch}, which an encoder reuses across arrays
     * so that each array does not grow fresh buffers, and rendering the floating-point elements into {@code doubleBuffer} (see
     * {@link #lexicalForm}). With {@code floatElements}, every number element is parsed straight to a
     * {@link SourceValueType#FLOAT}, as the row path parses the elements of a {@code float} vector, instead of being typed by
     * {@link XContentParser#numberType}: this rounds the value once, to the float the row path indexes, and parses it once,
     * where typing it first and reading it as a double would parse it twice. Non-number elements are packed as without it.
     */
    public static PackedArray packArray(XContentParser parser, ArrayScratch scratch, boolean floatElements, StringBuilder doubleBuffer)
        throws IOException {
        return parseArray(parser, scratch, floatElements, false, doubleBuffer);
    }

    /**
     * Reusable element buffers for {@link #packArray(XContentParser, ArrayScratch, boolean, StringBuilder)}. Not thread-safe;
     * nested arrays use their own buffers, so one scratch serves one top-level array at a time.
     */
    public static final class ArrayScratch {
        private static final int INITIAL_CAPACITY = 16;

        private byte[] types = new byte[INITIAL_CAPACITY];
        private long[] numerics = new long[INITIAL_CAPACITY];
        private Object[] vars = new Object[INITIAL_CAPACITY];

        private void grow() {
            int newCap = types.length * 2;
            types = Arrays.copyOf(types, newCap);
            numerics = Arrays.copyOf(numerics, newCap);
            vars = Arrays.copyOf(vars, newCap);
        }

        /** Drops the references to the variable-length elements of the last array, so the scratch does not retain them. */
        private void clear(int count) {
            Arrays.fill(vars, 0, count, null);
        }
    }

    /**
     * The client's spelling of a floating-point token, {@code text}, when it is not the canonical
     * {@code Double.toString} rendering of {@code value}, which readers fall back to; {@code null} when it is, the
     * common case, so that nothing is stored for it. {@code tokenParsesToValue} says that {@code value} is the double that
     * {@code text} parses to, which a JSON number is and the text of a binary float32 is not.
     */
    @Nullable
    public static XContentString.UTF8Bytes lexicalForm(String text, double value, boolean tokenParsesToValue, StringBuilder doubleBuffer) {
        if (tokenParsesToValue && CanonicalDoubleToken.mayDecide(text)) {
            byte[] token = text.getBytes(StandardCharsets.ISO_8859_1);
            return CanonicalDoubleToken.isCanonical(token, 0, token.length, value, doubleBuffer)
                ? null
                : new XContentString.UTF8Bytes(token);
        }
        doubleBuffer.setLength(0);
        if (text.contentEquals(doubleBuffer.append(value))) {
            return null;
        }
        return new XContentString.UTF8Bytes(text.getBytes(StandardCharsets.UTF_8));
    }

    /** Whether the numbers of {@code parser} are JSON tokens, so that a double is the one its text parses to. */
    public static boolean parsesDoubles(XContentParser parser, XContentParser.NumberType numType) {
        return numType == XContentParser.NumberType.DOUBLE && parser.contentType().canonical() == XContentType.JSON;
    }

    /**
     * Packs accumulated inline-array elements, choosing {@link SourceValueType#FIXED_ARRAY} when all
     * elements share a fixed-width type and {@code forceUnion} is false. Floats and doubles in one array keep their types.
     */
    public static PackedArray packAccumulatedElements(
        byte[] elemTypes,
        long[] elemNumeric,
        Object[] elemVar,
        int count,
        boolean forceUnion
    ) {
        return packAccumulatedElements(elemTypes, elemNumeric, elemVar, count, forceUnion, false);
    }

    /**
     * Like {@link #packAccumulatedElements(byte[], long[], Object[], int, boolean)}. With {@code widenFloats}, an array of
     * floats and doubles is packed as a fixed array of doubles, which keeps its column from becoming a union. Only a caller
     * whose FLOAT elements are doubles that fit a float may ask for it, as the simdjson walk tags them: widening those changes
     * neither the value nor its text. A float32 token of a binary format has to keep its type, because as a double it renders
     * differently (1.1f as 1.100000023841858).
     */
    public static PackedArray packAccumulatedElements(
        byte[] elemTypes,
        long[] elemNumeric,
        Object[] elemVar,
        int count,
        boolean forceUnion,
        boolean widenFloats
    ) {
        boolean useFixed = false;
        byte sharedType = 0;
        if (forceUnion == false && count > 0) {
            sharedType = elemTypes[0];
            useFixed = true;
            boolean floatingPointOnly = isFloatingPoint(sharedType);
            for (int i = 1; i < count; i++) {
                if (elemTypes[i] != sharedType) {
                    useFixed = false;
                }
                floatingPointOnly &= isFloatingPoint(elemTypes[i]);
            }
            if (useFixed == false && floatingPointOnly && widenFloats) {
                widenFloatsToDoubles(elemTypes, elemNumeric, count);
                sharedType = SourceValueType.DOUBLE;
                useFixed = true;
            }
            if (useFixed && SourceValueType.elemDataSize(sharedType) == 0) {
                useFixed = false;
            }
        }

        byte[] packed;
        byte arrayType;
        XContentString.UTF8Bytes[] lexicalForms = null;
        if (useFixed) {
            // elemVar is used only for non-numeric types
            packed = packFixedArray(sharedType, elemNumeric, elemVar, count);
            arrayType = SourceValueType.FIXED_ARRAY;
            if (sharedType == SourceValueType.FLOAT || sharedType == SourceValueType.DOUBLE) {
                lexicalForms = lexicalFormsOf(elemVar, count);
            }
        } else {
            packed = packUnionArray(elemTypes, elemNumeric, elemVar, count);
            arrayType = SourceValueType.UNION_ARRAY;
        }
        return new PackedArray(arrayType, packed, lexicalForms);
    }

    private static boolean isFloatingPoint(byte type) {
        return type == SourceValueType.FLOAT || type == SourceValueType.DOUBLE;
    }

    /** Retypes the FLOAT elements among the first {@code count} as DOUBLE, widening their raw bits in place. */
    private static void widenFloatsToDoubles(byte[] elemTypes, long[] elemNumeric, int count) {
        for (int i = 0; i < count; i++) {
            if (elemTypes[i] == SourceValueType.FLOAT) {
                elemTypes[i] = SourceValueType.DOUBLE;
                elemNumeric[i] = Double.doubleToRawLongBits(Float.intBitsToFloat((int) elemNumeric[i]));
            }
        }
    }

    /** The spellings in the var slots of {@code count} number elements, or {@code null} when no element has one. */
    @Nullable
    private static XContentString.UTF8Bytes[] lexicalFormsOf(Object[] elemVar, int count) {
        XContentString.UTF8Bytes[] lexicalForms = null;
        for (int i = 0; i < count; i++) {
            if (elemVar[i] != null) {
                if (lexicalForms == null) {
                    lexicalForms = new XContentString.UTF8Bytes[count];
                }
                lexicalForms[i] = (XContentString.UTF8Bytes) elemVar[i];
            }
        }
        return lexicalForms;
    }

    /**
     * Packs a union array: per element: type(1) + data. No count byte — byte length terminates.
     */
    public static byte[] packUnionArray(byte[] elemTypes, long[] elemNumeric, Object[] elemVar, int count) {
        int size = 0;
        for (int i = 0; i < count; i++) {
            size += 1; // type byte
            size += elemDataSize(elemTypes[i], elemVar[i]);
        }
        byte[] packed = new byte[size];
        int pos = 0;
        for (int i = 0; i < count; i++) {
            packed[pos++] = elemTypes[i];
            pos = writeElemData(packed, pos, elemTypes[i], elemNumeric[i], elemVar[i]);
        }
        return packed;
    }

    /**
     * Packs a fixed array: element_type(1) + per element: data only. No count byte — byte length
     * terminates.
     */
    public static byte[] packFixedArray(byte sharedType, long[] elemNumeric, Object[] elemVar, int count) {
        int size = 1; // shared type byte
        for (int i = 0; i < count; i++) {
            size += elemDataSize(sharedType, elemVar[i]);
        }
        byte[] packed = new byte[size];
        packed[0] = sharedType;
        int pos = 1;
        for (int i = 0; i < count; i++) {
            pos = writeElemData(packed, pos, sharedType, elemNumeric[i], elemVar[i]);
        }
        return packed;
    }

    /**
     * Serializes an object from the parser into KEY_VALUE binary format.
     * Parser must be positioned after START_OBJECT.
     */
    public static byte[] serializeKeyValue(XContentParser parser) throws IOException {
        return serializeKeyValue(parser, false);
    }

    /**
     * Serializes an object. With {@code rejectOversizedNumbers}, returns {@code null} only when the parser reports
     * {@link XContentParser.NumberType#BIG_INTEGER} or {@link XContentParser.NumberType#BIG_DECIMAL}, including inside a
     * nested object or array. A high-precision JSON decimal the parser reports as {@code DOUBLE} is still rounded into
     * a double, so this flag does not prevent that loss. When the flag is false, big integers and big decimals are stored
     * as strings.
     */
    @Nullable
    public static byte[] serializeKeyValue(XContentParser parser, boolean rejectOversizedNumbers) throws IOException {
        // TODO: a double inside an object, scalar or in an array, does not keep its spelling yet. Pass a rendering buffer
        // down and store the text with the value once an inline value can carry it.
        KeyValueWriter writer = KeyValueWriter.forObjectPayload();
        XContentParser.Token token;
        while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
            if (token != XContentParser.Token.FIELD_NAME) {
                throw new IllegalStateException("Expected FIELD_NAME but got " + token);
            }
            String fieldName = parser.currentName();
            token = parser.nextToken();
            if (writeElementValue(writer, fieldName, parser, token, rejectOversizedNumbers) == false) {
                return null;
            }
        }
        return writer.toBytes();
    }

    /**
     * {@code doubleBuffer} is where a floating-point element is rendered to find out whether its spelling has to be kept
     * (see {@link #lexicalForm}); {@code null} for an array that stays inline, nested in another array or inside an object,
     * where an element has nowhere to keep a spelling, so none is looked for.
     */
    @Nullable
    private static PackedArray parseArray(
        XContentParser parser,
        ArrayScratch scratch,
        boolean floatElements,
        boolean rejectOversizedNumbers,
        @Nullable StringBuilder doubleBuffer
    ) throws IOException {
        int count = 0;
        try {
            boolean forceUnion = false;
            XContentParser.Token token;
            while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
                if (count >= scratch.types.length) {
                    scratch.grow();
                }
                if (parseElement(
                    parser,
                    token,
                    scratch.types,
                    scratch.numerics,
                    scratch.vars,
                    count,
                    floatElements,
                    rejectOversizedNumbers,
                    doubleBuffer
                ) == false) {
                    return null;
                }
                if (token == XContentParser.Token.START_OBJECT || token == XContentParser.Token.START_ARRAY) {
                    forceUnion = true;
                }
                count++;
            }
            // widenFloats is false for the binary formats (CBOR, SMILE): a float32 token has to keep its type, because as a double
            // it renders differently (1.1f as 1.100000023841858). JSON is not hurt by it: the parser reports every JSON decimal
            // as a double, so a JSON array never has a float next to a double (see packAccumulatedElements).
            return packAccumulatedElements(scratch.types, scratch.numerics, scratch.vars, count, forceUnion, false);
        } finally {
            scratch.clear(count);
        }
    }

    /**
     * Parses the array element at {@code token} into slot {@code i} of the element buffers. Returns {@code false} when
     * {@code rejectOversizedNumbers} rejects it (see {@link #serializeKeyValue(XContentParser, boolean)}).
     */
    private static boolean parseElement(
        XContentParser parser,
        XContentParser.Token token,
        byte[] elemTypes,
        long[] elemNumeric,
        Object[] elemVar,
        int i,
        boolean floatElements,
        boolean rejectOversizedNumbers,
        @Nullable StringBuilder doubleBuffer
    ) throws IOException {
        switch (token) {
            case START_OBJECT -> {
                byte[] nested = serializeKeyValue(parser, rejectOversizedNumbers);
                if (nested == null) {
                    return false;
                }
                elemTypes[i] = SourceValueType.KEY_VALUE;
                elemVar[i] = nested;
            }
            case START_ARRAY -> {
                PackedArray nested = parseArray(parser, new ArrayScratch(), false, rejectOversizedNumbers, null);
                if (nested == null) {
                    return false;
                }
                elemTypes[i] = nested.arrayType();
                elemVar[i] = nested.packed();
            }
            case VALUE_STRING -> {
                elemTypes[i] = SourceValueType.STRING;
                elemVar[i] = parser.optimizedText().bytes();
            }
            case VALUE_NUMBER -> {
                if (floatElements) {
                    elemTypes[i] = SourceValueType.FLOAT;
                    elemNumeric[i] = Float.floatToRawIntBits(parser.floatValue());
                } else {
                    return readNumber(parser, elemTypes, elemNumeric, elemVar, i, rejectOversizedNumbers, doubleBuffer);
                }
            }
            case VALUE_BOOLEAN -> elemTypes[i] = parser.booleanValue() ? SourceValueType.TRUE : SourceValueType.FALSE;
            case VALUE_NULL -> elemTypes[i] = SourceValueType.NULL;
            default -> throw new IllegalStateException("Unexpected token in array: " + token);
        }
        return true;
    }

    private static boolean writeElementValue(
        KeyValueWriter writer,
        String fieldName,
        XContentParser parser,
        XContentParser.Token token,
        boolean rejectOversizedNumbers
    ) throws IOException {
        switch (token) {
            case VALUE_STRING -> {
                XContentString.UTF8Bytes str = parser.optimizedText().bytes();
                writer.writeStringField(fieldName, str.bytes(), str.offset(), str.length());
            }
            case VALUE_NUMBER -> {
                switch (parser.numberType()) {
                    case INT -> writer.writeIntField(fieldName, parser.intValue());
                    case LONG -> writer.writeLongField(fieldName, parser.longValue());
                    case FLOAT -> writer.writeFloatField(fieldName, parser.floatValue());
                    case DOUBLE -> writer.writeDoubleField(fieldName, parser.doubleValue());
                    case BIG_INTEGER, BIG_DECIMAL -> {
                        if (rejectOversizedNumbers) {
                            return false;
                        }
                        XContentString.UTF8Bytes str = parser.optimizedText().bytes();
                        writer.writeStringField(fieldName, str.bytes(), str.offset(), str.length());
                    }
                    default -> throw new IllegalStateException("unexpected number type [" + parser.numberType() + "]");
                }
            }
            case VALUE_BOOLEAN -> writer.writeBooleanField(fieldName, parser.booleanValue());
            case VALUE_NULL -> writer.writeNullField(fieldName);
            case START_OBJECT -> {
                writer.beginObjectField(fieldName);
                XContentParser.Token inner;
                while ((inner = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                    if (inner != XContentParser.Token.FIELD_NAME) {
                        throw new IllegalStateException("Expected FIELD_NAME but got " + inner);
                    }
                    String nestedName = parser.currentName();
                    inner = parser.nextToken();
                    if (writeElementValue(writer, nestedName, parser, inner, rejectOversizedNumbers) == false) {
                        return false;
                    }
                }
                writer.endObjectField();
            }
            case START_ARRAY -> {
                PackedArray array = parseArray(parser, new ArrayScratch(), false, rejectOversizedNumbers, null);
                if (array == null) {
                    return false;
                }
                writer.writeArrayField(fieldName, array);
            }
            default -> throw new IllegalStateException("Unexpected token: " + token);
        }
        return true;
    }

    private static boolean readNumber(
        XContentParser parser,
        byte[] elemTypes,
        long[] elemNumeric,
        Object[] elemVar,
        int count,
        boolean rejectOversizedNumbers,
        @Nullable StringBuilder doubleBuffer
    ) throws IOException {
        XContentParser.NumberType numType = parser.numberType();
        switch (numType) {
            case INT -> {
                elemTypes[count] = SourceValueType.INT;
                elemNumeric[count] = parser.intValue();
            }
            case LONG -> {
                elemTypes[count] = SourceValueType.LONG;
                elemNumeric[count] = parser.longValue();
            }
            case FLOAT, DOUBLE -> {
                // Text before value: Jackson's CBOR parser renders a float32 token from the widened double once that was read.
                String text = doubleBuffer == null ? null : parser.text();
                double val = parser.doubleValue();
                if (numType == XContentParser.NumberType.FLOAT) {
                    elemTypes[count] = SourceValueType.FLOAT;
                    elemNumeric[count] = Float.floatToRawIntBits(parser.floatValue());
                } else {
                    elemTypes[count] = SourceValueType.DOUBLE;
                    elemNumeric[count] = Double.doubleToRawLongBits(val);
                }
                // The spelling rides in the var slot
                elemVar[count] = doubleBuffer == null ? null : lexicalForm(text, val, parsesDoubles(parser, numType), doubleBuffer);
            }
            case BIG_INTEGER, BIG_DECIMAL -> {
                if (rejectOversizedNumbers) {
                    return false;
                }
                elemTypes[count] = SourceValueType.STRING;
                elemVar[count] = parser.optimizedText().bytes();
            }
            default -> throw new IllegalStateException("unexpected number type [" + numType + "]");
        }
        return true;
    }

    private static int elemDataSize(byte type, Object varData) {
        return switch (type) {
            case SourceValueType.INT, SourceValueType.FLOAT -> 4;
            case SourceValueType.LONG, SourceValueType.DOUBLE -> 8;
            case SourceValueType.STRING -> {
                XContentString.UTF8Bytes str = (XContentString.UTF8Bytes) varData;
                yield 4 + (str != null ? str.length() : 0);
            }
            case SourceValueType.KEY_VALUE, SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> {
                byte[] bytes = (byte[]) varData;
                yield 4 + bytes.length;
            }
            default -> 0; // NULL, TRUE, FALSE
        };
    }

    private static int writeElemData(byte[] packed, int pos, byte type, long numeric, Object var) {
        switch (type) {
            case SourceValueType.INT, SourceValueType.FLOAT -> {
                ByteUtils.writeIntLE((int) numeric, packed, pos);
                pos += 4;
            }
            case SourceValueType.LONG, SourceValueType.DOUBLE -> {
                ByteUtils.writeLongLE(numeric, packed, pos);
                pos += 8;
            }
            case SourceValueType.STRING -> {
                XContentString.UTF8Bytes str = (XContentString.UTF8Bytes) var;
                int len = str.length();
                ByteUtils.writeIntLE(len, packed, pos);
                pos += 4;
                System.arraycopy(str.bytes(), str.offset(), packed, pos, len);
                pos += len;
            }
            case SourceValueType.KEY_VALUE, SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> {
                byte[] bytes = (byte[]) var;
                ByteUtils.writeIntLE(bytes.length, packed, pos);
                pos += 4;
                System.arraycopy(bytes, 0, packed, pos, bytes.length);
                pos += bytes.length;
            }
        }
        return pos;
    }
}
