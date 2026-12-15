/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xcontent;

import org.elasticsearch.core.CheckedConsumer;

import java.io.Closeable;
import java.io.Flushable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.BigInteger;

public interface XContentGenerator extends Closeable, Flushable {

    XContentType contentType();

    void usePrettyPrint();

    boolean isPrettyPrint();

    /**
     * Whether what is written next would be dropped by the {@code filter_path} filter, because the generator is inside a part of the
     * document that the filter excludes. A caller can use it to skip the work of producing a value that is dropped anyway.
     * <p>
     * It is {@code false} when there is no filter, and when the generator cannot tell, so a caller that skips on {@code true}
     * writes the same document as one that never asks.
     */
    default boolean isFilteredOut() {
        return false;
    }

    void usePrintLineFeedAtEnd();

    void writeStartObject() throws IOException;

    void writeEndObject() throws IOException;

    void writeStartArray() throws IOException;

    void writeEndArray() throws IOException;

    void writeFieldName(String name) throws IOException;

    void writeNull() throws IOException;

    void writeNullField(String name) throws IOException;

    void writeBooleanField(String name, boolean value) throws IOException;

    void writeBoolean(boolean value) throws IOException;

    void writeNumberField(String name, double value) throws IOException;

    void writeNumber(double value) throws IOException;

    void writeNumberField(String name, float value) throws IOException;

    void writeNumber(float value) throws IOException;

    void writeNumberField(String name, int value) throws IOException;

    void writeNumber(int value) throws IOException;

    void writeNumberField(String name, long value) throws IOException;

    void writeNumber(long value) throws IOException;

    void writeNumber(short value) throws IOException;

    void writeNumber(BigInteger value) throws IOException;

    void writeNumberField(String name, BigInteger value) throws IOException;

    void writeNumber(BigDecimal value) throws IOException;

    void writeNumberField(String name, BigDecimal value) throws IOException;

    void writeStringField(String name, String value) throws IOException;

    void writeString(String value) throws IOException;

    void writeStringArray(String[] array) throws IOException;

    void writeString(char[] text, int offset, int len) throws IOException;

    /**
     * Writes up to {@code len} characters read from {@code reader} as a string value, without requiring the
     * caller to first materialize the content as a {@link String} or {@code char[]}. Useful for writing from a
     * {@link CharSequence} (e.g. a reused {@link StringBuilder}) via a small adapter {@link Reader}.
     */
    void writeString(Reader reader, int len) throws IOException;

    void writeUTF8String(byte[] value, int offset, int length) throws IOException;

    void writeBinaryField(String name, byte[] value) throws IOException;

    void writeBinary(byte[] value) throws IOException;

    void writeBinary(byte[] value, int offset, int length) throws IOException;

    /**
     * Writes a raw field with the value taken from the bytes in the stream
     * @deprecated use {@link #writeRawField(String, InputStream, XContentType)} to avoid content type auto-detection
     */
    @Deprecated
    void writeRawField(String name, InputStream value) throws IOException;

    /**
     * Writes a raw field with the value taken from the bytes in the stream
     */
    void writeRawField(String name, InputStream value, XContentType xContentType) throws IOException;

    /**
     * Writes a raw value taken from the bytes in the stream
     */
    void writeRawValue(InputStream value, XContentType xContentType) throws IOException;

    /**
     * Writes a raw value taken from the bytes in the stream, like {@link #writeRawValue(InputStream, XContentType)}, and copies
     * the bytes as they are in one more case: when the output is pretty printed. The value is then not indented, while what precedes
     * and follows it is laid out as usual. Every other case, such as a filtered generator or a value of another content type than the
     * output, is the same as for {@link #writeRawValue(InputStream, XContentType)}.
     * <p>
     * Use it where a pretty printed value would only be parsed and written again at a cost that matters, and nobody reads its
     * indentation. The default is {@link #writeRawValue(InputStream, XContentType)}.
     */
    default void writeRawValueUnindented(InputStream value, XContentType xContentType) throws IOException {
        writeRawValue(value, xContentType);
    }

    /**
     * Writes a raw value taken from a pre-rendered string representation
     */
    void writeRawValue(String value) throws IOException;

    void copyCurrentStructure(XContentParser parser) throws IOException;

    /**
     * Write a field whose value is written directly to the output stream. As the content is copied as is,
     * the writer must a valid XContent value (e.g., string is properly escaped and quoted)
     */
    void writeDirectField(String name, CheckedConsumer<OutputStream, IOException> writer) throws IOException;

    default void copyCurrentEvent(XContentParser parser) throws IOException {
        switch (parser.currentToken()) {
            case START_OBJECT:
                writeStartObject();
                break;
            case END_OBJECT:
                writeEndObject();
                break;
            case START_ARRAY:
                writeStartArray();
                break;
            case END_ARRAY:
                writeEndArray();
                break;
            case FIELD_NAME:
                writeFieldName(parser.currentName());
                break;
            case VALUE_STRING:
                if (parser.hasTextCharacters()) {
                    writeString(parser.textCharacters(), parser.textOffset(), parser.textLength());
                } else {
                    writeString(parser.text());
                }
                break;
            case VALUE_NUMBER:
                switch (parser.numberType()) {
                    case INT -> writeNumber(parser.intValue());
                    case LONG -> writeNumber(parser.longValue());
                    case FLOAT -> writeNumber(parser.floatValue());
                    case DOUBLE -> writeNumber(parser.doubleValue());
                    case BIG_INTEGER -> writeNumber((BigInteger) parser.numberValue());
                    // note: BIG_DECIMAL is not supported, ES only supports up to double.
                    // BIG_INTEGER above is only for representing unsigned long
                    default -> {
                        assert false : "missing xcontent number handling for type [" + parser.numberType() + "]";
                    }
                }
                break;
            case VALUE_BOOLEAN:
                writeBoolean(parser.booleanValue());
                break;
            case VALUE_NULL:
                writeNull();
                break;
            case VALUE_EMBEDDED_OBJECT:
                writeBinary(parser.binaryValue());
                break;
            default:
                assert false : "missing xcontent token handling for token [" + parser.text() + "]";
        }
    }

    /**
     * Returns {@code true} if this XContentGenerator has been closed. A closed generator can not do any more output.
     */
    boolean isClosed();

    /**
     * Closes this {@linkplain XContentGenerator generator}, but skips checks validating the correctness of the XContent structure (e.g.
     * unclosed object or array).
     */
    void closeAllowIllFormed() throws IOException;
}
