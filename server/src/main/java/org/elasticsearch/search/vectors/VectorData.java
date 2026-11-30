/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.mapper.vectors.DecodedVector;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import static org.elasticsearch.common.Strings.format;

public record VectorData(float[] floatVector, byte[] byteVector, String stringVector) implements Writeable, ToXContentFragment {

    public static final String TOXCONTENT_VECTOR_FORMAT = "vector_format";

    /**
     * How vectors are written by {@link #toXContent}, e.g. when a query is logged.
     */
    public enum VectorFormat {
        /** The vector as it is, float vectors as a JSON array of numbers and byte vectors and encoded strings as strings. */
        RAW,
        /** Float vectors as a base64 string of the big endian float bytes, about half the size of the array.
         * Other vectors are unchanged.
         * */
        BASE64,
        /**
         * No vector contents at all, for every kind of vector: an empty array for a float vector and an empty string for the rest.
         * For when the vectors are not wanted, e.g. to keep logged queries small.
         */
        ELIDED;

        public String paramValue() {
            return name().toLowerCase(Locale.ROOT);
        }

        public static VectorFormat fromString(String value) {
            try {
                return valueOf(value.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                    "unknown vector format [" + value + "], expected one of " + Arrays.toString(paramValues()),
                    e
                );
            }
        }

        static VectorFormat fromParams(Params params) {
            String format = params.param(TOXCONTENT_VECTOR_FORMAT);
            return format == null ? RAW : fromString(format);
        }

        private static String[] paramValues() {
            return Arrays.stream(values()).map(VectorFormat::paramValue).toArray(String[]::new);
        }
    }

    private static final TransportVersion QUERY_VECTOR_BASE64 = TransportVersion.fromName("knn_query_vector_base64");

    public VectorData(float[] floatVector) {
        this(floatVector, null, null);
    }

    public VectorData(byte[] byteVector) {
        this(null, byteVector, null);
    }

    public VectorData(String stringVector) {
        this(null, null, stringVector);
    }

    public VectorData(StreamInput in) throws IOException {
        this(in.readOptionalFloatArray(), in.readOptionalByteArray(), readOptionalStringVector(in));
    }

    public VectorData {
        int count = (floatVector != null ? 1 : 0) + (byteVector != null ? 1 : 0) + (stringVector != null ? 1 : 0);
        if (count != 1) {
            throw new IllegalArgumentException("please supply exactly one of a float vector, byte vector, or encoded (hex/base64) vector");
        }
    }

    public boolean isFloat() {
        return floatVector != null;
    }

    public boolean isStringVector() {
        return stringVector != null;
    }

    public String stringVector() {
        return stringVector;
    }

    public int size() {
        if (floatVector != null) {
            return floatVector.length;
        }
        if (byteVector != null) {
            return byteVector.length;
        }
        return 0;
    }

    public byte[] asByteVector() {
        if (stringVector != null) {
            throw new IllegalStateException("encoded query vector must be resolved against the field type before use");
        }
        if (byteVector != null) {
            return byteVector;
        }
        DenseVectorFieldMapper.BYTE_ELEMENT.checkVectorBounds(floatVector);
        byte[] vec = new byte[floatVector.length];
        for (int i = 0; i < floatVector.length; i++) {
            vec[i] = (byte) floatVector[i];
        }
        return vec;
    }

    public float[] asFloatVector() {
        if (stringVector != null) {
            throw new IllegalStateException("encoded query vector must be resolved against the field type before use");
        }
        if (floatVector != null) {
            return floatVector;
        }
        float[] vec = new float[byteVector.length];
        for (int i = 0; i < byteVector.length; i++) {
            vec[i] = byteVector[i];
        }
        return vec;
    }

    public void addToBuffer(DenseVectorFieldMapper.Element element, ByteBuffer byteBuffer) {
        if (stringVector != null) {
            throw new IllegalStateException("encoded query vector must be resolved against the field type before use");
        }
        if (floatVector != null) {
            element.writeValues(byteBuffer, floatVector);
        } else {
            byteBuffer.put(byteVector);
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalFloatArray(floatVector);
        if (out.getTransportVersion().supports(QUERY_VECTOR_BASE64)) {
            out.writeOptionalByteArray(byteVector);
            out.writeOptionalString(stringVector);
            return;
        }
        if (stringVector != null) {
            try {
                out.writeOptionalByteArray(HexFormat.of().parseHex(stringVector));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                    "failed to parse field [query_vector]: query_vector is not a valid hex string and transport version ["
                        + out.getTransportVersion()
                        + "] only supports hex-encoded vectors",
                    e
                );
            }
            return;
        }
        out.writeOptionalByteArray(byteVector);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        VectorFormat vectorFormat = VectorFormat.fromParams(params);
        if (floatVector != null) {
            switch (vectorFormat) {
                case BASE64 -> builder.value(DecodedVector.floatsToBase64(floatVector));
                case ELIDED -> builder.startArray().endArray();
                case RAW -> {
                    builder.startArray();
                    for (float v : floatVector) {
                        builder.value(v);
                    }
                    builder.endArray();
                }
            }
        } else if (stringVector != null) {
            builder.value(vectorFormat == VectorFormat.ELIDED ? "" : stringVector);
        } else {
            builder.value(vectorFormat == VectorFormat.ELIDED ? "" : HexFormat.of().formatHex(byteVector));
        }
        return builder;
    }

    @Override
    public String toString() {
        if (floatVector != null) {
            return Arrays.toString(floatVector);
        }
        if (byteVector != null) {
            return Arrays.toString(byteVector);
        }
        return stringVector;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj instanceof VectorData other) {
            return Arrays.equals(floatVector, other.floatVector)
                && Arrays.equals(byteVector, other.byteVector)
                && Objects.equals(stringVector, other.stringVector);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(Arrays.hashCode(floatVector), Arrays.hashCode(byteVector), stringVector);
    }

    public static VectorData parseXContent(XContentParser parser) throws IOException {
        XContentParser.Token token = parser.currentToken();
        return switch (token) {
            case START_ARRAY -> parseQueryVectorArray(parser);
            case VALUE_STRING -> parseStringVector(parser);
            case VALUE_NUMBER -> parseNumberVector(parser);
            default -> throw new ParsingException(parser.getTokenLocation(), format("Unknown type [%s] for parsing vector", token));
        };
    }

    private static VectorData parseQueryVectorArray(XContentParser parser) throws IOException {
        XContentParser.Token token;
        List<Float> vectorArr = new ArrayList<>();
        while ((token = parser.nextToken()) != XContentParser.Token.END_ARRAY) {
            if (token == XContentParser.Token.VALUE_NUMBER || token == XContentParser.Token.VALUE_STRING) {
                vectorArr.add(parser.floatValue());
            } else {
                throw new ParsingException(parser.getTokenLocation(), format("Type [%s] not supported for query vector", token));
            }
        }
        float[] floatVector = new float[vectorArr.size()];
        for (int i = 0; i < vectorArr.size(); i++) {
            floatVector[i] = vectorArr.get(i);
        }
        return VectorData.fromFloats(floatVector);
    }

    private static VectorData parseStringVector(XContentParser parser) throws IOException {
        return VectorData.fromStringVector(parser.text());
    }

    private static VectorData parseNumberVector(XContentParser parser) throws IOException {
        return VectorData.fromFloats(new float[] { parser.floatValue() });
    }

    public static VectorData fromFloats(float[] vec) {
        return vec == null ? null : new VectorData(vec);
    }

    public static VectorData fromBytes(byte[] vec) {
        return vec == null ? null : new VectorData(vec);
    }

    public static VectorData fromStringVector(String encoded) {
        return encoded == null ? null : new VectorData(null, null, encoded);
    }

    private static String readOptionalStringVector(StreamInput in) throws IOException {
        if (in.getTransportVersion().supports(QUERY_VECTOR_BASE64)) {
            return in.readOptionalString();
        }
        return null;
    }

    /**
     * Decodes an encoded string (hex or base64) to VectorData based on the element type and dimensions.
     * Base64 encoding is supported for all element types with proper byte interpretation.
     * Hex encoding produces byte vectors and is supported for BYTE and BIT element types, and for FLOAT/BFLOAT16
     * when the decoded byte length matches the expected dimensions.
     *
     * @param encoded the encoded vector string
     * @param elementType the element type (BYTE, FLOAT, BFLOAT16, BIT)
     * @param dims the expected dimensions
     * @return the decoded VectorData
     * @throws IllegalArgumentException if the string cannot be decoded or doesn't match expected dimensions
     */
    public static VectorData decodeQueryVector(String encoded, ElementType elementType, int dims) {
        DecodedVector decoded = DecodedVector.decode(encoded, elementType, dims);
        return decoded.isByteVector() ? VectorData.fromBytes(decoded.bytes()) : VectorData.fromFloats(decoded.toFloatArray());
    }

}
