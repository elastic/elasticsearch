/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.vectors;

import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.DenseVectorFieldType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarity;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Base64;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

public class VectorDataTests extends ESTestCase {
    private static final float DELTA = 1e-5f;

    private static final ToXContent.Params BASE64_PARAMS = new ToXContent.MapParams(Map.of(VectorData.TOXCONTENT_VECTOR_FORMAT, "base64"));

    private static final ToXContent.Params ELIDED_PARAMS = new ToXContent.MapParams(Map.of(VectorData.TOXCONTENT_VECTOR_FORMAT, "elided"));

    public void testFloatVectorFormats() throws IOException {
        VectorData vector = VectorData.fromFloats(new float[] { 1f, -1.5f });
        assertEquals("[1.0,-1.5]", vectorAsString(vector, ToXContent.EMPTY_PARAMS));
        assertEquals("[1.0,-1.5]", vectorAsString(vector, new ToXContent.MapParams(Map.of(VectorData.TOXCONTENT_VECTOR_FORMAT, "full"))));
        assertEquals("\"" + encodeToBase64(new float[] { 1f, -1.5f }) + "\"", vectorAsString(vector, BASE64_PARAMS));
        assertEquals("[]", vectorAsString(vector, ELIDED_PARAMS));
    }

    public void testNonFloatVectorFormats() throws IOException {
        VectorData bytes = VectorData.fromBytes(new byte[] { 1, -1 });
        // base64 only changes float vectors
        assertEquals("\"01ff\"", vectorAsString(bytes, ToXContent.EMPTY_PARAMS));
        assertEquals("\"01ff\"", vectorAsString(bytes, BASE64_PARAMS));
        assertEquals("\"AAAAAA==\"", vectorAsString(new VectorData("AAAAAA=="), BASE64_PARAMS));
        // elided applies to every kind of vector, an encoded string may hold a float vector
        assertEquals("\"\"", vectorAsString(bytes, ELIDED_PARAMS));
        assertEquals("\"\"", vectorAsString(new VectorData("AAAAAA=="), ELIDED_PARAMS));
    }

    public void testUnknownVectorFormat() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> VectorData.VectorFormat.fromString("bogus"));
        assertThat(e.getMessage(), containsString("[full, base64, elided]"));
    }

    public void testBase64XContentRoundTrip() throws IOException {
        float[] values = new float[] { 0f, -0f, 1f, -1.5f, Float.MIN_VALUE, Float.MAX_VALUE, randomFloat() };
        VectorData vector = VectorData.fromFloats(values);
        String json = vectorAsString(vector, BASE64_PARAMS);
        assertEquals("\"" + encodeToBase64(values) + "\"", json);
        VectorData decoded = VectorData.decodeQueryVector(json.substring(1, json.length() - 1), ElementType.FLOAT, values.length);

        var decodedFloats = decoded.asFloatVector();
        for (int i = 0; i < values.length; i++) {
            assertEquals(Float.floatToRawIntBits(values[i]), Float.floatToRawIntBits(decodedFloats[i]));
        }
        assertEquals("[1.0,-1.5]", vectorAsString(VectorData.fromFloats(new float[] { 1f, -1.5f }), ToXContent.EMPTY_PARAMS));
    }

    public void testBase64LeavesOtherVectorRepresentationsUnchanged() throws IOException {
        assertEquals("\"01ff\"", vectorAsString(VectorData.fromBytes(new byte[] { 1, -1 }), BASE64_PARAMS));
        assertEquals("\"P4AAAA==\"", vectorAsString(VectorData.fromStringVector("P4AAAA=="), BASE64_PARAMS));
        assertEquals("\"\"", vectorAsString(VectorData.fromFloats(new float[0]), BASE64_PARAMS));
    }

    private static String vectorAsString(VectorData vector, ToXContent.Params params) throws IOException {
        try (var builder = JsonXContent.contentBuilder()) {
            vector.toXContent(builder, params);
            return Strings.toString(builder);
        }
    }

    public void testThrowsIfBothVectorsAreNull() {
        IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, () -> new VectorData(null, null, null));
        assertThat(
            ex.getMessage(),
            containsString("please supply exactly one of a float vector, byte vector, or encoded (hex/base64) vector")
        );
    }

    public void testThrowsIfBothVectorsAreNonNull() {
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> new VectorData(new float[] { 0f }, new byte[] { 1 }, null)
        );
        assertThat(
            ex.getMessage(),
            containsString("please supply exactly one of a float vector, byte vector, or encoded (hex/base64) vector")
        );
    }

    public void testShouldCorrectlyConvertByteToFloatIfExplicitlyRequested() {
        byte[] byteVector = new byte[] { 1, 2, -127 };
        float[] expected = new float[] { 1f, 2f, -127f };

        VectorData vectorData = VectorData.fromBytes(byteVector);
        float[] actual = vectorData.asFloatVector();
        assertArrayEquals(expected, actual, DELTA);
    }

    public void testShouldThrowForDecimalsWhenConvertingToByte() {
        float[] vec = new float[] { 1f, 2f, 3.1f };

        VectorData vectorData = VectorData.fromFloats(vec);
        expectThrows(IllegalArgumentException.class, vectorData::asByteVector);
    }

    public void testShouldThrowForOutsideRangeWhenConvertingToByte() {
        float[] vec = new float[] { 1f, 2f, 200f };

        VectorData vectorData = VectorData.fromFloats(vec);
        expectThrows(IllegalArgumentException.class, vectorData::asByteVector);
    }

    public void testEqualsAndHashCode() {
        VectorData v1 = VectorData.fromFloats(new float[] { 1, 2, 3 });
        VectorData v2 = VectorData.fromBytes(new byte[] { 1, 2, 3 });
        assertNotEquals(v1, v2);
        assertNotEquals(v1.hashCode(), v2.hashCode());

        VectorData v3 = VectorData.fromBytes(new byte[] { 1, 2, 3 });
        assertEquals(v2, v3);
        assertEquals(v2.hashCode(), v3.hashCode());
    }

    public void testParseHexCorrectly() throws IOException {
        byte[] expected = new byte[] { 64, 10, -30, 10 };
        String toParse = "\"400ae20a\"";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            DenseVectorFieldType fieldType = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                ElementType.BYTE,
                expected.length,
                false,
                VectorSimilarity.L2_NORM,
                null,
                Collections.emptyMap(),
                false
            );
            VectorData resolved = fieldType.resolveQueryVector(parsed);
            assertArrayEquals(expected, resolved.asByteVector());
        }
    }

    public void testParseFloatArray() throws IOException {
        float[] expected = new float[] { 1f, -1f, .1f };
        String toParse = "[1.0, -1.0, 0.1]";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            assertArrayEquals(expected, parsed.asFloatVector(), DELTA);
        }
    }

    public void testParseBase64FloatVector() throws IOException {
        float[] expected = new float[] { 0.1f, 0.2f, 0.3f };
        String encoded = encodeToBase64(expected);
        String toParse = "\"" + encoded + "\"";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            assertTrue(parsed.isStringVector());
            DenseVectorFieldType fieldType = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                ElementType.FLOAT,
                expected.length,
                false,
                VectorSimilarity.L2_NORM,
                null,
                Collections.emptyMap(),
                false
            );
            VectorData resolved = fieldType.resolveQueryVector(parsed);
            assertArrayEquals(expected, resolved.asFloatVector(), DELTA);
        }
    }

    public void testParseHexByteVectorForFloatField() throws IOException {
        float[] expected = new float[] { 64f, 10f, -30f };
        String toParse = "\"400ae2\"";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            DenseVectorFieldType fieldType = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                ElementType.FLOAT,
                expected.length,
                false,
                VectorSimilarity.L2_NORM,
                null,
                Collections.emptyMap(),
                false
            );
            VectorData resolved = fieldType.resolveQueryVector(parsed);
            assertArrayEquals(expected, resolved.asFloatVector(), DELTA);
        }
    }

    public void testParseHexFloatBytesRejectedForFloatField() throws IOException {
        float[] floats = new float[] { 1.0f, 2.0f, 3.0f };
        String toParse = "\"" + encodeToHexBytes(floats) + "\"";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            DenseVectorFieldType fieldType = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                ElementType.FLOAT,
                floats.length,
                false,
                VectorSimilarity.L2_NORM,
                null,
                Collections.emptyMap(),
                false
            );
            IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, () -> fieldType.resolveQueryVector(parsed));
            assertThat(ex.getMessage(), containsString("different number of dimensions"));
        }
    }

    public void testParseBase64InvalidEncoding() throws IOException {
        String toParse = "\"not-valid-base64!!!\"";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            DenseVectorFieldType fieldType = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                ElementType.FLOAT,
                3,
                false,
                VectorSimilarity.L2_NORM,
                null,
                Collections.emptyMap(),
                false
            );
            IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, () -> fieldType.resolveQueryVector(parsed));
            assertThat(ex.getMessage(), containsString("must be a valid base64 or hex string"));
        }
    }

    public void testParseByteArray() throws IOException {
        byte[] expected = new byte[] { 64, 10, -30, 10 };
        String toParse = "[64,10,-30,10]";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            assertArrayEquals(expected, parsed.asByteVector());
        }
    }

    public void testByteThrowsForOutsideRange() throws IOException {
        String toParse = "[1000]";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, parsed::asByteVector);
            assertThat(ex.getMessage(), containsString("vectors only support integers between [-128, 127]"));
        }
    }

    public void testAsByteThrowsForDecimals() throws IOException {
        String toParse = "[0.1]";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            IllegalArgumentException ex = expectThrows(IllegalArgumentException.class, parsed::asByteVector);
            assertThat(ex.getMessage(), containsString("vectors only support non-decimal values but found decimal value"));
        }
    }

    public void testParseSingleNumber() throws IOException {
        float[] expected = new float[] { 0.1f };
        String toParse = "0.1";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            VectorData parsed = VectorData.parseXContent(parser);
            assertArrayEquals(expected, parsed.asFloatVector(), DELTA);
        }
    }

    public void testParseThrowsForUnknown() throws IOException {
        String unknown = "{\"foo\":\"bar\"}";
        try (
            XContentParser parser = XContentHelper.createParser(
                XContentParserConfiguration.EMPTY,
                new BytesArray(unknown),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            ParsingException ex = expectThrows(ParsingException.class, () -> VectorData.parseXContent(parser));
            assertThat(ex.getMessage(), containsString("Unknown type [" + XContentParser.Token.START_OBJECT + "] for parsing vector"));
        }
    }

    public void testFailForUnknownArrayValue() throws IOException {
        String toParse = "[0.1, true]";
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(
                XContentParserConfiguration.EMPTY,
                new BytesArray(toParse),
                XContentType.JSON
            )
        ) {
            parser.nextToken();
            ParsingException ex = expectThrows(ParsingException.class, () -> VectorData.parseXContent(parser));
            assertThat(ex.getMessage(), containsString("Type [" + XContentParser.Token.VALUE_BOOLEAN + "] not supported for query vector"));
        }
    }

    private static String encodeToBase64(float[] vector) {
        ByteBuffer buffer = ByteBuffer.allocate(vector.length * Float.BYTES).order(ByteOrder.BIG_ENDIAN);
        for (float value : vector) {
            buffer.putFloat(value);
        }
        return Base64.getEncoder().encodeToString(buffer.array());
    }

    private static String encodeToHexBytes(float[] vector) {
        ByteBuffer buffer = ByteBuffer.allocate(vector.length * Float.BYTES).order(ByteOrder.BIG_ENDIAN);
        for (float value : vector) {
            buffer.putFloat(value);
        }
        return HexFormat.of().formatHex(buffer.array());
    }
}
