/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarityFunctionConfig;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression.PushedBlockLoaderExpression;
import org.elasticsearch.xpack.esql.stats.DisabledSearchStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.Collections;
import java.util.List;
import java.util.function.BiFunction;

/**
 * Unit tests for {@link VectorSimilarityFunction#tryPushToFieldLoading}: query vectors that cannot be losslessly
 * represented as signed bytes must skip pushdown rather than silently narrowing, and {@link Hamming} must not push
 * down to float-element fields.
 */
public class VectorSimilarityPushdownTests extends ESTestCase {

    private static final String FIELD = "vec";

    private static DenseVectorFieldMapper.DenseVectorFieldType fieldType(ElementType elementType) {
        int dims = elementType == ElementType.BIT ? 3 * Byte.SIZE : 3;
        return new DenseVectorFieldMapper.DenseVectorFieldType(
            FIELD,
            IndexVersion.current(),
            elementType,
            dims,
            true,
            DenseVectorFieldMapper.VectorSimilarity.L2_NORM,
            null,
            Collections.emptyMap(),
            false
        );
    }

    /**
     * {@link SearchStats} that reports every field as an indexed dense_vector of the given element type. A small subclass of the
     * real {@link DisabledSearchStats} is used because no real index is available in a unit test.
     */
    private static SearchStats statsFor(ElementType elementType) {
        MappedFieldType fieldType = fieldType(elementType);
        return new DisabledSearchStats() {
            @Override
            public boolean isIndexed(FieldAttribute.FieldName field) {
                return true;
            }

            @Override
            public MappedFieldType fieldType(FieldAttribute.FieldName name) {
                return fieldType;
            }
        };
    }

    private static final BiFunction<Expression, Expression, VectorSimilarityFunction> DOT_PRODUCT = (l, r) -> new DotProduct(
        Source.EMPTY,
        l,
        r
    );
    private static final BiFunction<Expression, Expression, VectorSimilarityFunction> HAMMING = (l, r) -> new Hamming(Source.EMPTY, l, r);

    private static FieldAttribute field() {
        return new FieldAttribute(
            Source.EMPTY,
            FIELD,
            new EsField(FIELD, DataType.DENSE_VECTOR, Collections.emptyMap(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }

    private static Literal vector(Float... values) {
        return new Literal(Source.EMPTY, List.of(values), DataType.DENSE_VECTOR);
    }

    private static PushedBlockLoaderExpression push(
        BiFunction<Expression, Expression, VectorSimilarityFunction> function,
        ElementType elementType,
        Literal literal
    ) {
        return push(function, elementType, literal, false);
    }

    private static PushedBlockLoaderExpression push(
        BiFunction<Expression, Expression, VectorSimilarityFunction> function,
        ElementType elementType,
        Literal literal,
        boolean literalOnLeft
    ) {
        Expression expr = literalOnLeft ? function.apply(literal, field()) : function.apply(field(), literal);
        return ((VectorSimilarityFunction) expr).tryPushToFieldLoading(statsFor(elementType));
    }

    public void testDotProductByteAndBitOutOfRangeSkipsPushdown() {
        ElementType type = randomFrom(ElementType.BYTE, ElementType.BIT);
        assertNull(push(DOT_PRODUCT, type, vector(256f, 1f, 2f)));
        assertNull(push(DOT_PRODUCT, type, vector(128f, 1f, 2f)));
        assertNull(push(DOT_PRODUCT, type, vector(-129f, 1f, 2f)));
        assertNull(push(DOT_PRODUCT, type, vector(256f, 1f, 2f), true));
    }

    public void testDotProductByteAndBitDecimalAndNonFiniteSkipPushdown() {
        ElementType type = randomFrom(ElementType.BYTE, ElementType.BIT);
        assertNull(push(DOT_PRODUCT, type, vector(1.5f, 1f, 2f)));
        assertNull(push(DOT_PRODUCT, type, vector(Float.NaN, 1f, 2f)));
        assertNull(push(DOT_PRODUCT, type, vector(Float.POSITIVE_INFINITY, 1f, 2f)));
        assertNull(push(DOT_PRODUCT, type, vector(Float.NEGATIVE_INFINITY, 1f, 2f)));
    }

    public void testDotProductByteAndBitValidVectorPushesDown() {
        ElementType type = randomFrom(ElementType.BYTE, ElementType.BIT);
        boolean literalOnLeft = randomBoolean();
        PushedBlockLoaderExpression pushed = push(DOT_PRODUCT, type, vector(-128f, 2f, 127f), literalOnLeft);
        assertNotNull(pushed);
        VectorSimilarityFunctionConfig config = (VectorSimilarityFunctionConfig) pushed.config();
        assertArrayEquals(new byte[] { -128, 2, 127 }, config.vectorAsBytes());
    }

    public void testDotProductFloatAndBFloat16PushDownAnyFloatVector() {
        ElementType type = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        PushedBlockLoaderExpression pushed = push(DOT_PRODUCT, type, vector(256.5f, -129.25f, 0f));
        assertNotNull(pushed);
        VectorSimilarityFunctionConfig config = (VectorSimilarityFunctionConfig) pushed.config();
        assertArrayEquals(new float[] { 256.5f, -129.25f, 0f }, config.vector(), 0f);
    }

    public void testHammingByteAndBitOutOfRangeSkipsPushdown() {
        ElementType type = randomFrom(ElementType.BYTE, ElementType.BIT);
        assertNull(push(HAMMING, type, vector(128f, 1f, 2f)));
        assertNull(push(HAMMING, type, vector(200f, 1f, 2f)));
        assertNull(push(HAMMING, type, vector(456f, 1f, 2f)));
        assertNull(push(HAMMING, type, vector(-129f, 1f, 2f)));
        assertNull(push(HAMMING, type, vector(200f, 1f, 2f), true));
    }

    public void testHammingByteAndBitDecimalAndNonFiniteSkipPushdown() {
        ElementType type = randomFrom(ElementType.BYTE, ElementType.BIT);
        assertNull(push(HAMMING, type, vector(1.5f, 1f, 2f)));
        assertNull(push(HAMMING, type, vector(Float.NaN, 1f, 2f)));
        assertNull(push(HAMMING, type, vector(Float.POSITIVE_INFINITY, 1f, 2f)));
        assertNull(push(HAMMING, type, vector(Float.NEGATIVE_INFINITY, 1f, 2f)));
    }

    public void testHammingByteAndBitValidVectorPushesDown() {
        ElementType type = randomFrom(ElementType.BYTE, ElementType.BIT);
        boolean literalOnLeft = randomBoolean();
        PushedBlockLoaderExpression pushed = push(HAMMING, type, vector(-128f, 1f, 127f), literalOnLeft);
        assertNotNull(pushed);
        VectorSimilarityFunctionConfig config = (VectorSimilarityFunctionConfig) pushed.config();
        assertArrayEquals(new byte[] { -128, 1, 127 }, config.vectorAsBytes());
    }

    public void testHammingOnFloatAndBFloat16SkipsPushdown() {
        ElementType type = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        assertNull(push(HAMMING, type, vector(1f, 2f, 3f)));
    }

    public void testSupportsBlockLoaderConfigMatchesVectorRepresentation() {
        VectorSimilarityFunctionConfig floatConfig = new VectorSimilarityFunctionConfig(
            DotProduct.SIMILARITY_FUNCTION,
            new float[] { 1f, 2f, 3f }
        );
        VectorSimilarityFunctionConfig byteConfig = new VectorSimilarityFunctionConfig(
            DotProduct.SIMILARITY_FUNCTION,
            new byte[] { 1, 2, 3 }
        );
        VectorSimilarityFunctionConfig hammingFloatConfig = new VectorSimilarityFunctionConfig(
            Hamming.SIMILARITY_FUNCTION,
            new float[] { 1f, 2f, 3f }
        );
        VectorSimilarityFunctionConfig hammingByteConfig = new VectorSimilarityFunctionConfig(
            Hamming.SIMILARITY_FUNCTION,
            new byte[] { 1, 2, 3 }
        );

        for (ElementType floatType : List.of(ElementType.FLOAT, ElementType.BFLOAT16)) {
            var ft = fieldType(floatType);
            assertTrue(ft.supportsBlockLoaderConfig(floatConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
            assertFalse(ft.supportsBlockLoaderConfig(byteConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
            assertFalse(ft.supportsBlockLoaderConfig(hammingFloatConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
            assertFalse(ft.supportsBlockLoaderConfig(hammingByteConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
        }

        for (ElementType byteType : List.of(ElementType.BYTE, ElementType.BIT)) {
            var ft = fieldType(byteType);
            assertFalse(ft.supportsBlockLoaderConfig(floatConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
            assertTrue(ft.supportsBlockLoaderConfig(byteConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
            assertFalse(ft.supportsBlockLoaderConfig(hammingFloatConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
            assertTrue(ft.supportsBlockLoaderConfig(hammingByteConfig, MappedFieldType.FieldExtractPreference.DOC_VALUES));
        }
    }
}
