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

import static org.hamcrest.Matchers.containsString;

/**
 * Unit tests for {@link VectorSimilarityFunction#tryPushToFieldLoading}: query vectors pushed down to byte-element fields
 * must be validated rather than silently narrowed, and Hamming on float fields must fail with a client error.
 */
public class VectorSimilarityPushdownTests extends ESTestCase {

    private static final String FIELD = "vec";

    /**
     * {@link SearchStats} that reports every field as an indexed dense_vector of the given element type. A small subclass of the
     * real {@link DisabledSearchStats} is used because no real index is available in a unit test.
     */
    private static SearchStats statsFor(ElementType elementType) {
        MappedFieldType fieldType = new DenseVectorFieldMapper.DenseVectorFieldType(
            FIELD,
            IndexVersion.current(),
            elementType,
            3,
            true,
            DenseVectorFieldMapper.VectorSimilarity.L2_NORM,
            null,
            Collections.emptyMap(),
            false
        );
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
        return function.apply(field(), literal).tryPushToFieldLoading(statsFor(elementType));
    }

    public void testDotProductByteOutOfRangeThrows() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> push(DOT_PRODUCT, ElementType.BYTE, vector(256f, 1f, 2f))
        );
        assertThat(e.getMessage(), containsString("[-128, 127]"));
    }

    public void testDotProductByteDecimalThrows() {
        expectThrows(IllegalArgumentException.class, () -> push(DOT_PRODUCT, ElementType.BYTE, vector(1.5f, 1f, 2f)));
    }

    public void testDotProductByteValidVectorPushesDown() {
        PushedBlockLoaderExpression pushed = push(DOT_PRODUCT, ElementType.BYTE, vector(1f, 2f, 3f));
        assertNotNull(pushed);
        VectorSimilarityFunctionConfig config = (VectorSimilarityFunctionConfig) pushed.config();
        assertArrayEquals(new byte[] { 1, 2, 3 }, config.vectorAsBytes());
    }

    public void testHammingByteAbove127KeepsBitPattern() {
        PushedBlockLoaderExpression pushed = push(HAMMING, ElementType.BYTE, vector(200f, 1f, 2f));
        assertNotNull(pushed);
        VectorSimilarityFunctionConfig config = (VectorSimilarityFunctionConfig) pushed.config();
        assertArrayEquals(new byte[] { -56, 1, 2 }, config.vectorAsBytes());
    }

    public void testHammingByteOutOfRangeThrows() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> push(HAMMING, ElementType.BYTE, vector(456f, 1f, 2f))
        );
        assertThat(e.getMessage(), containsString("456"));
    }

    public void testHammingByteDecimalThrows() {
        expectThrows(IllegalArgumentException.class, () -> push(HAMMING, ElementType.BYTE, vector(1.5f, 1f, 2f)));
    }

    public void testHammingOnFloatFieldFailsWithClientError() {
        ElementType type = randomFrom(ElementType.FLOAT, ElementType.BFLOAT16);
        PushedBlockLoaderExpression pushed = push(HAMMING, type, vector(1f, 2f, 3f));
        assertNotNull(pushed);
        VectorSimilarityFunctionConfig config = (VectorSimilarityFunctionConfig) pushed.config();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> config.similarityFunction().calculateSimilarity(new float[] { 1, 2, 3 }, new float[] { 1, 2, 3 })
        );
        assertThat(e.getMessage(), containsString("not supported for float vectors"));
    }
}
