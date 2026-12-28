/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.DenseVectorFieldType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarity;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarityFunctionConfig;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute.FieldName;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression.PushedBlockLoaderExpression;
import org.elasticsearch.xpack.esql.stats.DisabledSearchStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.instanceOf;

/**
 * Tests pushing a vector similarity function down to field loading when the query vector has one element.
 * <p>
 * ES|QL turns a one-element vector such as {@code [0.5]} into a single {@link Float}, not a {@link List}.
 * The pushdown used to cast that value to a {@link List} and failed with a {@link ClassCastException}.
 * <p>
 * All similarity functions share the same pushdown code, so these tests only use {@link CosineSimilarity}.
 */
public class VectorSimilaritySingleDimensionPushdownTests extends ESTestCase {

    private static final FieldAttribute VECTOR_FIELD = new FieldAttribute(
        Source.EMPTY,
        "dense_vector",
        new EsField("dense_vector", DataType.DENSE_VECTOR, Collections.emptyMap(), true, EsField.TimeSeriesFieldType.NONE)
    );

    private static final SearchStats INDEXED_STATS = new DisabledSearchStats() {
        @Override
        public boolean isIndexed(FieldName field) {
            return true;
        }
    };

    public void testSingleElementVectorWithLiteralAsSecondValue() {
        float value = randomFloat();
        assertSingleElementVectorIsPushedDown(new CosineSimilarity(Source.EMPTY, VECTOR_FIELD, singleElementLiteral(value)), value);
    }

    public void testSingleElementVectorWithLiteralAsFirstValue() {
        float value = randomFloat();
        assertSingleElementVectorIsPushedDown(new CosineSimilarity(Source.EMPTY, singleElementLiteral(value), VECTOR_FIELD), value);
    }

    /**
     * With a real {@code float} dense_vector field type the one-element literal is pushed down as a {@code float[]}.
     */
    public void testSingleElementVectorOnFloatFieldType() {
        float value = randomFloat();
        PushedBlockLoaderExpression pushed = pushDownDenseVector(ElementType.FLOAT, value);
        assertNotNull(pushed);
        assertThat(pushed.config(), instanceOf(VectorSimilarityFunctionConfig.class));
        assertArrayEquals(new float[] { value }, ((VectorSimilarityFunctionConfig) pushed.config()).vector(), 0.0f);
    }

    /**
     * With a real {@code byte} dense_vector field type the one-element literal is pushed down as a {@code byte[]}.
     */
    public void testSingleElementVectorOnByteFieldType() {
        byte value = (byte) randomIntBetween(Byte.MIN_VALUE, Byte.MAX_VALUE);
        PushedBlockLoaderExpression pushed = pushDownDenseVector(ElementType.BYTE, value);
        assertNotNull(pushed);
        assertThat(pushed.config(), instanceOf(VectorSimilarityFunctionConfig.class));
        assertArrayEquals(new byte[] { value }, ((VectorSimilarityFunctionConfig) pushed.config()).vectorAsBytes());
    }

    /**
     * If the literal is not a number or a list, it cannot be a vector. The function is then not pushed down
     * and the query does not fail.
     */
    public void testUnsupportedLiteralIsNotPushedDown() {
        Literal literal = new Literal(Source.EMPTY, new BytesRef("not a vector"), DataType.KEYWORD);
        assertNull(new CosineSimilarity(Source.EMPTY, VECTOR_FIELD, literal).tryPushToFieldLoading(INDEXED_STATS));
    }

    public void testMultiDimensionListLiteralControl() {
        List<Float> dimensions = randomList(2, 2, ESTestCase::randomFloat);
        Literal literal = new Literal(Source.EMPTY, dimensions, DataType.DENSE_VECTOR);
        PushedBlockLoaderExpression pushed = new CosineSimilarity(Source.EMPTY, VECTOR_FIELD, literal).tryPushToFieldLoading(INDEXED_STATS);
        assertNotNull(pushed);
        assertThat(pushed.config(), instanceOf(VectorSimilarityFunctionConfig.class));
        float[] result = ((VectorSimilarityFunctionConfig) pushed.config()).vector();
        for (int i = 0; i < dimensions.size(); i++) {
            assertEquals(dimensions.get(i), result[i], 0.0f);
        }
    }

    private static Literal singleElementLiteral(float value) {
        return new Literal(Source.EMPTY, value, DataType.DENSE_VECTOR);
    }

    private static void assertSingleElementVectorIsPushedDown(VectorSimilarityFunction function, float value) {
        PushedBlockLoaderExpression pushed = function.tryPushToFieldLoading(INDEXED_STATS);
        assertNotNull("a one-element vector must still be pushed down", pushed);
        assertSame(VECTOR_FIELD, pushed.field());
        assertThat(pushed.config(), instanceOf(VectorSimilarityFunctionConfig.class));
        assertArrayEquals(new float[] { value }, ((VectorSimilarityFunctionConfig) pushed.config()).vector(), 0.0f);
    }

    /**
     * Pushes down a one-element vector against stats that report a real dense_vector field type.
     */
    private static PushedBlockLoaderExpression pushDownDenseVector(ElementType elementType, float value) {
        SearchStats stats = new DisabledSearchStats() {
            @Override
            public boolean isIndexed(FieldName field) {
                return true;
            }

            @Override
            public MappedFieldType fieldType(FieldName name) {
                return new DenseVectorFieldType(
                    name.string(),
                    IndexVersion.current(),
                    elementType,
                    1,
                    true,
                    VectorSimilarity.COSINE,
                    null,
                    Map.of(),
                    false
                );
            }
        };
        Literal literal = new Literal(Source.EMPTY, value, DataType.DENSE_VECTOR);
        return new CosineSimilarity(Source.EMPTY, VECTOR_FIELD, literal).tryPushToFieldLoading(stats);
    }
}
