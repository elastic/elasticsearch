/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Which calls of a vector similarity function a field loader evaluates.
 */
public class VectorSimilarityPushdownTests extends ESTestCase {
    private final EsqlTestUtils.TestSearchStats stats = new EsqlTestUtils.TestSearchStats();
    private final FieldAttribute field = EsqlTestUtils.getFieldAttribute("vec", DataType.DENSE_VECTOR);

    public void testVectorLiteral() {
        Literal query = new Literal(Source.EMPTY, List.of(0.5f, 1.5f), DataType.DENSE_VECTOR);
        var pushed = new CosineSimilarity(Source.EMPTY, field, query).tryPushToFieldLoading(stats);
        assertThat(pushed.field(), sameInstance(field));
    }

    /** A vector of one dimension reaches the function as a single number. */
    public void testOneDimensionLiteral() {
        Literal query = new Literal(Source.EMPTY, 0.5f, DataType.DENSE_VECTOR);
        var pushed = new CosineSimilarity(Source.EMPTY, field, query).tryPushToFieldLoading(stats);
        assertThat(pushed.field(), sameInstance(field));
    }

    public void testNullLiteralIsNotPushed() {
        Literal query = new Literal(Source.EMPTY, null, DataType.DENSE_VECTOR);
        assertThat(new CosineSimilarity(Source.EMPTY, field, query).tryPushToFieldLoading(stats), nullValue());
    }
}
