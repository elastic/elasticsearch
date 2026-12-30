/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.fulltext.AbstractRuntimeSearchEvaluatorTests;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Runs the filter and the scorer that a runtime {@link Knn} builds from the same options, so that they cannot be given different
 * similarity thresholds without a test noticing. {@link KnnRuntimeTests} calls the methods that the evaluators wrap, and does not
 * go through the factories that pass the options to them.
 * <p>
 * The query vector is {@code [1, 0]} and the cosine similarity of the two rows to it is 1 and 0, which normalize to relevance scores
 * of 1.0 and 0.5. A {@code similarity} of 0.6 normalizes to 0.8, so only the first row is at least as similar.
 */
public class KnnRuntimeScorerTests extends AbstractRuntimeSearchEvaluatorTests {

    public void testFilterAndScorerApplyTheSameSimilarityThreshold() {
        Knn knn = knn(mapOptions("similarity", "0.6"));
        assertThat(evaluate(knn, KnnRuntimeScorerTests::vectors), equalTo(new Boolean[] { true, false }));
        assertThat(score(knn, KnnRuntimeScorerTests::vectors), equalTo(new Double[] { 1.0, 0.0 }));
    }

    /** The row that the filter matches is boosted, and the boost does not take the other row over the threshold. */
    public void testBoostIsAppliedAfterTheSimilarityThreshold() {
        Knn knn = knn(mapOptions("similarity", "0.6", "boost", "2.0"));
        assertThat(evaluate(knn, KnnRuntimeScorerTests::vectors), equalTo(new Boolean[] { true, false }));
        assertThat(score(knn, KnnRuntimeScorerTests::vectors), equalTo(new Double[] { 2.0, 0.0 }));
    }

    public void testWithoutASimilarityThresholdEveryRowKeepsItsScore() {
        Knn knn = knn(null);
        assertThat(evaluate(knn, KnnRuntimeScorerTests::vectors), equalTo(new Boolean[] { true, true }));
        assertThat(score(knn, KnnRuntimeScorerTests::vectors), equalTo(new Double[] { 1.0, 0.5 }));
    }

    private static Knn knn(MapExpression options) {
        ReferenceAttribute vector = new ReferenceAttribute(Source.EMPTY, "vector", DataType.DENSE_VECTOR);
        Knn knn = new Knn(Source.EMPTY, vector, new Literal(Source.EMPTY, List.of(1.0f, 0.0f), DataType.DENSE_VECTOR), options);
        assertTrue("expected a runtime search, not a pushed-down query", knn.isRuntimeSearch());
        return knn;
    }

    /** The vectors {@code [1, 0]} and {@code [0, 1]}. */
    private static Block vectors(BlockFactory factory) {
        try (FloatBlock.Builder builder = factory.newFloatBlockBuilder(2)) {
            builder.beginPositionEntry().appendFloat(1.0f).appendFloat(0.0f).endPositionEntry();
            builder.beginPositionEntry().appendFloat(0.0f).appendFloat(1.0f).endPositionEntry();
            return builder.build();
        }
    }
}
