/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.FunctionName;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

@FunctionName("v_hamming")
public class HammingTests extends AbstractVectorSimilarityFunctionTestCase {

    public HammingTests(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        super(testCaseSupplier);
    }

    @Override
    public String getBaseEvaluatorName() {
        return Hamming.class.getSimpleName();
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        return similarityParameters(
            Hamming.class.getSimpleName(),
            Hamming.EVALUATOR_SIMILARITY_FUNCTION,
            HammingTests::randomHammingVector
        );
    }

    /**
     * Hamming only accepts signed byte integers in [-128, 127]; {@code randomDenseVector} produces floats in [0, 1) which are not valid.
     */
    private static List<Float> randomHammingVector(int dimensions) {
        List<Float> vector = new ArrayList<>(dimensions);
        for (int i = 0; i < dimensions; i++) {
            vector.add((float) between(Byte.MIN_VALUE, Byte.MAX_VALUE));
        }
        return vector;
    }

    @Override
    protected Expression build(Source source, List<Expression> args) {
        return new Hamming(source, args.get(0), args.get(1));
    }
}
