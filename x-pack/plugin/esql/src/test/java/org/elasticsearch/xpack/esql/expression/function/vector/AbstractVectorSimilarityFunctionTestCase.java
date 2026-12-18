/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import com.carrotsearch.randomizedtesting.annotations.Name;

import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

public abstract class AbstractVectorSimilarityFunctionTestCase extends AbstractVectorTestCase {

    protected AbstractVectorSimilarityFunctionTestCase(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        this.testCase = testCaseSupplier.get();
    }

    public abstract String getBaseEvaluatorName();

    protected static Iterable<Object[]> similarityParameters(
        String className,
        DenseVectorFieldMapper.SimilarityFunction similarityFunction
    ) {
        return similarityParameters(className, similarityFunction, AbstractVectorTestCase::randomDenseVector);
    }

    /**
     * @param vectorGenerator creates a random vector with the given number of dimensions, for functions that only accept
     *                        a restricted set of values
     */
    protected static Iterable<Object[]> similarityParameters(
        String className,
        DenseVectorFieldMapper.SimilarityFunction similarityFunction,
        IntFunction<List<Float>> vectorGenerator
    ) {
        List<TestCaseSupplier> suppliers = new ArrayList<>();

        // Basic test with two dense vectors
        suppliers.add(new TestCaseSupplier(List.of(DENSE_VECTOR, DENSE_VECTOR), () -> {
            int dimensions = between(64, 128);
            List<Float> left = vectorGenerator.apply(dimensions);
            List<Float> right = vectorGenerator.apply(dimensions);
            float[] leftArray = listToFloatArray(left);
            float[] rightArray = listToFloatArray(right);
            double expected = similarityFunction.calculateSimilarity(leftArray, rightArray);
            double delta = BASE_DELTA * dimensions;

            String evaluatorName = className
                + "Evaluator["
                + "left=ExpressionVectorProvider[expressionEvaluator=[Attribute[channel=0]]], "
                + "right=ExpressionVectorProvider[expressionEvaluator=[Attribute[channel=1]]]"
                + "]";

            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(left, DENSE_VECTOR, "vector1"),
                    new TestCaseSupplier.TypedData(right, DENSE_VECTOR, "vector2")
                ),
                evaluatorName,
                DOUBLE,
                closeTo(expected, delta) // Random vectors should have cosine similarity close to 0
            );
        }));

        // Basic test with NULL left argument
        suppliers.add(new TestCaseSupplier(List.of(NULL, DENSE_VECTOR), () -> {
            int dimensions = between(64, 128);
            List<Float> left = null;
            List<Float> right = vectorGenerator.apply(dimensions);

            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(left, NULL, "vector1"),
                    new TestCaseSupplier.TypedData(right, DENSE_VECTOR, "vector2")
                ),
                "LiteralsEvaluator[lit=null]",
                DOUBLE,
                equalTo(null) // Random vectors should have cosine similarity close to 0
            );
        }));

        // Basic test with NULL right argument
        suppliers.add(new TestCaseSupplier(List.of(DENSE_VECTOR, NULL), () -> {
            int dimensions = between(64, 128);
            List<Float> left = vectorGenerator.apply(dimensions);
            ;
            List<Float> right = null;

            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(left, DENSE_VECTOR, "vector1"),
                    new TestCaseSupplier.TypedData(right, NULL, "vector2")
                ),
                "LiteralsEvaluator[lit=null]",
                DOUBLE,
                equalTo(null) // Random vectors should have cosine similarity close to 0
            );
        }));

        return parameterSuppliersFromTypedData(suppliers);
    }

    public final void testEvaluatorToStringWhenOneVectorIsLiteral() {
        Expression literal = buildLiteralExpression(testCase).children().getFirst();
        Expression field = buildFieldExpression(testCase).children().getLast();
        var expression = build(testCase.getSource(), List.of(literal, field));
        assumeTrue("Can't build evaluator", testCase.canBuildEvaluator());
        var factory = evaluator(expression);
        final String evaluatorNameWithoutNulls = getBaseEvaluatorName()
            + "Evaluator"
            + "[left=ConstantVectorProvider[vector="
            + testCase.getData().getFirst().getValue()
            + "],"
            + " right=ExpressionVectorProvider[expressionEvaluator=[Attribute[channel=0]]]]";

        final String evaluatorNameWithNulls = "LiteralsEvaluator[lit=null]";

        try (ExpressionEvaluator ev = factory.get(driverContext())) {
            if (testCase.getExpectedBuildEvaluatorWarnings() != null) {
                assertWarnings(testCase.getExpectedBuildEvaluatorWarnings());
            }
            String evaluatorName = (literal.dataType() == NULL || field.dataType() == NULL)
                ? evaluatorNameWithNulls
                : evaluatorNameWithoutNulls;

            assertThat(ev.toString(), equalTo(evaluatorName));
        }
    }

    public final void testFactoryToStringWhenOneVectorIsLiteral() {

        Expression literal = buildLiteralExpression(testCase).children().getFirst();
        Expression field = buildFieldExpression(testCase).children().getLast();
        var expression = build(testCase.getSource(), List.of(literal, field));
        assumeTrue("Can't build evaluator", testCase.canBuildEvaluator());
        var factory = evaluator(expression);
        if (testCase.getExpectedBuildEvaluatorWarnings() != null) {
            assertWarnings(testCase.getExpectedBuildEvaluatorWarnings());
        }
        final String evaluatorNameWithoutNulls = getBaseEvaluatorName()
            + "Evaluator"
            + "[left=ConstantVectorProvider[vector="
            + testCase.getData().getFirst().getValue()
            + "],"
            + " right=ExpressionVectorProvider[expressionEvaluator=[Attribute[channel=0]]]]";

        final String evaluatorNameWithNulls = "LiteralsEvaluator[lit=null]";

        String evaluatorName = (literal.dataType() == NULL || field.dataType() == NULL)
            ? evaluatorNameWithNulls
            : evaluatorNameWithoutNulls;
        assertThat(factory.toString(), equalTo(evaluatorName));
    }
}
