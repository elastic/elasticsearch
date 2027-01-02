/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.aggregation.Aggregator;
import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.GroupingAggregatorEvaluationContext;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.SeenGroupIds;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.OnlySurrogateExpression;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.FoldNull;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceStatsFilteredOrNullAggWithEval;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteSurrogateAggregations;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteSurrogateExpressions;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.SubstituteTransportVersionAwareExpressions;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.ToAggregator;
import org.junit.AssumptionViolatedException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.oneOf;
import static org.hamcrest.Matchers.startsWith;

/**
 * Base class for aggregation tests.
 */
public abstract class AbstractAggregationTestCase extends AbstractFunctionTestCase {
    private static final int MAX_GROUP_COUNT = 1000;
    /**
     * Upper bound on the input bytes summed over all groups. It is a small fraction of the 512mb test heap, so even an
     * aggregation that keeps every value stays far below the breaker, while the largest current inputs, under 1mb of
     * long strings, still get at least 16 groups.
     */
    private static final long GROUPED_INPUT_BYTES_BUDGET = ByteSizeValue.ofMb(16).getBytes();

    /**
     * Converts a list of aggregation test cases into a list of parameter suppliers.
     * Also, adds a default set of extra test cases.
     * <p>
     *     Use if possible, as this method may get updated with new checks in the future.
     * </p>
     */
    protected static Iterable<Object[]> parameterSuppliersFromTypedDataWithDefaultChecks(List<TestCaseSupplier> suppliers) {
        return parameterSuppliersFromTypedDataWithDefaultChecks(suppliers, NullTypeExpectation.OUTPUT_BECOMES_NULL);
    }

    protected static Iterable<Object[]> parameterSuppliersFromTypedDataWithDefaultChecks(
        List<TestCaseSupplier> suppliers,
        NullTypeExpectation nullTypeExpectation
    ) {
        List<TestCaseSupplier> randomized = randomizeBytesRefsOffset(suppliers);
        return parameterSuppliersFromTypedData(withNoRowsExpectingNull(withNullTypedInputExpectingNull(randomized, nullTypeExpectation)));
    }

    /**
     * How an aggregation's output type reacts to a {@code NULL}-typed input column, as injected by
     * {@code SET unmapped_fields="nullify"} for fields missing from all indices.
     */
    public enum NullTypeExpectation {
        /** Output type follows the input, so a NULL-typed input yields a NULL-typed output. The common case. */
        OUTPUT_BECOMES_NULL,
        /** Output type is fixed by the function regardless of input type, e.g. PERCENTILE is always DOUBLE. */
        OUTPUT_KEEPS_TYPE
    }

    /**
     * Adds a test case with no rows, expecting null, to the list of suppliers.
     */
    protected static List<TestCaseSupplier> withNoRowsExpectingNull(List<TestCaseSupplier> suppliers) {
        List<TestCaseSupplier> newSuppliers = new ArrayList<>(suppliers);
        Set<List<DataType>> uniqueSignatures = new HashSet<>();

        for (TestCaseSupplier original : suppliers) {
            if (uniqueSignatures.add(original.types())) {
                newSuppliers.add(new TestCaseSupplier(original.name() + " with no rows", original.types(), () -> {
                    var testCase = original.get();

                    if (testCase.getData().stream().noneMatch(TestCaseSupplier.TypedData::isMultiRow)) {
                        // Fail if no multi-row data, at least until a real case is found
                        fail("No multi-row data found in test case: " + testCase);
                    }

                    var newData = testCase.getData().stream().map(td -> td.isMultiRow() ? td.withData(List.of()) : td).toList();

                    return new TestCaseSupplier.TestCase(
                        testCase.getSource(),
                        testCase.getConfiguration(),
                        newData,
                        testCase.evaluatorToString(),
                        testCase.expectedType(),
                        nullValue(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        testCase.canBuildEvaluator()
                    );
                }));
            }
        }

        return newSuppliers;
    }

    /**
     * Adds a test case per unique signature with the input columns typed {@code NULL} — the shape a field
     * nullified by {@code SET unmapped_fields="nullify"} has. Expected output type follows {@code nullTypeExpectation}.
     */
    protected static List<TestCaseSupplier> withNullTypedInputExpectingNull(
        List<TestCaseSupplier> suppliers,
        NullTypeExpectation nullTypeExpectation
    ) {
        List<TestCaseSupplier> newSuppliers = new ArrayList<>(suppliers);
        Set<List<DataType>> uniqueSignatures = new HashSet<>();

        for (TestCaseSupplier original : suppliers) {
            if (uniqueSignatures.add(original.types())) {
                newSuppliers.add(
                    TestCaseSupplier.withNullTypedFieldsAllowed(original.name() + " with NULL-typed input", original.types(), () -> {
                        var testCase = original.get();

                        if (testCase.getData().stream().noneMatch(TestCaseSupplier.TypedData::isMultiRow)) {
                            // Fail if no multi-row data, at least until a real case is found
                            fail("No multi-row data found in test case: " + testCase);
                        }

                        var newData = testCase.getData()
                            .stream()
                            .map(
                                td -> td.isMultiRow()
                                    ? TestCaseSupplier.TypedData.multiRow(Collections.singletonList(null), DataType.NULL, td.name())
                                    : td
                            )
                            .toList();

                        var expectedType = nullTypeExpectation == NullTypeExpectation.OUTPUT_BECOMES_NULL
                            ? DataType.NULL
                            : testCase.expectedType();

                        return new TestCaseSupplier.TestCase(
                            testCase.getSource(),
                            testCase.getConfiguration(),
                            newData,
                            testCase.evaluatorToString(),
                            expectedType,
                            nullValue(),
                            null,
                            null,
                            null,
                            null,
                            null,
                            testCase.canBuildEvaluator()
                        );
                    })
                );
            }
        }

        return newSuppliers;
    }

    /**
     * Returns true if the aggregation gives the same result given the same inputs. False otherwise.
     */
    protected boolean isDeterministic() {
        return true;
    }

    public void testAggregate() {
        Expression expression = randomBoolean() ? buildDeepCopyOfFieldExpression(testCase) : buildFieldExpression(testCase);

        executeExpression(expression, this::aggregateSingleMode);
    }

    public void testAggregateToString() {
        Expression expression = randomBoolean() ? buildDeepCopyOfFieldExpression(testCase) : buildFieldExpression(testCase);
        assertAggregatorToString(expression, false);
    }

    public void testGroupingAggregate() {
        Expression expression = randomBoolean() ? buildDeepCopyOfFieldExpression(testCase) : buildFieldExpression(testCase);

        executeExpression(expression, this::aggregateGroupingSingleMode);
    }

    public void testGroupingAggregateToString() {
        Expression expression = randomBoolean() ? buildDeepCopyOfFieldExpression(testCase) : buildFieldExpression(testCase);
        assertAggregatorToString(expression, true);
    }

    public void testAggregateIntermediate() {
        Expression expression = randomBoolean() ? buildDeepCopyOfFieldExpression(testCase) : buildFieldExpression(testCase);

        executeExpression(expression, this::aggregateWithIntermediates);
    }

    public void testFold() {
        Expression expression = buildLiteralExpression(testCase);

        executeExpression(expression, (agg, pages) -> { throw new AssumptionViolatedException("Aggregate not foldable"); });
    }

    public void testSurrogateHasFilter() {
        Expression expression = randomFrom(
            buildLiteralExpression(testCase),
            buildDeepCopyOfFieldExpression(testCase),
            buildFieldExpression(testCase)
        );

        assumeTrue("expression should have no type errors", expression.typeResolved().resolved());

        if (expression instanceof AggregateFunction agg) {
            Expression resolved = resolveSubstitutions(agg);
            var filter = agg.filter();
            resolved.forEachDown(AggregateFunction.class, child -> {
                var resolvedFilter = child.filter();
                assertEquals(filter, resolvedFilter);
            });
        }
    }

    private Object aggregateSingleMode(Expression expression, List<Page> pages) {
        Object result;
        try (var aggregator = aggregator(expression, initialInputChannels(), AggregatorMode.SINGLE)) {
            for (Page inputPage : pages) {
                if (inputPage.getPositionCount() > 0) {
                    try (
                        BooleanVector noMasking = driverContext().blockFactory()
                            .newConstantBooleanVector(true, inputPage.getPositionCount())
                    ) {
                        aggregator.processPage(inputPage, noMasking);
                    }
                }
            }

            result = extractResultFromAggregator(aggregator, PlannerUtils.toElementType(expression.dataType()));
        }

        return result;
    }

    private Object aggregateGroupingSingleMode(Expression expression, List<Page> pages) {
        assumeFalse(
            "Grouping aggregations must receive data to check results",
            pages.isEmpty() || pages.getFirst().getPositionCount() == 0
        );

        try (var aggregator = groupingAggregator(expression, initialInputChannels(), AggregatorMode.SINGLE)) {
            var groupCount = randomIntBetween(1, maxGroupCount(pages));
            for (Page inputPage : pages) {
                if (inputPage.getPositionCount() > 0) {
                    processPageGrouping(aggregator, inputPage, groupCount);
                }
            }

            return extractGroupResultFromAggregator(aggregator, PlannerUtils.toElementType(expression.dataType()), groupCount);
        }
    }

    /**
     * Every input row is added to every group, so in the worst case, an aggregation that keeps all its values, each group
     * holds a copy of the input. Bounding the group count by input size rather than a flat number keeps up to
     * {@link #MAX_GROUP_COUNT} groups for small inputs without letting large ones exhaust the test heap.
     */
    private static int maxGroupCount(List<Page> pages) {
        long inputBytes = pages.stream().mapToLong(Page::ramBytesUsedByBlocks).sum();
        return Math.clamp(GROUPED_INPUT_BYTES_BUDGET / Math.max(1, inputBytes), 1, MAX_GROUP_COUNT);
    }

    private Object aggregateWithIntermediates(Expression expression, List<Page> pages) {
        int intermediateBlockOffset = randomIntBetween(0, 10);
        Block[] intermediateBlocks;
        int intermediateStates;

        // Input rows to intermediate states
        try (var aggregator = aggregator(expression, initialInputChannels(), AggregatorMode.INITIAL)) {
            intermediateStates = aggregator.evaluateBlockCount();

            int intermediateBlockExtraSize = randomIntBetween(0, 10);
            intermediateBlocks = new Block[intermediateBlockOffset + intermediateStates + intermediateBlockExtraSize];

            for (Page inputPage : pages) {
                if (inputPage.getPositionCount() > 0) {
                    try (
                        BooleanVector noMasking = driverContext().blockFactory()
                            .newConstantBooleanVector(true, inputPage.getPositionCount())
                    ) {
                        aggregator.processPage(inputPage, noMasking);
                    }
                }
            }

            aggregator.evaluate(intermediateBlocks, intermediateBlockOffset, driverContext());

            int positionCount = intermediateBlocks[intermediateBlockOffset].getPositionCount();

            // Fill offset and extra blocks with nulls
            for (int i = 0; i < intermediateBlockOffset; i++) {
                intermediateBlocks[i] = driverContext().blockFactory().newConstantNullBlock(positionCount);
            }
            for (int i = intermediateBlockOffset + intermediateStates; i < intermediateBlocks.length; i++) {
                intermediateBlocks[i] = driverContext().blockFactory().newConstantNullBlock(positionCount);
            }
        }

        Object result;
        // Intermediate states to final result
        try (
            var aggregator = aggregator(
                expression,
                intermediaryInputChannels(intermediateStates, intermediateBlockOffset),
                AggregatorMode.FINAL
            )
        ) {
            Page inputPage = new Page(intermediateBlocks);
            try (BooleanVector noMasking = driverContext().blockFactory().newConstantBooleanVector(true, inputPage.getPositionCount())) {
                if (inputPage.getPositionCount() > 0) {
                    aggregator.processPage(inputPage, noMasking);
                }
            } finally {
                inputPage.releaseBlocks();
            }

            result = extractResultFromAggregator(aggregator, PlannerUtils.toElementType(expression.dataType()));
        }

        return result;
    }

    private Block executeLeafEvaluableExpression(Expression expression, Map<NameId, TestCaseSupplier.TypedData> multiRowDataByField) {
        try (
            BlockUtils.BuilderWrapper wrapper = BlockUtils.wrapperFor(
                driverContext().blockFactory(),
                PlannerUtils.toElementType(expression.dataType()),
                0
            )
        ) {
            List<Object> results = new ArrayList<>();
            try (ExpressionEvaluator evaluator = evaluator(expression).get(driverContext())) {
                for (Page inputPage : rows(inputFieldsInLayoutOrder(expression, multiRowDataByField))) {
                    try (Block block = evaluator.eval(inputPage)) {
                        assertThat(block.getPositionCount(), is(inputPage.getPositionCount()));
                        BlockTestUtils.readInto(results, block);

                        for (int i = 0; i < block.getPositionCount(); i++) {
                            wrapper.accept(BlockTestUtils.valuesAtPosition(block, i, false));
                        }
                    } finally {
                        inputPage.releaseBlocks();
                    }
                }
            }
            return wrapper.builder().build();
        }
    }

    private List<TestCaseSupplier.TypedData> inputFieldsInLayoutOrder(
        Expression expression,
        Map<NameId, TestCaseSupplier.TypedData> multiRowDataByField
    ) {
        List<FieldAttribute> layoutFields = layoutFields(foldForEvaluation(expression));
        if (layoutFields.isEmpty()) {
            return testCase.getMultiRowFields();
        }
        List<TestCaseSupplier.TypedData> fields = new ArrayList<>(layoutFields.size());
        for (FieldAttribute field : layoutFields) {
            TestCaseSupplier.TypedData data = multiRowDataByField.get(field.id());
            assertNotNull("no multi-row data for [" + field + "] referenced by [" + expression + "]", data);
            fields.add(data);
        }
        return fields;
    }

    /**
     * Executes an aggregation.
     * <p>
     *     Surrogates may return something like `DIV(SUM(MV_MIN(x)), COUNT(x))`. This has 3 layers:
     * </p>
     * <ol>
     *     <li>The optional outer evaluable function, working individually on every input row (DIV)</li>
     *     <li>The actual aggs, consuming all the input rows (SUM, COUNT)</li>
     *     <li>The optional inner evaluable function, working on a single agg output row (MV_MIN)</li>
     * </ol>
     * <p>
     *     We resolve them from inside-out, following these steps:
     * </p>
     * <ol>
     *     <li>Resolve the expression: Surrogates, null folding...</li>
     *     <li>Evaluate the aggs children, which must be non-agg functions</li>
     *     <li>Evaluate the aggs, calling {@code executeAggregator} for each of them</li>
     *     <li>Fold the final function, if any</li>
     * </ol>
     * <p>
     *     Depending on the presence or absence of those surrogate structures, we'll just short-circuit wherever required.
     * </p>
     * @param originalExpression the expression to execute. Expected to be an aggregation
     * @param executeAggregator a function that will handle the execution of an aggregation, given the page with the inputs.
     *                          It allows us to test the execution with different modes (single, grouping, intermediate...)
     */
    private void executeExpression(Expression originalExpression, BiFunction<Expression, List<Page>, Object> executeAggregator) {
        Expression expression = resolveExpression(originalExpression);
        // Not expected to be evaluated (E.g. type error already checked)
        if (expression == null) {
            return;
        }

        // Inject a constant-null temporality into TemporalityAware aggregations, simulating InjectTemporality.
        // TemporalityAware aggs may be introduced during surrogate replacement (e.g. DeltaOnlyHistogramMergeOverTime).
        Expression temporalityField = null;
        if (testCase.injectNullTemporality()) {
            temporalityField = AbstractFunctionTestCase.field("_temporality", DataType.KEYWORD);
            Expression tf = temporalityField;
            expression = expression.transformUp(AggregateFunction.class, agg -> {
                if (agg instanceof TemporalityAware ta && ta.temporality() == null) {
                    return ta.withTemporality(tf);
                }
                return agg;
            });
        }

        boolean isExecutableAgg = expression instanceof AggregateFunction
            && expression.children()
                .stream()
                .allMatch(child -> child instanceof FieldAttribute || child instanceof DeepCopy || child instanceof Literal);

        // If there was no surrogate, or it didn't add evaluable functions, short-circuit for the happy-path
        if (isExecutableAgg) {
            var result = executeAggregator.apply(expression, rows(testCase.getMultiRowFields()));
            assertTestCaseResultAndWarnings(result);
            return;
        }

        // Maps with every evaluation result, which will help us simulating the Layout and pages of each step
        Map<Expression, Block> blocksByField = new HashMap<>();
        Map<Expression, Literal> literalsByField = new HashMap<>();
        Map<NameId, TestCaseSupplier.TypedData> multiRowDataByField = new HashMap<>();
        try {
            // Populate maps with the test input data
            Iterator<TestCaseSupplier.TypedData> fieldData = testCase.getData()
                .stream()
                .filter(data -> data.isForceLiteral() == false)
                .iterator();
            for (Expression field : originalExpression.children()) {
                if (field instanceof Literal || field instanceof MapExpression) {
                    continue;
                }

                assertTrue("no test data left for [" + field + "]", fieldData.hasNext());
                var data = fieldData.next();

                if (data.isMultiRow()) {
                    blocksByField.put(
                        field,
                        BlockTestUtils.asBlock(
                            driverContext().blockFactory(),
                            PlannerUtils.toElementType(field.dataType()),
                            data.multiRowData()
                        )
                    );
                    field.forEachDown(FieldAttribute.class, attribute -> multiRowDataByField.put(attribute.id(), data));
                } else {
                    literalsByField.put(field, data.asLiteral());
                }
            }

            // Provide a constant-null block for the injected temporality field if required
            if (temporalityField != null) {
                int rowCount = testCase.getMultiRowFields().getFirst().multiRowData().size();
                blocksByField.put(temporalityField, driverContext().blockFactory().newConstantNullBlock(rowCount));
            }

            // Resolve agg children and store their results in the literal/blocks maps
            Expression expressionWithResolvedAggChildren = expression.transformUp(AggregateFunction.class, agg -> {
                var newChildren = new ArrayList<Expression>(agg.children().size());
                for (Expression child : agg.children()) {
                    if (child.foldable()) {
                        var literal = Literal.of(child, child.fold(FoldContext.small()));
                        literalsByField.put(child, literal);
                        newChildren.add(literal);
                    } else {
                        if (blocksByField.containsKey(child) == false) {
                            Expression leaf = child.transformUp(e -> {
                                Literal literal = literalsByField.get(e);
                                return literal == null ? e : literal;
                            });
                            Block result = executeLeafEvaluableExpression(leaf, multiRowDataByField);
                            blocksByField.put(child, result);
                        }
                        newChildren.add(child);
                    }
                }

                return agg.replaceChildren(newChildren);
            });

            Function<Expression, Object> resolveAgg = (agg) -> {
                // Holder used to release blocks generated in this section that aren't part of the blocksByField map
                Holder<Block> releasableBlock = new Holder<>();
                try (Releasable releasable = () -> {
                    if (releasableBlock.get() != null) {
                        releasableBlock.get().close();
                    }
                }) {
                    Block[] blocks = agg.children()
                        .stream()
                        .filter(child -> child instanceof Literal == false)
                        .map(blocksByField::get)
                        .toArray(Block[]::new);
                    if (blocks.length == 0) {
                        var justPositionsBlock = driverContext().blockFactory()
                            .newConstantNullBlock(testCase.getMultiRowFields().getFirst().multiRowData().size());
                        releasableBlock.setOnce(justPositionsBlock);
                        // Handle cases like COUNT(*), where there are no input fields
                        blocks = new Block[] { justPositionsBlock };
                    }
                    // Generate the page based on the resolved blocks
                    Page inputPage = new Page(blocks);
                    return executeAggregator.apply(agg, List.of(inputPage));
                }
            };

            // No top-level evaluators, short-circuit
            if (expressionWithResolvedAggChildren instanceof AggregateFunction) {
                var result = resolveAgg.apply(expressionWithResolvedAggChildren);
                assertTestCaseResultAndWarnings(result);
                return;
            }

            // Resolve nested aggs
            Expression expressionWithResolvedAggs = expressionWithResolvedAggChildren.transformUp(e -> {
                var newExpressionChildren = new ArrayList<Expression>(e.children().size());
                boolean changed = false;
                // Iterate agg children only
                for (Expression agg : e.children()) {
                    if (agg instanceof AggregateFunction == false) {
                        newExpressionChildren.add(agg);
                        continue;
                    }

                    var resultLiteral = Literal.of(agg, resolveAgg.apply(agg));

                    literalsByField.put(agg, resultLiteral);
                    newExpressionChildren.add(resultLiteral);
                    changed = true;
                }
                return changed ? e.replaceChildren(newExpressionChildren) : e;
            });

            expressionWithResolvedAggs = expressionWithResolvedAggs.transformUp(e -> {
                Literal literal = literalsByField.get(e);
                return literal == null ? e : literal;
            });

            // Resolve final evaluation
            Object result = Foldables.valueOf(FoldContext.small(), expressionWithResolvedAggs);
            assertTestCaseResultAndWarnings(result);
        } finally {
            Releasables.close(blocksByField.values());
        }
    }

    /**
     * Asserts the evaluator toString of the given expression.
     */
    private void assertAggregatorToString(Expression originalExpression, boolean grouping) {
        Expression expression = resolveExpression(originalExpression);
        if (expression == null) {
            return;
        }

        assumeTrue(
            "Surrogate expression with non-trivial children cannot be evaluated",
            expression.children()
                .stream()
                .allMatch(child -> child instanceof FieldAttribute || child instanceof DeepCopy || child instanceof Literal)
        );

        if (expression instanceof AggregateFunction == false) {
            // Not an aggregator
            return;
        }

        assertThat(expression, instanceOf(ToAggregator.class));
        logger.info("Result type: " + expression.dataType());

        try (
            var aggregator = grouping
                ? groupingAggregator(expression, initialInputChannels(), AggregatorMode.SINGLE)
                : aggregator(expression, initialInputChannels(), AggregatorMode.SINGLE)
        ) {
            assertAggregatorToString(aggregator);
        }
    }

    /**
     * Resolves the expression and checks type resolution and expected type.
     * @return the resolved, ready-to-execute expression, or null if it wasn't resolved
     */
    private Expression resolveExpression(Expression expression) {
        String valuesString = testCase.getData().stream().map(TestCaseSupplier.TypedData::toString).collect(Collectors.joining(","));
        if (valuesString.length() > 200) {
            valuesString = valuesString.substring(0, 200) + "...";
        }
        logger.info("Test Values: " + valuesString);
        assertThat(expression.dataType(), equalTo(testCase.expectedType()));
        expression = resolveSubstitutions(expression);
        assertThat("expression required surrogates", expression, not(instanceOf(OnlySurrogateExpression.class)));

        // Fold nulls
        expression = expression.transformUp(e -> new FoldNull().rule(e, unboundLogicalOptimizerContext()));
        assertThat(expression.dataType(), equalTo(testCase.expectedType()));

        // Replace null aggs
        expression = expression.transformUp(AggregateFunction.class, agg -> {
            if (ReplaceStatsFilteredOrNullAggWithEval.shouldReplace(agg)) {
                return Literal.of(agg, ReplaceStatsFilteredOrNullAggWithEval.mapNullToValue(agg));
            }
            return agg;
        });
        assertThat(expression.dataType(), equalTo(testCase.expectedType()));

        Expression.TypeResolution resolution = expression.typeResolved();
        if (resolution.unresolved()) {
            throw new AssertionError("expected resolved " + resolution.message());
        }

        return expression;
    }

    private Object extractResultFromAggregator(Aggregator aggregator, ElementType expectedElementType) {
        var blocksArraySize = randomIntBetween(1, 10);
        var resultBlockIndex = randomIntBetween(0, blocksArraySize - 1);
        var blocks = new Block[blocksArraySize];
        try {
            aggregator.evaluate(blocks, resultBlockIndex, driverContext());

            var block = blocks[resultBlockIndex];

            // For null blocks, the element type is NULL, so if the provided matcher matches, the type works too
            assertThat(block.elementType(), is(oneOf(expectedElementType, ElementType.NULL)));

            return toJavaObject(blocks[resultBlockIndex], 0);
        } finally {
            Releasables.close(blocks);
        }
    }

    /**
     * Returns the result of the first group. Every group received the same input, so for deterministic aggregations
     * every other group must have the same result; they are compared one at a time rather than all materialized.
     */
    private Object extractGroupResultFromAggregator(GroupingAggregator aggregator, ElementType expectedElementType, int groupCount) {
        var blocksArraySize = randomIntBetween(1, 10);
        var resultBlockIndex = randomIntBetween(0, blocksArraySize - 1);
        var blocks = new Block[blocksArraySize];
        try (
            IntVector groups = driverContext().blockFactory().newIntRangeVector(0, groupCount);
            GroupingAggregatorFunction.PreparedForEvaluation prepared = aggregator.prepareForEvaluate(
                groups,
                new GroupingAggregatorEvaluationContext(driverContext())
            );
        ) {
            prepared.evaluate(blocks, resultBlockIndex, groups);

            var block = blocks[resultBlockIndex];

            // For null blocks, the element type is NULL, so if the provided matcher matches, the type works too
            assertThat(block.elementType(), is(oneOf(expectedElementType, ElementType.NULL)));
            assertThat(block.getPositionCount(), equalTo(groupCount));

            Object first = toJavaObject(block, 0);
            if (isDeterministic()) {
                for (int group = 1; group < groupCount; group++) {
                    assertThat("Group " + group + " must have the same result as group 0", toJavaObject(block, group), equalTo(first));
                }
            }
            return first;
        } finally {
            Releasables.close(blocks);
        }
    }

    private List<Integer> initialInputChannels() {
        // TODO: Randomize channels. If surrogated, channels may change
        int count = testCase.getMultiRowFields().size();
        if (testCase.injectNullTemporality()) {
            count++;
        }
        return IntStream.range(0, count).boxed().toList();
    }

    private List<Integer> intermediaryInputChannels(int intermediaryStates, int offset) {
        return IntStream.range(offset, offset + intermediaryStates).boxed().toList();
    }

    /**
     * Resolves substitutions of aggregations. This simulates the {@link LogicalPlanOptimizer} rules and order:
     * <ul>
     *     <li>Time series aggregate functions resolved via {@link TimeSeriesAggregateFunction#perTimeSeriesAggregation()}</li>
     *     <li>Aggregation surrogates ({@link SubstituteSurrogateAggregations}). Executed twice, like in the optimizer.</li>
     *     <li>Expression surrogates ({@link SubstituteSurrogateExpressions})</li>
     *     <li>TransportVersionAware expressions {@link SubstituteTransportVersionAwareExpressions}</li>
     * </ul>
     * <p>
     *     No-op if expecting errors.
     * </p>
     */
    private Expression resolveSubstitutions(Expression expression) {
        // first do a single surrogate replacement of TimeSeriesAggregateFunction just like TranslateTimeseriesAggregate
        expression = expression.transformUp(TimeSeriesAggregateFunction.class, tsAgg -> {
            if (tsAgg instanceof SurrogateExpression se) {
                var surrogate = se.surrogate();
                if (surrogate != null) {
                    return surrogate;
                }
            }
            return tsAgg;
        });
        // and now resolve the TimeSeriesAggregateFunction to it's actual, per-series aggregations
        expression = expression.transformUp(TimeSeriesAggregateFunction.class, TimeSeriesAggregateFunction::perTimeSeriesAggregation);

        for (int i = 0; i < 2; i++) {
            expression = expression.transformUp(AggregateFunction.class, agg -> {
                if (agg instanceof SurrogateExpression se) {
                    var surrogate = se.surrogate();
                    if (surrogate != null) {
                        return surrogate;
                    }
                }
                return agg;
            });
        }

        expression = expression.transformUp(SubstituteSurrogateExpressions::rule);

        expression = expression.transformUp(agg -> SubstituteTransportVersionAwareExpressions.rule(agg, TransportVersion.current()));

        return expression;
    }

    private Aggregator aggregator(Expression expression, List<Integer> inputChannels, AggregatorMode mode) {
        AggregatorFunctionSupplier aggregatorFunctionSupplier = ((ToAggregator) expression).supplier();

        return new Aggregator(aggregatorFunctionSupplier.aggregator(driverContext(), inputChannels), mode);
    }

    private GroupingAggregator groupingAggregator(Expression expression, List<Integer> inputChannels, AggregatorMode mode) {
        AggregatorFunctionSupplier aggregatorFunctionSupplier = ((ToAggregator) expression).supplier();

        return new GroupingAggregator(aggregatorFunctionSupplier.groupingAggregator(driverContext(), inputChannels), mode);
    }

    /**
     * Make a groupsId block with all the groups in the range for each row.
     */
    private IntBlock makeGroupsVector(int groupStart, int groupEnd, int rowCount) {
        try (var groupsBuilder = driverContext().blockFactory().newIntBlockBuilder(rowCount)) {
            for (var i = 0; i < rowCount; i++) {
                groupsBuilder.beginPositionEntry();
                for (int groupId = groupStart; groupId < groupEnd; groupId++) {
                    groupsBuilder.appendInt(groupId);
                }
                groupsBuilder.endPositionEntry();
            }

            return groupsBuilder.build();
        }
    }

    /**
     * Process the page with the aggregator. Adds all the values in all the groups in the range [0, {@code groupCount}).
     * <p>
     *   This method splits the data and groups in random chunks to stress-test that the aggregator correctly
     *   handles being called multiple times with partial slices of data and group IDs, rather than receiving
     *   everything in a single call.
     * </p>
     */
    private void processPageGrouping(GroupingAggregator aggregator, Page inputPage, int groupCount) {
        var allValuesNull = IntStream.range(0, inputPage.getBlockCount())
            .<Block>mapToObj(inputPage::getBlock)
            .anyMatch(Block::areAllValuesNull);
        int currentGroupOffset = 0;
        int groupSliceSize = 1;
        while (currentGroupOffset < groupCount) {
            int groupSliceRemainingSize = Math.min(groupSliceSize, groupCount - currentGroupOffset);
            var seenGroupIds = new SeenGroupIds.Range(0, allValuesNull ? 0 : currentGroupOffset + groupSliceRemainingSize);
            try (GroupingAggregatorFunction.AddInput addInput = aggregator.prepareProcessPage(seenGroupIds, inputPage)) {
                if (addInput == null) {
                    return;
                }
                var positionCount = inputPage.getPositionCount();
                int currentDataOffset = 0;
                int dataSliceSize = 1;
                while (currentDataOffset < positionCount) {
                    int dataSliceRemainingSize = Math.min(dataSliceSize, positionCount - currentDataOffset);
                    try (
                        var groups = makeGroupsVector(
                            currentGroupOffset,
                            currentGroupOffset + groupSliceRemainingSize,
                            dataSliceRemainingSize
                        )
                    ) {
                        addInput.add(currentDataOffset, groups);
                    }

                    currentDataOffset += dataSliceSize;
                    if (positionCount > currentDataOffset) {
                        dataSliceSize = randomIntBetween(1, Math.min(100, positionCount - currentDataOffset));
                    }
                }
            }

            currentGroupOffset += groupSliceSize;
            if (groupCount > currentGroupOffset) {
                groupSliceSize = randomIntBetween(1, Math.min(100, groupCount - currentGroupOffset));
            }
        }
    }

    private void assertAggregatorToString(Object aggregator) {
        String expectedStart = switch (aggregator) {
            case Aggregator a -> "Aggregator[aggregatorFunction=";
            case GroupingAggregator a -> "GroupingAggregator[aggregatorFunction=";
            default -> throw new UnsupportedOperationException("can't check toString for [" + aggregator.getClass() + "]");
        };
        String channels = initialInputChannels().stream().map(Object::toString).collect(Collectors.joining(", "));
        String expectedEnd = switch (aggregator) {
            case Aggregator a -> "AggregatorFunction[channels=[" + channels + "]], mode=SINGLE]";
            case GroupingAggregator a -> "GroupingAggregatorFunction[channels=[" + channels + "]], mode=SINGLE]";
            default -> throw new UnsupportedOperationException("can't check toString for [" + aggregator.getClass() + "]");
        };

        String toString = aggregator.toString();
        assertThat(toString, startsWith(expectedStart));
        assertThat(toString, endsWith(expectedEnd));
        assertThat(toString.substring(expectedStart.length(), toString.length() - expectedEnd.length()), testCase.evaluatorToString());
    }

    protected static String standardAggregatorName(String prefix, DataType type) {
        String typeName = switch (type) {
            case BOOLEAN -> "Boolean";
            case CARTESIAN_POINT -> "CartesianPoint";
            case CARTESIAN_SHAPE -> "CartesianShape";
            case GEO_POINT -> "GeoPoint";
            case GEO_SHAPE -> "GeoShape";
            case KEYWORD, TEXT, VERSION, TSID_DATA_TYPE, TIME_SERIES_METADATA_DATA_TYPE, FLATTENED -> "BytesRef";
            case DOUBLE, COUNTER_DOUBLE -> "Double";
            case INTEGER, COUNTER_INTEGER -> "Int";
            case IP -> "Ip";
            case DATETIME, DATE_NANOS, LONG, COUNTER_LONG, UNSIGNED_LONG, GEOHASH, GEOTILE, GEOHEX -> "Long";
            case AGGREGATE_METRIC_DOUBLE -> "AggregateMetricDouble";
            case DATE_RANGE -> "LongRange";
            case DOUBLE_RANGE -> "DoubleRange";
            case EXPONENTIAL_HISTOGRAM -> "ExponentialHistogram";
            case NULL -> "Null";
            case TDIGEST -> "TDigest";
            case DENSE_VECTOR -> "DenseVector";
            case FLOAT -> "Float";
            default -> throw new UnsupportedOperationException("name for [" + type + "]");
        };
        return prefix + typeName;
    }

    protected static String standardAggregatorNameAllBytesTheSame(String prefix, DataType type) {
        return standardAggregatorName(prefix, switch (type) {
            case CARTESIAN_POINT, CARTESIAN_SHAPE, GEO_POINT, GEO_SHAPE, IP -> DataType.KEYWORD;
            default -> type;
        });
    }
}
