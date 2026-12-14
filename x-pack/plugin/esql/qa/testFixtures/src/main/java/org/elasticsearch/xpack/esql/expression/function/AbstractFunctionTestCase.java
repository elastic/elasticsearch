/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import com.carrotsearch.randomizedtesting.ClassModel;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.license.License;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.license.internal.XPackLicenseStatus;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.LicenseAware;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.TypeResolutions;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.OnlySurrogateExpression;
import org.elasticsearch.xpack.esql.expression.SurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Greatest;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.FoldNull;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.hamcrest.Matcher;
import org.hamcrest.Matchers;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.AssumptionViolatedException;
import org.junit.Before;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.elasticsearch.xpack.esql.SerializationTestUtils.assertSerialization;
import static org.elasticsearch.xpack.esql.SerializationTestUtils.serializeDeserialize;
import static org.elasticsearch.xpack.esql.expression.function.DocsV3Support.getFirstParametersIndexForSignature;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Base class for function tests.
 */
@ESTestCase.EntitledTestPackages({ "sun.font", "sun.awt" }) // For renderDocs
public abstract class AbstractFunctionTestCase extends ESTestCase {
    protected TestCaseSupplier.TestCase testCase;

    /**
     * TEMPORARY, DO NOT MERGE: in about one class in twenty, fails about one
     * test in fifty on the first Buildkite attempt, so that a retry has to
     * exclude thousands of passed tests from those classes one by one.
     * Every test passes on a retry, and outside Buildkite.
     */
    @Before
    @SuppressForbidden(reason = "temporary smart retry exercise reads BUILDKITE_RETRY_COUNT")
    public void failOnFirstBuildkiteAttempt() {
        if ("0".equals(System.getenv("BUILDKITE_RETRY_COUNT"))
            && Math.floorMod(getClass().getName().hashCode(), 20) == 0
            && Math.floorMod(getTestName().hashCode(), 50) == 0) {
            fail("temporary failure on the first Buildkite attempt; passes on retry");
        }
    }

    /**
     * Converts typed test suppliers to parameterized test parameters.
     * <p>
     *     Use {@code parameterSuppliersFromTypedDataWithDefaultChecks()} instead if possible, as it automatically add default checks.
     * </p>
     */
    protected static Iterable<Object[]> parameterSuppliersFromTypedData(List<TestCaseSupplier> suppliers) {
        // TODO rename this method to something more descriptive. Javadoc. And make sure all parameters are "representable" types.
        List<Object[]> parameters = new ArrayList<>(suppliers.size());
        for (TestCaseSupplier supplier : suppliers) {
            parameters.add(new Object[] { supplier });
        }
        return parameters;
    }

    /**
     * Adds cases with {@code null} and asserts that the result is {@code null}.
     * <p>
     * Note: This won't add more than a single null to any existing test case,
     * just to keep the number of test cases from exploding totally.
     * </p>
     *
     * @param entirelyNullPreservesType should a test case that only contains parameters
     *                                  with the {@code null} type keep it's expected type?
     *                                  This is <strong>mostly</strong> going to be {@code true}
     *                                  except for functions that base their type entirely
     *                                  on input types like {@link Greatest} or {@link Coalesce}.
     */
    protected static List<TestCaseSupplier> anyNullIsNull(boolean entirelyNullPreservesType, List<TestCaseSupplier> testCaseSuppliers) {
        return anyNullIsNull(
            testCaseSuppliers,
            (nullPosition, nullValueDataType, original) -> entirelyNullPreservesType == false
                && nullValueDataType == DataType.NULL
                && original.getData().size() == 1 ? DataType.NULL : original.expectedType(),
            (nullPosition, nullData, original) -> nullData.isForceLiteral() ? Matchers.equalTo("LiteralsEvaluator[lit=null]") : original
        );
    }

    public interface ExpectedType {
        DataType expectedType(int nullPosition, DataType nullValueDataType, TestCaseSupplier.TestCase original);
    }

    public interface ExpectedEvaluatorToString {
        Matcher<String> evaluatorToString(int nullPosition, TestCaseSupplier.TypedData nullData, Matcher<String> original);
    }

    protected static List<TestCaseSupplier> anyNullIsNull(
        List<TestCaseSupplier> testCaseSuppliers,
        ExpectedType expectedType,
        ExpectedEvaluatorToString evaluatorToString
    ) {
        List<TestCaseSupplier> suppliers = new ArrayList<>(testCaseSuppliers.size());
        suppliers.addAll(testCaseSuppliers);

        /*
         * For each original test case, add as many copies as there were
         * arguments, replacing one of the arguments with null and keeping
         * the others.
         *
         * Also, if this was the first time we saw the signature we copy it
         * *again*, replacing the argument with null, but annotating the
         * argument's type as `null` explicitly.
         */
        Set<List<DataType>> uniqueSignatures = new HashSet<>();
        for (TestCaseSupplier original : testCaseSuppliers) {
            boolean firstTimeSeenSignature = uniqueSignatures.add(original.types());
            for (int nullPosition = 0; nullPosition < original.types().size(); nullPosition++) {
                int finalNullPosition = nullPosition;
                suppliers.add(new TestCaseSupplier(original.name() + " null in " + nullPosition, original.types(), () -> {
                    TestCaseSupplier.TestCase oc = original.get();
                    List<TestCaseSupplier.TypedData> data = IntStream.range(0, oc.getData().size()).mapToObj(i -> {
                        TestCaseSupplier.TypedData od = oc.getData().get(i);
                        if (i != finalNullPosition) {
                            return od;
                        }
                        return od.withData(od.isMultiRow() ? Collections.singletonList(null) : null);
                    }).toList();
                    TestCaseSupplier.TypedData nulledData = oc.getData().get(finalNullPosition);
                    return new TestCaseSupplier.TestCase(
                        oc.getSource(),
                        oc.getConfiguration(),
                        data,
                        evaluatorToString.evaluatorToString(finalNullPosition, nulledData, oc.evaluatorToString()),
                        expectedType.expectedType(finalNullPosition, nulledData.type(), oc),
                        nullValue(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        oc.canBuildEvaluator(),
                        oc.allowText()
                    );
                }));

                if (firstTimeSeenSignature) {
                    List<DataType> typesWithNull = IntStream.range(0, original.types().size())
                        .mapToObj(i -> i == finalNullPosition ? DataType.NULL : original.types().get(i))
                        .toList();
                    boolean newSignature = uniqueSignatures.add(typesWithNull);
                    if (newSignature) {
                        suppliers.add(new TestCaseSupplier(typesWithNull, () -> {
                            TestCaseSupplier.TestCase oc = original.get();
                            List<TestCaseSupplier.TypedData> data = IntStream.range(0, oc.getData().size())
                                .mapToObj(
                                    i -> i == finalNullPosition
                                        ? (oc.getData().get(i).isMultiRow()
                                            ? TestCaseSupplier.TypedData.MULTI_ROW_NULL
                                            : TestCaseSupplier.TypedData.NULL)
                                        : oc.getData().get(i)
                                )
                                .toList();
                            return new TestCaseSupplier.TestCase(
                                oc.getSource(),
                                oc.getConfiguration(),
                                data,
                                equalTo("LiteralsEvaluator[lit=null]"),
                                expectedType.expectedType(finalNullPosition, DataType.NULL, oc),
                                nullValue(),
                                null,
                                null,
                                null,
                                null,
                                null,
                                oc.canBuildEvaluator(),
                                oc.allowText()
                            );
                        }));
                    }
                }
            }
        }

        return suppliers;
    }

    @FunctionalInterface
    public interface PositionalErrorMessageSupplier {
        /**
         * This interface defines functions to supply error messages for incorrect types in specific positions. Functions which have
         * the same type requirements for all positions can simplify this with a lambda returning a string constant.
         *
         * @param validForPosition - the set of {@link DataType}s that the test infrastructure believes to be allowable in the
         *                         given position.
         * @param position - the zero-index position in the list of parameters the function has detected the bad argument to be.
         * @return The string describing the acceptable parameters for that position.  Note that this function should not return
         *         the full error string; that will be constructed by the test.  Just return the type string for that position.
         */
        String apply(Set<DataType> validForPosition, int position);
    }

    /**
     * Build the expected error message for an invalid type signature.
     */
    protected static String typeErrorMessage(
        boolean includeOrdinal,
        List<Set<DataType>> validPerPosition,
        List<DataType> types,
        PositionalErrorMessageSupplier expectedTypeSupplier
    ) {
        int badArgPosition = -1;
        for (int i = 0; i < types.size(); i++) {
            if (validPerPosition.get(i).contains(types.get(i)) == false) {
                badArgPosition = i;
                break;
            }
        }
        if (badArgPosition == -1) {
            throw new IllegalStateException(
                "Can't generate error message for these types, you probably need a custom error message function"
            );
        }
        String ordinal = includeOrdinal ? TypeResolutions.ParamOrdinal.fromIndex(badArgPosition).name().toLowerCase(Locale.ROOT) + " " : "";
        String expectedTypeString = expectedTypeSupplier.apply(validPerPosition.get(badArgPosition), badArgPosition);
        String name = types.get(badArgPosition).typeName();
        return ordinal + "argument of [source] must be [" + expectedTypeString + "], found value [" + name + "] type [" + name + "]";
    }

    private static List<DataType> append(List<DataType> orig, DataType extra) {
        List<DataType> longer = new ArrayList<>(orig.size() + 1);
        longer.addAll(orig);
        longer.add(extra);
        return longer;
    }

    protected static Stream<List<DataType>> allPermutations(int argumentCount) {
        if (argumentCount == 0) {
            return Stream.of(List.of());
        }
        if (argumentCount > 4) {
            throw new IllegalArgumentException("would generate too many combinations");
        }
        Stream<List<DataType>> stream = validFunctionParameters().map(List::of);
        for (int i = 1; i < argumentCount; i++) {
            stream = stream.flatMap(types -> validFunctionParameters().map(t -> append(types, t)));
        }
        return stream;
    }

    /**
     * The types that are valid in function parameters. This is used by the
     * function tests to enumerate all possible parameters to test error messages
     * for invalid combinations.
     */
    public static Stream<DataType> validFunctionParameters() {
        return Arrays.stream(DataType.values()).filter(t -> {
            if (t == DataType.UNSUPPORTED) {
                // By definition, functions never support UNSUPPORTED
                return false;
            }
            if (t == DataType.DOC_DATA_TYPE) {
                /*
                 * Doc is special and functions aren't
                 * defined to take these. They'll use them implicitly if needed.
                 */
                return false;
            }
            if (t == DataType.OBJECT) {
                // Object and nested fields aren't supported by any functions yet
                return false;
            }

            if (t == DataType.PARTIAL_AGG) {
                /*
                 * PARTIAL_AGG is an internal type used only for partial aggregation
                 * state (ToPartial/FromPartial). It is not supported by any functions yet.
                 */
                return false;
            }

            if (t == DataType.SOURCE || t == DataType.TSID_DATA_TYPE) {
                // No functions take source or tsid fields yet. We'll make some eventually and remove this.
                return false;
            }
            if (t == DataType.DATE_PERIOD || t == DataType.TIME_DURATION) {
                // We don't test that functions don't take date_period or time_duration. We should.
                return false;
            }
            if (DataType.UNDER_CONSTRUCTION.contains(t)) {
                /*
                 * Types under construction aren't checked because we're actively
                 * adding support for them to functions. That's *why* they are
                 * under construction.
                 */
                return false;
            }
            if (t.isCounter()) {
                /*
                 * For now, we're assuming no functions take counters
                 * as parameters. That's not true - some do. But we'll
                 * need to update the tests to handle that.
                 */
                return false;
            }
            if (t.widenSmallNumeric() != t) {
                // Small numeric types are widened long before they arrive at functions.
                return false;
            }

            return true;
        }).sorted();
    }

    /**
     * Build an {@link Attribute} that loads a field.
     */
    public static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.synthetic(name), name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    /**
     * Build an {@link Attribute} that loads a field and then creates a deep copy of its data.
     */
    public static Expression deepCopyOfField(String name, DataType type) {
        return new DeepCopy(
            Source.synthetic(name),
            new FieldAttribute(Source.synthetic(name), name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
    }

    /**
     * Build the expression being tested, for the given source and list of arguments.  Test classes need to implement this
     * to have something to test.
     *
     * @param source the source
     * @param args   arg list from the test case, should match the length expected
     * @return an expression for evaluating the function being tested on the given arguments
     */
    protected abstract Expression build(Source source, List<Expression> args);

    /**
     * Build an {@link Expression} where all inputs are field references,
     * <strong>except</strong> those that have been marked with {@link TestCaseSupplier.TypedData#forceLiteral()}.
     */
    protected final Expression buildFieldExpression(TestCaseSupplier.TestCase testCase) {
        return randomSerializeDeserialize(build(testCase.getSource(), testCase.getDataAsFields()));
    }

    /**
     * Build an {@link Expression} where all inputs are anonymous functions
     * that make a copy of the values from a field <strong>except</strong>
     * those that have been marked with {@link TestCaseSupplier.TypedData#forceLiteral()}.
     */
    protected final Expression buildDeepCopyOfFieldExpression(TestCaseSupplier.TestCase testCase) {
        // We don't use `randomSerializeDeserialize()` here as the deep copied fields aren't deserializable right now
        return build(testCase.getSource(), testCase.getDataAsDeepCopiedFields());
    }

    private Expression randomSerializeDeserialize(Expression expression) {
        if (canSerialize() == false || randomBoolean()) {
            return expression;
        }

        return serializeDeserializeExpression(expression);
    }

    /**
     * The expression being tested be serialized? The <strong>vast</strong>
     * majority of expressions can be serialized.
     */
    protected boolean canSerialize() {
        return true;
    }

    /**
     * Returns the expression after being serialized and deserialized.
     * <p>
     *     Tests randomly go through this method to ensure that the function retains the same logic after serialization and deserialization.
     * </p>
     * <p>
     *     Can be overridden to provide custom serialization and deserialization logic, or disable it if needed.
     * </p>
    */
    protected Expression serializeDeserializeExpression(Expression expression) {
        Expression newExpression = serializeDeserialize(
            expression,
            PlanStreamOutput::writeNamedWriteable,
            in -> in.readNamedWriteable(Expression.class),
            testCase.getConfiguration() // The configuration query should be == to the source text of the function for this to work
        );

        // Fields use synthetic sources, which can't be serialized. So we replace with the originals instead.
        var dummyChildren = newExpression.children()
            .stream()
            .<Expression>map(c -> new Literal(Source.EMPTY, BytesRefs.toBytesRef("anything that won't match any test case"), c.dataType()))
            .toList();
        // We first replace them with other unrelated expressions to force a replace, as some replaceChildren() will check for equality
        return newExpression.replaceChildrenSameSize(dummyChildren).replaceChildrenSameSize(expression.children());
    }

    protected final Expression buildLiteralExpression(TestCaseSupplier.TestCase testCase) {
        assumeTrue("Data can't be converted to literals", testCase.canGetDataAsLiterals());
        return randomSerializeDeserialize(build(testCase.getSource(), testCase.getDataAsLiterals()));
    }

    public static EvaluatorMapper.ToEvaluator toEvaluator() {
        return new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                return evaluator(expression);
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }
        };
    }

    /**
     * Convert an {@link Expression} tree into a {@link ExpressionEvaluator.Factory}
     * for {@link ExpressionEvaluator}s in the same way as our planner.
     */
    public static ExpressionEvaluator.Factory evaluator(Expression e) {
        e = new FoldNull().rule(e, unboundLogicalOptimizerContext());
        if (e.foldable()) {
            e = new Literal(e.source(), e.fold(FoldContext.small()), e.dataType());
        }
        // Build the layout from the *original* (pre-surrogate) expression so channel positions stay aligned
        // with the test page's positional data; surrogates that reorder children (e.g. swap arguments) would
        // otherwise misalign channels. FieldAttributes survive surrogate substitution unchanged (same NameId),
        // so the post-surrogate evaluator finds them via the layout.
        Layout.Builder builder = new Layout.Builder();
        buildLayout(builder, e);
        if (e instanceof SurrogateExpression s) {
            Expression surrogate = s.surrogate();
            if (surrogate != null) {
                e = surrogate;
            }
        }
        assertThat("expression required surrogates", e, not(instanceOf(OnlySurrogateExpression.class)));
        Expression.TypeResolution resolution = e.typeResolved();
        if (resolution.unresolved()) {
            throw new AssertionError("expected resolved " + resolution.message());
        }
        return EvalMapper.toEvaluator(FoldContext.small(), e, builder.build());
    }

    public static Page row(List<Object> values) {
        return maybeConvertBytesRefsToOrdinals(new Page(1, BlockUtils.fromListRow(TestBlockFactory.getNonBreakingInstance(), values)));
    }

    private static Page maybeConvertBytesRefsToOrdinals(Page page) {
        boolean anyBytesRef = false;
        for (int b = 0; b < page.getBlockCount(); b++) {
            if (page.getBlock(b).elementType() == ElementType.BYTES_REF) {
                anyBytesRef = true;
                break;
            }
        }
        return anyBytesRef && randomBoolean() ? BlockTestUtils.convertBytesRefsToOrdinals(page) : page;
    }

    /**
     * Creates a list of pages based on a list of multi-row fields.
     */
    protected final List<Page> rows(List<TestCaseSupplier.TypedData> multirowFields) {
        if (multirowFields.isEmpty()) {
            return List.of();
        }

        var rowsCount = multirowFields.get(0).multiRowData().size();

        multirowFields.stream()
            .skip(1)
            .forEach(
                field -> assertThat("All multi-row fields must have the same number of rows", field.multiRowData(), hasSize(rowsCount))
            );

        List<Page> pages = new ArrayList<>();

        int pageSize = randomIntBetween(1, 100);
        for (int initialRow = 0; initialRow < rowsCount;) {
            if (pageSize > rowsCount - initialRow) {
                pageSize = rowsCount - initialRow;
            }

            var blocks = new Block[multirowFields.size()];

            for (int i = 0; i < multirowFields.size(); i++) {
                var field = multirowFields.get(i);
                try (
                    var wrapper = BlockUtils.wrapperFor(
                        TestBlockFactory.getNonBreakingInstance(),
                        PlannerUtils.toElementType(field.type()),
                        pageSize
                    )
                ) {
                    var multiRowData = field.multiRowData();
                    for (int row = initialRow; row < initialRow + pageSize; row++) {
                        var data = multiRowData.get(row);
                        if (data instanceof BigInteger bigIntegerData) {
                            wrapper.accept(NumericUtils.asLongUnsigned(bigIntegerData));
                        } else {
                            wrapper.accept(data);
                        }
                    }

                    blocks[i] = wrapper.builder().build();
                }
            }

            pages.add(maybeConvertBytesRefsToOrdinals(new Page(pageSize, blocks)));
            initialRow += pageSize;
            pageSize = randomIntBetween(1, 100);
        }

        assert rowsCount == pages.stream().mapToInt(Page::getPositionCount).sum();
        return pages;
    }

    /**
     * Hack together a layout by scanning for Fields.
     * Those will show up in the layout in whatever order a depth first traversal finds them.
     */
    public static void buildLayout(Layout.Builder builder, Expression e) {
        dedupAndBuildLayout(new HashSet<>(), builder, e);
    }

    private static void dedupAndBuildLayout(Set<NameId> seen, Layout.Builder builder, Expression e) {
        if (e instanceof FieldAttribute f) {
            if (seen.add(f.id())) {
                builder.append(f);
            }
            return;
        }
        for (Expression c : e.children()) {
            dedupAndBuildLayout(seen, builder, c);
        }
    }

    protected Object toJavaObjectUnsignedLongAware(Block block, int position) {
        Object result = toJavaObject(block, position);
        return normalizeResultUnsignedLongAware(result);
    }

    protected Object normalizeResultUnsignedLongAware(Object result) {
        if (result == null || testCase.expectedType() != DataType.UNSIGNED_LONG) {
            return result;
        }
        if (result instanceof List<?> l) {
            return l.stream().map(v -> {
                assertThat(v, instanceOf(Long.class));
                return NumericUtils.unsignedLongAsBigInteger((Long) v);
            }).toList();
        }
        assertThat(result, instanceOf(Long.class));
        return NumericUtils.unsignedLongAsBigInteger((Long) result);
    }

    /**
     * Modifies suppliers to generate BytesRefs with random offsets.
     */
    protected static List<TestCaseSupplier> randomizeBytesRefsOffset(List<TestCaseSupplier> testCaseSuppliers) {
        return testCaseSuppliers.stream().map(supplier -> new TestCaseSupplier(supplier.name(), supplier.types(), () -> {
            var testCase = supplier.supplier().get();

            var newData = testCase.getData().stream().map(typedData -> {
                if (typedData.isMultiRow()) {
                    return typedData.withData(
                        typedData.multiRowData().stream().map(AbstractFunctionTestCase::tryRandomizeBytesRefOffset).toList()
                    );
                }

                return typedData.withData(tryRandomizeBytesRefOffset(typedData.data()));
            }).toList();

            return testCase.withData(newData);
        })).toList();
    }

    private static Object tryRandomizeBytesRefOffset(Object value) {
        if (value instanceof BytesRef bytesRef) {
            return embedInRandomBytes(bytesRef);
        }

        if (value instanceof List<?> list) {
            return list.stream().map(element -> {
                if (element instanceof BytesRef bytesRef) {
                    return embedInRandomBytes(bytesRef);
                }
                return element;
            }).toList();
        }

        return value;
    }

    public void testSerializationOfSimple() {
        assumeTrue("can't serialize function", canSerialize());
        assertSerialization(buildFieldExpression(testCase), testCase.getConfiguration());
    }

    /**
     * This test is meant to validate that the params annotations for the function being tested align with the supported types the
     * test framework has detected.
     */
    @AfterClass
    public static void testFunctionInfo() {
        Class<?> testClass = getTestClass();
        Logger log = LogManager.getLogger(testClass);
        FunctionDefinition definition = definition(functionName());
        if (definition == null) {
            log.info("Skipping function info checks because the function isn't registered");
            return;
        }
        log.info("Running function info checks");
        EsqlFunctionRegistry.FunctionDescription description = EsqlFunctionRegistry.description(definition);
        List<EsqlFunctionRegistry.ArgSignature> args = description.args();

        assertTrue("expect description to be defined", description.description() != null && false == description.description().isEmpty());
        assertThat(
            "descriptions should be complete sentences",
            description.description(),
            either(endsWith(".")) // A full sentence
                .or(endsWith("∅")) // Math
        );

        Set<FunctionSignatures.ConcreteSignature> testedSignatures = concreteSignatures(signatures(testClass), args);
        Set<FunctionSignatures.ConcreteSignature> declaredSignatures = FunctionSignatures.declaredSignatures(definition);
        List<Set<String>> typesFromSignature = new ArrayList<>();
        Set<String> returnFromSignature = new TreeSet<>();
        for (int i = 0; i < args.size(); i++) {
            typesFromSignature.add(new HashSet<>());
        }

        if (declaredSignatures.isEmpty() == false) {
            assertNamedParametersMatchMapParams(functionName(), args, declaredSignatures);
            Set<FunctionSignatures.ConcreteSignature> filteredDeclared = filterUnderConstruction(declaredSignatures);
            Set<FunctionSignatures.ConcreteSignature> filteredTested = filterUnderConstruction(testedSignatures);
            assertSignaturesMatchTests(filteredDeclared, filteredTested);
            // Collect @Param coverage from every declared overload, including those filtered
            // above because an argument or return type is still under construction.
            for (FunctionSignatures.ConcreteSignature entry : declaredSignatures) {
                collectPositionalTypes(args, entry.argTypes(), typesFromSignature);
                if (DataType.UNDER_CONSTRUCTION.contains(entry.returnType()) == false) {
                    returnFromSignature.add(entry.returnType().esNameIfPossible());
                }
            }
        } else {
            for (DocsV3Support.TypeSignature entry : signatures(testClass)) {
                List<DocsV3Support.Param> types = entry.argTypes();
                int initialProvidedParamIndex = getFirstParametersIndexForSignature(args, entry);
                for (int i = 0; i < args.size() && i < types.size(); i++) {
                    typesFromSignature.get(initialProvidedParamIndex + i).add(types.get(i).dataType().esNameIfPossible());
                }
                if (DataType.UNDER_CONSTRUCTION.contains(entry.returnType()) == false) {
                    returnFromSignature.add(entry.returnType().esNameIfPossible());
                }
            }
        }

        Boolean[] alwaysLiteral = new Boolean[args.size()];
        List<Set<String>> usedAllowedValues = new ArrayList<>(args.size());
        for (int i = 0; i < args.size(); i++) {
            usedAllowedValues.add(new HashSet<>());
        }
        Set<Method> paramsFactories = new ClassModel(testClass).getAnnotatedLeafMethods(ParametersFactory.class).keySet();
        if (paramsFactories.size() == 1) {
            Method paramsFactory = paramsFactories.iterator().next();
            try {
                List<?> params = (List<?>) paramsFactory.invoke(null);
                for (Object p : params) {
                    TestCaseSupplier tcs = (TestCaseSupplier) ((Object[]) p)[0];
                    try {
                        TestCaseSupplier.TestCase tc = tcs.get();
                        if (tc.getData().stream().anyMatch(t -> t.type() == DataType.NULL)) {
                            continue;
                        }
                        List<DocsV3Support.Param> sig = tc.getData()
                            .stream()
                            .map(d -> new DocsV3Support.Param(d.type(), d.appliesTo(), d.preview()))
                            .toList();
                        DocsV3Support.TypeSignature entry = new DocsV3Support.TypeSignature(
                            signatureTypes(testClass, sig),
                            tc.expectedType()
                        );
                        int initialProvidedParamIndex = getFirstParametersIndexForSignature(args, entry);
                        List<TestCaseSupplier.TypedData> providedData = providedParameters(testClass, tc.getData());
                        boolean hasVariadic = args.stream().anyMatch(EsqlFunctionRegistry.ArgSignature::variadic);
                        assertTrue(
                            "Subclass " + testClass.getSimpleName() + " failed to filter out injected parameters",
                            hasVariadic || providedData.size() <= args.size() - initialProvidedParamIndex
                        );
                        for (int i = 0; i < providedData.size() && initialProvidedParamIndex + i < args.size(); i++) {
                            int argIndex = initialProvidedParamIndex + i;
                            TestCaseSupplier.TypedData argData = providedData.get(i);
                            boolean isForceLiteral = argData.isForceLiteral();
                            if (alwaysLiteral[argIndex] == null) {
                                alwaysLiteral[argIndex] = isForceLiteral;
                            } else {
                                alwaysLiteral[argIndex] = alwaysLiteral[argIndex] && isForceLiteral;
                            }
                            if (isForceLiteral) {
                                EsqlFunctionRegistry.ArgSignature arg = args.get(argIndex);
                                boolean hasAllowedValues = arg.hint() != null
                                    && arg.hint().allowedValues() != null
                                    && arg.hint().allowedValues().isEmpty() == false;

                                if (hasAllowedValues) {
                                    Object data = argData.originalData() != null ? argData.originalData() : argData.data();
                                    if (data instanceof String s) {
                                        usedAllowedValues.get(argIndex).add(s.toLowerCase(Locale.ROOT));
                                    } else if (data instanceof org.apache.lucene.util.BytesRef br) {
                                        try {
                                            usedAllowedValues.get(argIndex).add(br.utf8ToString().toLowerCase(Locale.ROOT));
                                        } catch (Exception ignored) {
                                            // random byte array doesn't matter
                                        }
                                    }
                                }
                            }
                        }
                    } catch (AssumptionViolatedException ignored) {}
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        for (int i = 0; i < args.size(); i++) {
            EsqlFunctionRegistry.ArgSignature arg = args.get(i);
            Set<String> annotationTypes = Arrays.stream(arg.type())
                .filter(t -> DataType.UNDER_CONSTRUCTION.contains(DataType.fromNameOrAlias(t)) == false)
                .collect(Collectors.toCollection(TreeSet::new));
            Set<String> signatureTypes = typesFromSignature.get(i)
                .stream()
                .filter(t -> DataType.UNDER_CONSTRUCTION.contains(DataType.fromNameOrAlias(t)) == false)
                .collect(Collectors.toCollection(TreeSet::new));
            if (signatureTypes.isEmpty()) {
                log.info("{}: skipping", arg.name());
                continue;
            }
            log.info("{}: tested {} vs annotated {}", arg.name(), signatureTypes, annotationTypes);
            if (annotationTypes.size() == 1 && annotationTypes.iterator().next().equalsIgnoreCase("map")) { // map is not a DataType
                continue;
            }
            assertEquals(
                "Mismatch between actual and declared param type for ["
                    + arg.name()
                    + "]. "
                    + (declaredSignatures.isEmpty()
                        ? "You probably need to update your @params annotations or add test cases to your test."
                        : "You probably need to update your @params annotations or @FunctionInfo.signatures."),
                signatureTypes,
                annotationTypes
            );
            if (alwaysLiteral[i] != null) {
                if (alwaysLiteral[i]) {
                    assertTrue(
                        "Parameter [" + arg.name() + "] is always forced to be a literal in tests, so it must have the CONSTANT hint.",
                        arg.hint() != null && "constant".equalsIgnoreCase(arg.hint().kind())
                    );
                    if (arg.hint() != null && arg.hint().allowedValues() != null && arg.hint().allowedValues().isEmpty() == false) {
                        Set<String> declaredValues = new HashSet<>(arg.hint().allowedValues());
                        assertEquals(
                            "Tests must use all of the declared allowedValues for parameter [" + arg.name() + "].",
                            declaredValues,
                            usedAllowedValues.get(i)
                        );
                    }
                } else {
                    assertFalse(
                        "Parameter [" + arg.name() + "] is not always a literal in tests, so it must not have the CONSTANT hint.",
                        arg.hint() != null && "constant".equalsIgnoreCase(arg.hint().kind())
                    );
                }
            }
        }

        Set<String> returnTypes = Arrays.stream(description.returnType())
            .filter(t -> DataType.UNDER_CONSTRUCTION.contains(DataType.fromNameOrAlias(t)) == false)
            .collect(Collectors.toCollection(TreeSet::new));
        if (Build.current().isSnapshot() == false) {
            /*
             * Release builds may omit test cases for types that are only available in snapshot builds. Functions whose return type depends
             * on such an argument can therefore declare more return types than the test cases exercise in a release build.
             */
            assertTrue(
                "declared return types " + returnTypes + " do not include tested types " + returnFromSignature,
                returnTypes.containsAll(returnFromSignature)
            );
        } else {
            assertEquals(returnFromSignature, returnTypes);
        }
    }

    private static Set<FunctionSignatures.ConcreteSignature> concreteSignatures(
        Set<DocsV3Support.TypeSignature> signatures,
        List<EsqlFunctionRegistry.ArgSignature> args
    ) {
        Set<FunctionSignatures.ConcreteSignature> result = new HashSet<>();
        for (DocsV3Support.TypeSignature signature : signatures) {
            result.add(toConcreteSignature(signature, args));
        }
        return result;
    }

    /**
     * Test rows type a {@link MapParam} with whatever placeholder the supplier picked
     * ({@code OBJECT}, {@code SOURCE}, ...). Declared signatures use {@link FunctionSignatures#NAMED_PARAMETERS}
     * for that position, so the comparison rewrites it to the same token.
     */
    private static FunctionSignatures.ConcreteSignature toConcreteSignature(
        DocsV3Support.TypeSignature signature,
        List<EsqlFunctionRegistry.ArgSignature> args
    ) {
        int offset = signatureOffset(args, signature);
        List<FunctionSignatures.SignatureArg> argTypes = new ArrayList<>(signature.argTypes().size());
        for (int i = 0; i < signature.argTypes().size(); i++) {
            int argIndex = offset + i;
            if (argIndex < args.size() && args.get(argIndex).mapArg()) {
                argTypes.add(FunctionSignatures.SignatureArg.ofNamedParameters());
            } else {
                argTypes.add(FunctionSignatures.SignatureArg.of(signature.argTypes().get(i).dataType()));
            }
        }
        return new FunctionSignatures.ConcreteSignature(argTypes, signature.returnType());
    }

    /**
     * A {@link MapParam} position must be {@link FunctionSignatures#NAMED_PARAMETERS}, and that token
     * must be a {@link MapParam}. Optional map parameters may be omitted from a shorter overload.
     */
    static void assertNamedParametersMatchMapParams(
        String functionName,
        List<EsqlFunctionRegistry.ArgSignature> args,
        Set<FunctionSignatures.ConcreteSignature> declared
    ) {
        for (FunctionSignatures.ConcreteSignature signature : declared) {
            DocsV3Support.TypeSignature alignment = alignmentSignature(signature);
            int offset = signatureOffset(args, alignment);
            for (int i = 0; i < signature.argTypes().size(); i++) {
                boolean token = signature.argTypes().get(i).namedParameters();
                int argIndex = offset + i;
                boolean map = argIndex < args.size() && args.get(argIndex).mapArg();
                if (token == map) {
                    continue;
                }
                String parameter = argIndex < args.size() ? args.get(argIndex).name() : "<none>";
                if (token) {
                    fail(
                        "function ["
                            + functionName
                            + "] signature "
                            + formatSignature(signature)
                            + " uses "
                            + FunctionSignatures.NAMED_PARAMETERS
                            + " for ["
                            + parameter
                            + "], which is not a @MapParam"
                    );
                }
                fail(
                    "function ["
                        + functionName
                        + "] signature "
                        + formatSignature(signature)
                        + " @MapParam ["
                        + parameter
                        + "] must use "
                        + FunctionSignatures.NAMED_PARAMETERS
                        + ", found ["
                        + signature.argTypes().get(i).typeName()
                        + "]"
                );
            }
        }
    }

    private static int signatureOffset(List<EsqlFunctionRegistry.ArgSignature> args, DocsV3Support.TypeSignature signature) {
        boolean variadic = args.stream().anyMatch(EsqlFunctionRegistry.ArgSignature::variadic);
        if (signature.argTypes().size() > args.size() && variadic == false) {
            // Extra arguments injected by the test (for example the case-insensitive flag) are past the named parameters.
            return 0;
        }
        return DocsV3Support.getFirstParametersIndexForSignature(args, signature);
    }

    /**
     * Alignment only looks at {@link DataType#typeName()}. {@code named_parameters} is not a data type,
     * so this uses {@link DataType#UNSUPPORTED}, whose name matches no {@link Param#type()}.
     */
    private static DocsV3Support.TypeSignature alignmentSignature(FunctionSignatures.ConcreteSignature signature) {
        List<DocsV3Support.Param> params = new ArrayList<>(signature.argTypes().size());
        for (FunctionSignatures.SignatureArg arg : signature.argTypes()) {
            DataType type = arg.namedParameters() ? DataType.UNSUPPORTED : arg.dataType();
            params.add(new DocsV3Support.Param(type, List.of()));
        }
        return new DocsV3Support.TypeSignature(params, signature.returnType());
    }

    private static Set<FunctionSignatures.ConcreteSignature> filterUnderConstruction(Set<FunctionSignatures.ConcreteSignature> signatures) {
        return signatures.stream()
            .filter(
                s -> DataType.UNDER_CONSTRUCTION.contains(s.returnType()) == false
                    && s.argTypes()
                        .stream()
                        .noneMatch(arg -> arg.namedParameters() == false && DataType.UNDER_CONSTRUCTION.contains(arg.dataType()))
            )
            .collect(Collectors.toSet());
    }

    /**
     * Asserts declared {@link FunctionInfo#signatures()} match test-derived signatures.
     * On failure, lists concrete signatures missing from tests and any unexpected ones.
     */
    private static void assertSignaturesMatchTests(
        Set<FunctionSignatures.ConcreteSignature> declared,
        Set<FunctionSignatures.ConcreteSignature> tested
    ) {
        if (declared.equals(tested)) {
            return;
        }
        Set<FunctionSignatures.ConcreteSignature> missing = new TreeSet<>(AbstractFunctionTestCase::compareSignatures);
        missing.addAll(declared);
        missing.removeAll(tested);
        Set<FunctionSignatures.ConcreteSignature> unexpected = new TreeSet<>(AbstractFunctionTestCase::compareSignatures);
        unexpected.addAll(tested);
        unexpected.removeAll(declared);
        StringBuilder message = new StringBuilder();
        if (missing.isEmpty() == false) {
            message.append("Signatures not covered by tests:");
            for (FunctionSignatures.ConcreteSignature signature : missing) {
                message.append("\n").append(formatSignature(signature));
            }
        }
        if (unexpected.isEmpty() == false) {
            if (message.isEmpty() == false) {
                message.append('\n');
            }
            message.append("Test signatures not declared:");
            for (FunctionSignatures.ConcreteSignature signature : unexpected) {
                message.append("\n").append(formatSignature(signature));
            }
        }
        fail(message.toString());
    }

    private static int compareSignatures(FunctionSignatures.ConcreteSignature a, FunctionSignatures.ConcreteSignature b) {
        return formatSignature(a).compareTo(formatSignature(b));
    }

    private static String formatSignature(FunctionSignatures.ConcreteSignature signature) {
        String args = signature.argTypes().stream().map(FunctionSignatures.SignatureArg::typeName).collect(Collectors.joining(", "));
        return "(" + args + ") -> " + signature.returnType().typeName();
    }

    private static void collectPositionalTypes(
        List<EsqlFunctionRegistry.ArgSignature> args,
        List<FunctionSignatures.SignatureArg> argTypes,
        List<Set<String>> typesFromSignature
    ) {
        DocsV3Support.TypeSignature asDocs = alignmentSignature(new FunctionSignatures.ConcreteSignature(argTypes, DataType.NULL));
        int initialProvidedParamIndex = signatureOffset(args, asDocs);
        for (int i = 0; i < args.size() && i < argTypes.size(); i++) {
            FunctionSignatures.SignatureArg argType = argTypes.get(i);
            if (argType.namedParameters()) {
                continue;
            }
            typesFromSignature.get(initialProvidedParamIndex + i).add(argType.dataType().esNameIfPossible());
        }
    }

    /**
     * Signatures used for docs and Kibana JSON: declared {@link FunctionInfo#signatures()} when present
     * (with {@code appliesTo}/{@code preview} merged from matching test cases), otherwise test-derived.
     */
    public static Set<DocsV3Support.TypeSignature> docsSignatures(Class<?> testClass) {
        FunctionDefinition definition = definition(functionName(testClass));
        if (definition == null) {
            return signatures(testClass);
        }
        Set<FunctionSignatures.ConcreteSignature> declared = filterUnderConstruction(FunctionSignatures.declaredSignatures(definition));
        if (declared.isEmpty()) {
            return signatures(testClass);
        }
        List<EsqlFunctionRegistry.ArgSignature> descriptionArgs = EsqlFunctionRegistry.description(definition).args();
        Set<DocsV3Support.TypeSignature> tested = signatures(testClass).stream()
            .filter(s -> DataType.UNDER_CONSTRUCTION.contains(s.returnType()) == false)
            .filter(s -> s.argTypes().stream().noneMatch(p -> DataType.UNDER_CONSTRUCTION.contains(p.dataType())))
            .collect(Collectors.toSet());
        Map<FunctionSignatures.ConcreteSignature, DocsV3Support.TypeSignature> testedByConcrete = tested.stream()
            .collect(Collectors.toMap(s -> toConcreteSignature(s, descriptionArgs), s -> s, AbstractFunctionTestCase::mergeTypeSignatures));
        Set<DocsV3Support.TypeSignature> result = new HashSet<>();
        for (FunctionSignatures.ConcreteSignature concrete : declared) {
            DocsV3Support.TypeSignature fromTests = testedByConcrete.get(concrete);
            if (fromTests != null) {
                // Keep arg appliesTo/preview from tests; prefer declared return type.
                result.add(new DocsV3Support.TypeSignature(fromTests.argTypes(), concrete.returnType()));
            } else {
                result.add(
                    new DocsV3Support.TypeSignature(
                        concrete.argTypes().stream().map(AbstractFunctionTestCase::docsParamForDeclaredArg).toList(),
                        concrete.returnType()
                    )
                );
            }
        }
        return result;
    }

    /**
     * Docs rendering replaces a {@link MapParam} column, so the stand-in type is only used for alignment.
     */
    private static DocsV3Support.Param docsParamForDeclaredArg(FunctionSignatures.SignatureArg arg) {
        DataType type = arg.namedParameters() ? DataType.UNSUPPORTED : arg.dataType();
        return new DocsV3Support.Param(type, List.of());
    }

    /**
     * Merges lifecycle metadata when multiple test rows normalize to the same concrete signature.
     */
    private static DocsV3Support.TypeSignature mergeTypeSignatures(DocsV3Support.TypeSignature a, DocsV3Support.TypeSignature b) {
        List<DocsV3Support.Param> mergedArgs = new ArrayList<>(a.argTypes().size());
        for (int i = 0; i < a.argTypes().size(); i++) {
            DocsV3Support.Param left = a.argTypes().get(i);
            DocsV3Support.Param right = b.argTypes().get(i);
            List<FunctionAppliesTo> appliesTo = new ArrayList<>(left.appliesTo() == null ? List.of() : left.appliesTo());
            if (right.appliesTo() != null) {
                for (FunctionAppliesTo next : right.appliesTo()) {
                    if (appliesTo.contains(next) == false) {
                        appliesTo.add(next);
                    }
                }
            }
            mergedArgs.add(new DocsV3Support.Param(left.dataType(), appliesTo, left.preview() || right.preview()));
        }
        return new DocsV3Support.TypeSignature(mergedArgs, a.returnType());
    }

    private static String functionName(Class<?> testClass) {
        if (testClass.isAnnotationPresent(FunctionName.class)) {
            return testClass.getAnnotation(FunctionName.class).value();
        }
        return StringUtils.camelCaseToUnderscore(testClass.getSimpleName().replace("Tests", "")).toLowerCase(Locale.ROOT);
    }

    /**
     * This test is meant to validate that the license checks documented match those enforced.
     * The expectations are set in the test class using a method with this signature:
     * <code>
     *     public static License.OperationMode licenseRequirement(List&lt;DataType&gt; fieldTypes);
     * </code>
     * License enforcement in the function class is achieved using the interface <code>LicenseAware</code>.
     * This test will make sure the two are in agreement, and does not require that the function class actually
     * report its license level. If we add license checks to any function, but fail to also add the expected
     * license level to the test class, this test will fail.
     */
    @AfterClass
    public static void testFunctionLicenseChecks() throws Exception {
        Class<?> testClass = getTestClass();
        Logger log = LogManager.getLogger(testClass);
        FunctionDefinition definition = definition(functionName());
        if (definition == null) {
            log.info("Skipping function info checks because the function isn't registered");
            return;
        }
        log.info("Running function license checks");
        DocsV3Support.LicenseRequirementChecker licenseChecker = new DocsV3Support.LicenseRequirementChecker(testClass);
        License.OperationMode functionLicense = licenseChecker.invoke(null);
        Constructor<?> ctor = constructorWithFunctionInfo(definition.clazz());
        if (LicenseAware.class.isAssignableFrom(definition.clazz()) == false) {
            // Perform simpler no-signature tests
            assertThat(
                "Function " + definition.name() + " should be licensed under " + functionLicense,
                functionLicense,
                equalTo(License.OperationMode.BASIC)
            );
            return;
        }
        // For classes with LicenseAware, we need to check that the license is correct
        TestCheckLicense checkLicense = new TestCheckLicense();

        // Go through all signatures and assert that the license is as expected
        signatures(testClass).forEach((signatureItem) -> {
            try {
                List<DocsV3Support.Param> signature = signatureItem.argTypes();
                License.OperationMode license = licenseChecker.invoke(signature.stream().map(DocsV3Support.Param::dataType).toList());
                assertNotNull("License should not be null", license);

                // Construct an instance of the class and then call it's licenseCheck method, and compare the results
                Object[] args = new Object[ctor.getParameterCount()];
                args[0] = Source.EMPTY;
                for (int i = 0; i < signature.size(); i++) {
                    args[i + 1] = new Literal(Source.EMPTY, null, signature.get(i).dataType());
                }
                Object instance = ctor.newInstance(args);
                // Check that object implements the LicenseAware interface
                if (LicenseAware.class.isAssignableFrom(instance.getClass())) {
                    LicenseAware licenseAware = (LicenseAware) instance;
                    switch (license) {
                        case BASIC -> checkLicense.assertLicenseCheck(licenseAware, signature, true, true, true);
                        case PLATINUM -> checkLicense.assertLicenseCheck(licenseAware, signature, false, true, true);
                        case ENTERPRISE -> checkLicense.assertLicenseCheck(licenseAware, signature, false, false, true);
                    }
                } else {
                    fail("Function " + definition.name() + " does not implement LicenseAware");
                }
            } catch (Exception e) {
                fail(e);
            }
        });
    }

    private static class TestCheckLicense {
        XPackLicenseState basicLicense = makeLicenseState(License.OperationMode.BASIC);
        XPackLicenseState platinumLicense = makeLicenseState(License.OperationMode.PLATINUM);
        XPackLicenseState enterpriseLicense = makeLicenseState(License.OperationMode.ENTERPRISE);

        private void assertLicenseCheck(
            LicenseAware licenseAware,
            List<DocsV3Support.Param> signature,
            boolean allowsBasic,
            boolean allowsPlatinum,
            boolean allowsEnterprise
        ) {
            boolean basic = licenseAware.licenseCheck(basicLicense);
            boolean platinum = licenseAware.licenseCheck(platinumLicense);
            boolean enterprise = licenseAware.licenseCheck(enterpriseLicense);
            assertThat("Basic license should be accepted for " + signature, basic, equalTo(allowsBasic));
            assertThat("Platinum license should be accepted for " + signature, platinum, equalTo(allowsPlatinum));
            assertThat("Enterprise license should be accepted for " + signature, enterprise, equalTo(allowsEnterprise));
        }

        private void assertLicenseCheck(List<DataType> signature, boolean allowed, boolean expected) {
            assertThat("Basic license should " + (expected ? "" : "not ") + "be accepted for " + signature, allowed, equalTo(expected));
        }
    }

    private static XPackLicenseState makeLicenseState(License.OperationMode mode) {
        return new XPackLicenseState(System::currentTimeMillis, new XPackLicenseStatus(mode, true, ""));
    }

    /**
     * Asserts the result of a test case matches the expected result and warnings.
     * <p>
     * The {@code result} parameter should be an object as returned by {@link #toJavaObjectUnsignedLongAware}.
     * </p>
     */
    @SuppressWarnings("unchecked")
    protected final void assertTestCaseResultAndWarnings(Object originalResult) {
        Object result = normalizeResultUnsignedLongAware(originalResult);
        if (result instanceof Iterable<?>) {
            var collectionResult = (Iterable<Object>) result;
            assertThat(collectionResult, not(hasItem(Double.NaN)));
            assertThat(collectionResult, not(hasItem(Double.POSITIVE_INFINITY)));
            assertThat(collectionResult, not(hasItem(Double.NEGATIVE_INFINITY)));
        }

        assert testCase.getMatcher().matches(Double.NaN) == false;
        assertThat(result, not(equalTo(Double.NaN)));
        assert testCase.getMatcher().matches(Double.POSITIVE_INFINITY) == false;
        assertThat(result, not(equalTo(Double.POSITIVE_INFINITY)));
        assert testCase.getMatcher().matches(Double.NEGATIVE_INFINITY) == false;
        assertThat(result, not(equalTo(Double.NEGATIVE_INFINITY)));
        assertThat(result, testCase.getMatcher());

        if (testCase.getExpectedWarnings() != null) {
            assertExpectedWarnings(testCase.getExpectedWarnings());
        }
    }

    /**
     * Asserts that the provided array of warnings matches the combination
     * of the {@link DriverContext#warnings()} and {@link HeaderWarning}s.
     * We'll later on unpick these two into plan time warnings and compute time
     * warnings. But for now, they remain combined.
     * <p>
     *     Evaluation time warnings land in {@link DriverContext#warnings()}.
     *     Plan time warnings land in {@link HeaderWarning}s because we have
     *     yet to move them out.
     * </p>
     */
    private void assertExpectedWarnings(String... expectedWarnings) {
        Set<String> expected = new LinkedHashSet<>(Arrays.asList(expectedWarnings));
        Set<String> actual = new LinkedHashSet<>(consumeDriverWarnings());
        actual.addAll(takeResponseWarnings());
        assertThat(actual, equalTo(expected));
    }

    private static Class<?> classGeneratingSignatures = null;
    /**
     * Unique signatures in this test's parameters.
     */
    private static Set<DocsV3Support.TypeSignature> signatures;

    public static Set<DocsV3Support.TypeSignature> signatures(Class<?> testClass) {
        if (signatures != null && classGeneratingSignatures == testClass) {
            return signatures;
        }
        classGeneratingSignatures = testClass;
        signatures = new HashSet<>();
        Set<Method> paramsFactories = new ClassModel(testClass).getAnnotatedLeafMethods(ParametersFactory.class).keySet();
        assertThat(paramsFactories, hasSize(1));
        Method paramsFactory = paramsFactories.iterator().next();
        List<?> params;
        try {
            params = (List<?>) paramsFactory.invoke(null);
        } catch (InvocationTargetException | IllegalAccessException e) {
            throw new RuntimeException(e);
        }
        for (Object p : params) {
            TestCaseSupplier tcs = (TestCaseSupplier) ((Object[]) p)[0];
            try {
                TestCaseSupplier.TestCase tc = tcs.get();
                if (tc.getData().stream().anyMatch(t -> t.type() == DataType.NULL)) {
                    continue;
                }
                List<DocsV3Support.Param> sig = tc.getData().stream().map(AbstractFunctionTestCase::docsParam).toList();
                signatures.add(new DocsV3Support.TypeSignature(signatureTypes(testClass, sig), tc.expectedType()));
            } catch (AssumptionViolatedException ignored) {
                // Throwing an AssumptionViolatedException in a test is a valid way of ignoring a test in junit.
                // We catch that exception always to keep filling the signatures collection
            }
        }
        return signatures;
    }

    /**
     * Builds the {@link DocsV3Support.Param} used to render a type in the generated "Supported types"
     * tables, normalizing the {@code {applies_to}} lifecycle annotation for tech-preview types:
     * {@link DataType#FLATTENED} and {@link DataType#DATE_RANGE} ship in 9.5.0, and
     * {@link DataType#DOUBLE_RANGE} ships in 9.6.0.
     * <p>
     * {@link DataType#FLATTENED} was a tech preview in 9.5.0 and is GA in 9.6.0, so every signature that accepts it is
     * labeled exactly {@code stack: preview 9.5.0, ga 9.6.0}, whatever label its test case carries. The other types here still
     * ship as a tech preview, so every signature that accepts them must be labeled exactly {@code stack: preview <version>}.
     * Test cases for these types are produced in many different
     * places (per-function suppliers, the multivalue base class, generic representable-type loops, ...),
     * and some of them additionally set the {@code serverless: preview} flag (e.g. via
     * {@code previewTransform}). To keep every row for these types identical across functions, the
     * lifecycle is normalized here: the {@code stack: preview 9.5.0} label is ensured and the redundant
     * {@code serverless: preview} flag is dropped. Other types are passed through unchanged.
     */
    private static DocsV3Support.Param docsParam(TestCaseSupplier.TypedData data) {
        if (data.type() == DataType.FLATTENED) {
            return new DocsV3Support.Param(
                data.type(),
                List.of(
                    TestCaseSupplier.appliesTo(FunctionAppliesToLifecycle.PREVIEW, "9.5.0", "", false),
                    TestCaseSupplier.appliesTo(FunctionAppliesToLifecycle.GA, "9.6.0", "", true)
                ),
                false
            );
        }
        if (data.type() == DataType.DATE_RANGE) {
            List<FunctionAppliesTo> appliesTo = data.appliesTo() == null || data.appliesTo().isEmpty()
                ? List.of(TestCaseSupplier.appliesTo(FunctionAppliesToLifecycle.PREVIEW, "9.5.0", "", false))
                : data.appliesTo();
            return new DocsV3Support.Param(data.type(), appliesTo, false);
        }
        if (data.type() == DataType.DOUBLE_RANGE) {
            List<FunctionAppliesTo> appliesTo = data.appliesTo() == null || data.appliesTo().isEmpty()
                ? List.of(TestCaseSupplier.appliesTo(FunctionAppliesToLifecycle.PREVIEW, "9.6.0", "", false))
                : data.appliesTo();
            return new DocsV3Support.Param(data.type(), appliesTo, false);
        }
        return new DocsV3Support.Param(data.type(), data.appliesTo(), data.preview());
    }

    @SuppressWarnings("unchecked")
    private static List<DocsV3Support.Param> signatureTypes(Class<?> testClass, List<DocsV3Support.Param> types) {
        try {
            Method method = testClass.getMethod("signatureTypes", List.class);
            return (List<DocsV3Support.Param>) method.invoke(null, types);
        } catch (NoSuchMethodException ingored) {
            return types;
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Filters out implicitly injected parameters from test data by dynamically invoking
     * {@code providedParameters} on the test class, if it is present. This ensures that CONSTANT
     * hint validation only checks declared @Param arguments.
     */
    @SuppressWarnings("unchecked")
    private static List<TestCaseSupplier.TypedData> providedParameters(Class<?> testClass, List<TestCaseSupplier.TypedData> params) {
        try {
            Method method = testClass.getMethod("providedParameters", List.class);
            return (List<TestCaseSupplier.TypedData>) method.invoke(null, params);
        } catch (NoSuchMethodException ignored) {
            return params;
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    @AfterClass
    public static void renderDocs() throws Exception {
        if (System.getProperty("generateDocs") == null) {
            return;
        }
        DocsV3Support.renderDocs(functionName(), getTestClass());
    }

    public static Constructor<?> constructorWithFunctionInfo(Class<?> clazz) {
        for (Constructor<?> ctor : clazz.getConstructors()) {
            FunctionInfo functionInfo = ctor.getAnnotation(FunctionInfo.class);
            if (functionInfo != null) {
                return ctor;
            }
        }
        return null;
    }

    protected static String functionName() {
        return functionName(getTestClass());
    }

    static boolean functionRegistered(String name) {
        return TEST_FUNCTION_REGISTRY.snapshotRegistry().functionExists(name);
    }

    static FunctionDefinition definition(String name) {
        if (functionRegistered(name)) {
            return TEST_FUNCTION_REGISTRY.snapshotRegistry().resolveFunction(name);
        }
        return null;
    }

    private final List<CircuitBreaker> breakers = Collections.synchronizedList(new ArrayList<>());

    /**
     * Every {@link DriverContext} this harness vends, tracked so evaluation warnings can be read from each
     * context's per-driver sink and so {@link #ensureNoUnassertedWarnings()} can prove that no test silently
     * drops warnings.
     */
    private final List<DriverContext> driverContexts = Collections.synchronizedList(new ArrayList<>());

    /**
     * Contexts whose per-driver warnings have already been asserted (consumed), and are therefore exempt from the
     * empty-sink leak-check.
     */
    private final Set<DriverContext> assertedWarnings = Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));

    protected final DriverContext driverContext() {
        return registerDriverContext(driverContext(breakers));
    }

    /**
     * Each call creates its own breaker, so the limit applies per context rather than per test, and memory outside
     * {@link BigArrays} and blocks is not counted. Keeping it at half the default 512mb test heap still makes a runaway
     * context fail with a breaker exception of its own, rather than an {@link OutOfMemoryError} that also fails every
     * other test in the JVM.
     */
    public static DriverContext driverContext(List<CircuitBreaker> breakers) {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(256)).withCircuitBreaking();
        breakers.add(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        return new DriverContext(bigArrays, BlockFactory.builder(bigArrays).build(), null);
    }

    protected final DriverContext crankyContext() {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, new CrankyCircuitBreakerService())
            .withCircuitBreaking();
        breakers.add(bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST));
        return registerDriverContext(new DriverContext(bigArrays, BlockFactory.builder(bigArrays).build(), null));
    }

    private DriverContext registerDriverContext(DriverContext driverContext) {
        driverContexts.add(driverContext);
        return driverContext;
    }

    /**
     * Finishes and consumes every not-yet-asserted {@link DriverContext} this test built, returning the distinct
     * set of warnings accumulated across their per-driver sinks. Consuming exempts them from
     * {@link #ensureNoUnassertedWarnings()}. The sink holds the raw, fully-formatted warning strings, so callers
     * compare against the raw expected strings (no escape/encode).
     */
    /**
     * Drains and consumes the per-driver warnings sinks for auxiliary test methods (e.g. concurrent evaluation)
     * that legitimately produce warnings but do not assert their exact content. Any produced warning must still be
     * one of the test case's expected warnings, and consuming exempts the contexts from the leak-check.
     */
    protected final void consumeAndAssertExpectedDriverWarnings() {
        Set<String> expected = testCase.getExpectedWarnings() == null
            ? Set.of()
            : new LinkedHashSet<>(Arrays.asList(testCase.getExpectedWarnings()));
        Set<String> produced = consumeDriverWarnings();
        assertThat("per-driver sink produced warnings that were not expected", expected.containsAll(produced), equalTo(true));
    }

    private Set<String> consumeDriverWarnings() {
        Set<String> collected = new LinkedHashSet<>();
        for (DriverContext driverContext : driverContexts) {
            if (assertedWarnings.add(driverContext) == false) {
                continue;
            }
            if (driverContext.isFinished() == false) {
                driverContext.finish();
            }
            collected.addAll(driverContext.warnings());
        }
        return collected;
    }

    @After
    public void allMemoryReleased() {
        for (CircuitBreaker breaker : breakers) {
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * Leak-check counterpart of {@link org.elasticsearch.test.ESTestCase#ensureNoWarnings()} for the per-driver
     * warnings sink: every {@link DriverContext} this harness handed out must end with an empty sink unless the
     * test asserted (consumed) its warnings via {@link #consumeDriverWarnings()}.
     */
    @After
    public void ensureNoUnassertedWarnings() {
        for (DriverContext driverContext : driverContexts) {
            if (assertedWarnings.contains(driverContext)) {
                continue;
            }
            if (driverContext.isFinished() == false) {
                driverContext.finish();
            }
            assertThat("un-asserted per-driver warnings", driverContext.warnings(), empty());
        }
    }

    /**
     * Should this particular signature be hidden from the docs even though we test it?
     */
    static boolean shouldHideSignature(List<DocsV3Support.Param> argTypes, DataType returnType) {
        if (returnType == DataType.TSID_DATA_TYPE || argTypes.stream().anyMatch(p -> p.dataType() == DataType.TSID_DATA_TYPE)) {
            // TSID is special (for internal use) and we don't document it
            return true;
        }

        for (DataType dt : DataType.UNDER_CONSTRUCTION) {
            if (returnType == dt || argTypes.stream().anyMatch(p -> p.dataType() == dt)) {
                return true;
            }
        }
        return false;
    }
}
