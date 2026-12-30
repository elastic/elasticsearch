/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nulls;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongRangeBlockBuilder;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestHolder;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.AbstractScalarFunctionTestCase;
import org.elasticsearch.xpack.esql.expression.function.FlattenedCases;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;
import org.elasticsearch.xpack.esql.expression.function.scalar.VaragsTestCaseBuilder;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialRelatesFunctionTestCase;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.elasticsearch.common.time.DateUtils.MAX_MILLIS_BEFORE_9999;
import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.randomLiteral;
import static org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier.appliesTo;
import static org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier.randomDenseVector;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class CoalesceTests extends AbstractScalarFunctionTestCase {
    public CoalesceTests(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        this.testCase = testCaseSupplier.get();
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<TestCaseSupplier> noNullsSuppliers = new ArrayList<>();
        VaragsTestCaseBuilder builder = new VaragsTestCaseBuilder(type -> "Coalesce" + type + "Eager");
        builder.expectString(strings -> strings.filter(v -> v != null).findFirst());
        builder.expectLong(longs -> longs.filter(v -> v != null).findFirst());
        builder.expectInt(ints -> ints.filter(v -> v != null).findFirst());
        builder.expectBoolean(booleans -> booleans.filter(v -> v != null).findFirst());
        noNullsSuppliers.addAll(builder.suppliers());
        addSpatialCombinations(noNullsSuppliers);
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.IP, DataType.IP), () -> {
            var first = randomBoolean() ? null : EsqlDataTypeConverter.stringToIP(NetworkAddress.format(randomIp(true)));
            var second = EsqlDataTypeConverter.stringToIP(NetworkAddress.format(randomIp(true)));
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(first, DataType.IP, "first"),
                    new TestCaseSupplier.TypedData(second, DataType.IP, "second")
                ),
                "CoalesceBytesRefEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.IP,
                equalTo(first == null ? second : first)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.VERSION, DataType.VERSION), () -> {
            var first = randomBoolean()
                ? null
                : EsqlDataTypeConverter.stringToVersion(randomInt(10) + "." + randomInt(10) + "." + randomInt(10));
            var second = EsqlDataTypeConverter.stringToVersion(randomInt(10) + "." + randomInt(10) + "." + randomInt(10));
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(first, DataType.VERSION, "first"),
                    new TestCaseSupplier.TypedData(second, DataType.VERSION, "second")
                ),
                "CoalesceBytesRefEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.VERSION,
                equalTo(first == null ? second : first)
            );
        }));
        if (DataType.TIME_SERIES_METADATA_DATA_TYPE.supportedVersion().supportedLocally()) {
            noNullsSuppliers.add(
                new TestCaseSupplier(List.of(DataType.TIME_SERIES_METADATA_DATA_TYPE, DataType.TIME_SERIES_METADATA_DATA_TYPE), () -> {
                    var first = randomBoolean()
                        ? null
                        : (BytesRef) EsqlTestUtils.randomLiteral(DataType.TIME_SERIES_METADATA_DATA_TYPE).value();
                    var second = (BytesRef) EsqlTestUtils.randomLiteral(DataType.TIME_SERIES_METADATA_DATA_TYPE).value();
                    return new TestCaseSupplier.TestCase(
                        List.of(
                            new TestCaseSupplier.TypedData(first, DataType.TIME_SERIES_METADATA_DATA_TYPE, "first"),
                            new TestCaseSupplier.TypedData(second, DataType.TIME_SERIES_METADATA_DATA_TYPE, "second")
                        ),
                        "CoalesceBytesRefEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                        DataType.TIME_SERIES_METADATA_DATA_TYPE,
                        equalTo(first == null ? second : first)
                    );
                })
            );
        }
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.DOUBLE, DataType.DOUBLE), () -> {
            Double first = randomBoolean() ? null : randomDouble();
            Double second = randomDouble();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(first, DataType.DOUBLE, "first"),
                    new TestCaseSupplier.TypedData(second, DataType.DOUBLE, "second")
                ),
                "CoalesceDoubleEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.DOUBLE,
                equalTo(first == null ? second : first)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.DATETIME, DataType.DATETIME), () -> {
            Long firstDate = randomBoolean() ? null : ZonedDateTime.parse("2023-12-04T10:15:30Z").toInstant().toEpochMilli();
            Long secondDate = ZonedDateTime.parse("2023-12-05T10:45:00Z").toInstant().toEpochMilli();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(firstDate, DataType.DATETIME, "first"),
                    new TestCaseSupplier.TypedData(secondDate, DataType.DATETIME, "second")
                ),
                "CoalesceLongEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.DATETIME,
                equalTo(firstDate == null ? secondDate : firstDate)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.DATE_NANOS, DataType.DATE_NANOS), () -> {
            Long firstDate = randomBoolean() ? null : randomNonNegativeLong();
            Long secondDate = randomNonNegativeLong();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(firstDate, DataType.DATE_NANOS, "first"),
                    new TestCaseSupplier.TypedData(secondDate, DataType.DATE_NANOS, "second")
                ),
                "CoalesceLongEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.DATE_NANOS,
                equalTo(firstDate == null ? secondDate : firstDate)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.EXPONENTIAL_HISTOGRAM, DataType.EXPONENTIAL_HISTOGRAM), () -> {
            ExponentialHistogram firstHisto = randomBoolean() ? null : EsqlTestUtils.randomExponentialHistogram();
            ExponentialHistogram secondHisto = EsqlTestUtils.randomExponentialHistogram();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(firstHisto, DataType.EXPONENTIAL_HISTOGRAM, "first"),
                    new TestCaseSupplier.TypedData(secondHisto, DataType.EXPONENTIAL_HISTOGRAM, "second")
                ),
                "CoalesceExponentialHistogramEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.EXPONENTIAL_HISTOGRAM,
                equalTo(firstHisto == null ? secondHisto : firstHisto)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.TDIGEST, DataType.TDIGEST), () -> {
            TDigestHolder firstHisto = randomBoolean() ? null : EsqlTestUtils.randomTDigest();
            TDigestHolder secondHisto = EsqlTestUtils.randomTDigest();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(firstHisto, DataType.TDIGEST, "first"),
                    new TestCaseSupplier.TypedData(secondHisto, DataType.TDIGEST, "second")
                ),
                "CoalesceTDigestEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.TDIGEST,
                equalTo(firstHisto == null ? secondHisto : firstHisto)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.DATE_RANGE, DataType.DATE_RANGE), () -> {
            assumeTrue("Requires COALESCE_DATE_RANGE capability", EsqlCapabilities.Cap.COALESCE_DATE_RANGE.isEnabled());
            long from1 = randomMillisUpToYear9999();
            LongRangeBlockBuilder.LongRange first = randomBoolean()
                ? null
                : new LongRangeBlockBuilder.LongRange(from1, randomLongBetween(from1 + 1, MAX_MILLIS_BEFORE_9999));
            long from2 = randomMillisUpToYear9999();
            LongRangeBlockBuilder.LongRange second = new LongRangeBlockBuilder.LongRange(
                from2,
                randomLongBetween(from2 + 1, MAX_MILLIS_BEFORE_9999)
            );
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(first, DataType.DATE_RANGE, "first"),
                    new TestCaseSupplier.TypedData(second, DataType.DATE_RANGE, "second")
                ),
                "CoalesceLongRangeEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.DATE_RANGE,
                equalTo(first == null ? second : first)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.DOUBLE_RANGE, DataType.DOUBLE_RANGE), () -> {
            DoubleRangeBlockBuilder.DoubleRange first = randomBoolean() ? null : TestCaseSupplier.randomDoubleRange();
            DoubleRangeBlockBuilder.DoubleRange second = TestCaseSupplier.randomDoubleRange();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(first, DataType.DOUBLE_RANGE, "first"),
                    new TestCaseSupplier.TypedData(second, DataType.DOUBLE_RANGE, "second")
                ),
                "CoalesceDoubleRangeEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.DOUBLE_RANGE,
                equalTo(first == null ? second : first)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.HISTOGRAM, DataType.HISTOGRAM), () -> {
            BytesRef firstHisto = randomBoolean() ? null : EsqlTestUtils.randomHistogram();
            BytesRef secondHisto = EsqlTestUtils.randomHistogram();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(firstHisto, DataType.HISTOGRAM, "first"),
                    new TestCaseSupplier.TypedData(secondHisto, DataType.HISTOGRAM, "second")
                ),
                "CoalesceBytesRefEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.HISTOGRAM,
                equalTo(firstHisto == null ? secondHisto : firstHisto)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.DENSE_VECTOR, DataType.DENSE_VECTOR), () -> {
            int dimensions = between(64, 128);
            List<Float> firstVector = randomBoolean() ? null : randomDenseVector(dimensions);
            List<Float> secondVector = randomDenseVector(dimensions);
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(firstVector, DataType.DENSE_VECTOR, "first"),
                    new TestCaseSupplier.TypedData(secondVector, DataType.DENSE_VECTOR, "second")
                ),
                "CoalesceFloatEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.DENSE_VECTOR,
                equalTo(firstVector == null ? secondVector : firstVector)
            );
        }));
        noNullsSuppliers.add(new TestCaseSupplier(List.of(DataType.FLATTENED, DataType.FLATTENED), () -> {
            assumeTrue("Requires FLATTENED_DATATYPE capability", EsqlCapabilities.Cap.FLATTENED_DATATYPE.isEnabled());
            BytesRef first = randomBoolean() ? null : FlattenedCases.RANDOM.get();
            BytesRef second = FlattenedCases.RANDOM.get();
            return new TestCaseSupplier.TestCase(
                List.of(
                    new TestCaseSupplier.TypedData(first, DataType.FLATTENED, "first"),
                    new TestCaseSupplier.TypedData(second, DataType.FLATTENED, "second")
                ),
                "CoalesceBytesRefEagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]",
                DataType.FLATTENED,
                equalTo(first == null ? second : first)
            );
        }));
        List<TestCaseSupplier> suppliers = new ArrayList<>(noNullsSuppliers);
        for (TestCaseSupplier s : noNullsSuppliers) {
            for (int nullUpTo = 1; nullUpTo < s.types().size(); nullUpTo++) {
                int finalNullUpTo = nullUpTo;

                // Build cases with nulls up to a point
                suppliers.add(
                    new TestCaseSupplier(nullCaseName(s, nullUpTo, false), s.types(), () -> nullCase(s.get(), finalNullUpTo, false))
                );

                // Now do the same thing, but with the type forced to null
                List<DataType> types = new ArrayList<>(s.types());
                for (int i = 0; i < nullUpTo; i++) {
                    types.set(i, DataType.NULL);
                }
                suppliers.add(new TestCaseSupplier(nullCaseName(s, nullUpTo, true), types, () -> nullCase(s.get(), finalNullUpTo, true)));
            }
        }
        suppliers.add(
            new TestCaseSupplier(
                List.of(DataType.NULL, DataType.NULL),
                () -> new TestCaseSupplier.TestCase(
                    List.of(
                        new TestCaseSupplier.TypedData(null, DataType.NULL, "first"),
                        new TestCaseSupplier.TypedData(null, DataType.NULL, "second")
                    ),
                    "LiteralsEvaluator[lit=null]",
                    DataType.NULL,
                    nullValue()
                )
            )
        );

        FunctionAppliesTo histogramPreviewAppliesTo = appliesTo(FunctionAppliesToLifecycle.PREVIEW, "9.3.0", "", false);
        FunctionAppliesTo histogramGaAppliesTo = appliesTo(FunctionAppliesToLifecycle.GA, "9.4.0", "", true);
        suppliers = TestCaseSupplier.mapTestCases(suppliers, tc -> tc.withData(tc.getData().stream().map(typedData -> {
            DataType type = typedData.type();
            if (type == DataType.HISTOGRAM || type == DataType.EXPONENTIAL_HISTOGRAM || type == DataType.TDIGEST) {
                return typedData.withAppliesTo(histogramPreviewAppliesTo).withAppliesTo(histogramGaAppliesTo);
            }
            return typedData;
        }).toList()));
        return parameterSuppliersFromTypedData(suppliers);
    }

    private static String nullCaseName(TestCaseSupplier supplier, int nullUpTo, boolean forceNullType) {
        StringBuilder name = new StringBuilder();
        for (int i = 0; i < nullUpTo; i++) {
            name.append("null <").append((forceNullType ? DataType.NULL : supplier.types().get(i)).typeName()).append(">, ");
        }
        for (int i = nullUpTo; i < supplier.types().size(); i++) {
            name.append('<').append(supplier.types().get(i).typeName()).append('>');
            if (i != supplier.types().size() - 1) {
                name.append(", ");
            }
        }
        return name.toString();
    }

    private static TestCaseSupplier.TestCase nullCase(TestCaseSupplier.TestCase delegate, int nullUpTo, boolean forceNullType) {
        List<TestCaseSupplier.TypedData> data = new ArrayList<>(delegate.getData());
        for (int i = 0; i < nullUpTo; i++) {
            data.set(i, new TestCaseSupplier.TypedData(null, forceNullType ? DataType.NULL : data.get(i).type(), data.get(i).name()));
        }
        Object expected = data.get(nullUpTo).data();
        if (expected instanceof List<?> l && l.size() == 1) {
            expected = l.get(0);
        }
        return new TestCaseSupplier.TestCase(data, delegate.evaluatorToString(), delegate.expectedType(), equalTo(expected));
    }

    protected static void addSpatialCombinations(List<TestCaseSupplier> suppliers) {
        for (DataType dataType : List.of(
            DataType.GEO_POINT,
            DataType.GEO_SHAPE,
            DataType.CARTESIAN_POINT,
            DataType.CARTESIAN_SHAPE,
            DataType.GEOHASH,
            DataType.GEOTILE,
            DataType.GEOHEX
        )) {
            String blockType = DataType.isGeoGrid(dataType) ? "Long" : "BytesRef";
            TestCaseSupplier.TypedDataSupplier leftDataSupplier = SpatialRelatesFunctionTestCase.testCaseSupplier(dataType, false);
            TestCaseSupplier.TypedDataSupplier rightDataSupplier = SpatialRelatesFunctionTestCase.testCaseSupplier(dataType, false);
            suppliers.add(
                TestCaseSupplier.testCaseSupplier(
                    leftDataSupplier,
                    rightDataSupplier,
                    (l, r) -> equalTo("Coalesce" + blockType + "EagerEvaluator[values=[Attribute[channel=0], Attribute[channel=1]]]"),
                    dataType,
                    (l, r) -> l
                )
            );
        }
    }

    @Override
    protected Coalesce build(Source source, List<Expression> args) {
        return new Coalesce(Source.EMPTY, args.get(0), args.subList(1, args.size()));
    }

    public void testCoalesceIsLazy() {
        List<Expression> sub = new ArrayList<>(testCase.getDataAsFields());
        FieldAttribute evil = new FieldAttribute(
            Source.EMPTY,
            "evil",
            new EsField("evil", sub.get(0).dataType(), Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        sub.add(evil);
        Coalesce exp = build(Source.EMPTY, sub);
        Layout.Builder builder = new Layout.Builder();
        buildLayout(builder, exp);
        Layout layout = builder.build();
        EvaluatorMapper.ToEvaluator toEvaluator = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                if (expression == evil) {
                    return dvrCtx -> new ExpressionEvaluator() {
                        @Override
                        public Block eval(Page page) {
                            throw new AssertionError("shouldn't be called");
                        }

                        @Override
                        public long baseRamBytesUsed() {
                            return 0;
                        }

                        @Override
                        public void close() {}
                    };
                }
                return EvalMapper.toEvaluator(FoldContext.small(), expression, layout);
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }
        };
        try (
            ExpressionEvaluator eval = exp.toEvaluator(toEvaluator).get(driverContext());
            Block block = eval.eval(row(testCase.getDataValues()))
        ) {
            assertThat(toJavaObject(block, 0), testCase.getMatcher());
        }
    }

    /**
     * Over many rows, a child that isn't safe to evaluate eagerly must only see the rows every earlier child left null,
     * while a safe one is run on the whole page.
     */
    public void testLaterChildrenOnlySeeStillNullRows() {
        DataType type = testCase.expectedType();
        assumeFalse("null has no values to merge", type == DataType.NULL);
        ElementType elementType = PlannerUtils.toElementType(type);
        boolean supportsMultiValues = EnumSet.of(
            ElementType.BOOLEAN,
            ElementType.INT,
            ElementType.LONG,
            ElementType.FLOAT,
            ElementType.DOUBLE,
            ElementType.BYTES_REF
        ).contains(elementType);
        List<Expression> fields = new ArrayList<>();
        Layout.Builder builder = new Layout.Builder();
        for (int i = 0; i < 4; i++) {
            EsField esField = new EsField("f" + i, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
            fields.add(new FieldAttribute(Source.EMPTY, "f" + i, esField));
        }
        Coalesce exp = build(Source.EMPTY, fields);
        buildLayout(builder, exp);
        Layout layout = builder.build();

        int positions = between(1, 500);
        List<Boolean> safe = new ArrayList<>(List.of(false, randomBoolean(), randomBoolean(), randomBoolean()));
        Collections.shuffle(safe, random());
        EvaluatorMapper.ToEvaluator toEvaluator = new EvaluatorMapper.ToEvaluator() {
            @Override
            public ExpressionEvaluator.Factory apply(Expression expression) {
                int child = fields.indexOf(expression);
                ExpressionEvaluator.Factory field = EvalMapper.toEvaluator(FoldContext.small(), expression, layout);
                return new ExpressionEvaluator.Factory() {
                    @Override
                    public ExpressionEvaluator get(DriverContext context) {
                        ExpressionEvaluator delegate = field.get(context);
                        return new ExpressionEvaluator() {
                            @Override
                            public Block eval(Page page) {
                                if (safe.get(child)) {
                                    assertThat(page.getPositionCount(), equalTo(positions));
                                } else {
                                    for (int p = 0; p < page.getPositionCount(); p++) {
                                        for (int earlier = 0; earlier < child; earlier++) {
                                            assertTrue(page.getBlock(earlier).isNull(p));
                                        }
                                    }
                                }
                                return delegate.eval(page);
                            }

                            @Override
                            public long baseRamBytesUsed() {
                                return delegate.baseRamBytesUsed();
                            }

                            @Override
                            public void close() {
                                delegate.close();
                            }
                        };
                    }

                    @Override
                    public boolean eagerEvalSafeInLazy() {
                        return safe.get(child);
                    }
                };
            }

            @Override
            public FoldContext foldCtx() {
                return FoldContext.small();
            }
        };

        BlockFactory blockFactory = driverContext().blockFactory();
        Block[] blocks = new Block[fields.size()];
        List<Object> expected = new ArrayList<>(Collections.nCopies(positions, null));
        try {
            for (int f = 0; f < blocks.length; f++) {
                try (Block.Builder values = elementType.newBlockBuilder(positions, blockFactory)) {
                    for (int p = 0; p < positions; p++) {
                        if (randomBoolean()) {
                            values.appendNull();
                            continue;
                        }
                        Object literal = randomLiteral(type).value();
                        if (supportsMultiValues && literal instanceof List<?> == false && randomBoolean()) {
                            literal = List.of(literal, randomLiteral(type).value());
                        }
                        try (Block value = BlockUtils.constantBlock(blockFactory, literal, 1)) {
                            values.copyFrom(value, 0, 1);
                            if (expected.get(p) == null) {
                                expected.set(p, toJavaObject(value, 0));
                            }
                        }
                    }
                    blocks[f] = values.build();
                }
            }
            try (ExpressionEvaluator eval = exp.toEvaluator(toEvaluator).get(driverContext()); Block result = eval.eval(new Page(blocks))) {
                for (int p = 0; p < positions; p++) {
                    assertThat("position " + p, toJavaObject(result, p), equalTo(expected.get(p)));
                }
            }
        } finally {
            Releasables.close(blocks);
        }
    }

    public void testCoalesceNullabilityIsTrue() {
        assertThat(buildFieldExpression(testCase).nullable(), equalTo(Nullability.TRUE));
    }

    public void testCoalesceKnownNullable() {
        List<Expression> sub = new ArrayList<>(testCase.getDataAsFields());
        sub.add(between(0, sub.size()), new Literal(Source.EMPTY, null, sub.get(0).dataType()));
        Coalesce exp = build(Source.EMPTY, testCase.getDataAsFields());
        // Still UNKNOWN - if it were TRUE then an optimizer would replace it with null
        assertThat(exp.nullable(), equalTo(Nullability.TRUE));
    }

    public void testCoalesceNotNullable() {
        List<Expression> sub = new ArrayList<>(testCase.getDataAsFields());
        sub.add(between(0, sub.size()), randomLiteral(sub.get(sub.size() - 1).dataType()));
        Coalesce exp = build(Source.EMPTY, sub);
        // Known not to be nullable because it contains a non-null literal
        if (testCase.expectedType() == DataType.NULL) {
            assertThat(exp.nullable(), equalTo(Nullability.TRUE));
        } else {
            assertThat(exp.nullable(), equalTo(Nullability.FALSE));
        }
    }

    /**
     * Inserts random non-null garbage <strong>around</strong> the expected data and runs COALESCE.
     * <p>
     *     This is important for catching the case where your value is null, but the rest of the block
     *     isn't null. An off-by-one error in the evaluators can break this in a way that the standard
     *     tests weren't catching and this does.
     * </p>
     */
    public void testEvaluateWithGarbage() {
        DriverContext context = driverContext();
        Expression expression = randomBoolean() ? buildDeepCopyOfFieldExpression(testCase) : buildFieldExpression(testCase);
        int positions = between(2, 1024);
        List<TestCaseSupplier.TypedData> data = testCase.getData();
        Page onePositionPage = row(testCase.getDataValues());
        Block[] blocks = new Block[Math.toIntExact(data.stream().filter(d -> d.isForceLiteral() == false).count())];
        int realPosition = between(0, positions - 1);
        try {
            int blocksIndex = 0;
            for (TestCaseSupplier.TypedData d : data) {
                blocks[blocksIndex] = blockWithRandomGarbage(
                    context.blockFactory(),
                    d.type(),
                    onePositionPage.getBlock(blocksIndex),
                    positions,
                    realPosition
                );
                blocksIndex++;
            }
            try (ExpressionEvaluator eval = evaluator(expression).get(context); Block block = eval.eval(new Page(positions, blocks))) {
                assertThat(block.getPositionCount(), is(positions));
                assertThat(toJavaObjectUnsignedLongAware(block, realPosition), testCase.getMatcher());
                assertThat("evaluates to tracked block", block.blockFactory(), sameInstance(context.blockFactory()));
            }
        } finally {
            Releasables.close(onePositionPage::releaseBlocks, Releasables.wrap(blocks));
        }
    }

    private Block blockWithRandomGarbage(
        BlockFactory blockFactory,
        DataType type,
        Block singlePositionBlock,
        int totalPositions,
        int insertLocation
    ) {
        try (Block.Builder builder = PlannerUtils.toElementType(type).newBlockBuilder(totalPositions, blockFactory)) {
            for (int p = 0; p < totalPositions; p++) {
                Block copyFrom = p == insertLocation
                    ? singlePositionBlock
                    : BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), randomLiteral(type).value(), 1);
                builder.copyFrom(copyFrom, 0, 1);
            }
            return builder.build();
        }
    }
}
