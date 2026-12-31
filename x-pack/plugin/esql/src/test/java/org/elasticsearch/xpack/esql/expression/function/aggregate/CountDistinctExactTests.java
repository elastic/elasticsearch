/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.AbstractAggregationTestCase;
import org.elasticsearch.xpack.esql.expression.function.MultiRowTestCaseSupplier;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.equalTo;

public class CountDistinctExactTests extends AbstractAggregationTestCase {
    public CountDistinctExactTests(@Name("TestCase") Supplier<TestCaseSupplier.TestCase> testCaseSupplier) {
        this.testCase = testCaseSupplier.get();
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        return parameterSuppliersFromTypedData(randomizeBytesRefsOffset(suppliers()));
    }

    private static List<TestCaseSupplier> suppliers() {
        var suppliers = new ArrayList<TestCaseSupplier>();
        Stream.of(
            MultiRowTestCaseSupplier.intCases(1, 1000, Integer.MIN_VALUE, Integer.MAX_VALUE, true),
            MultiRowTestCaseSupplier.longCases(1, 1000, Long.MIN_VALUE, Long.MAX_VALUE, true),
            MultiRowTestCaseSupplier.ulongCases(1, 1000, BigInteger.ZERO, UNSIGNED_LONG_MAX, true),
            MultiRowTestCaseSupplier.doubleCases(1, 1000, -Double.MAX_VALUE, Double.MAX_VALUE, true),
            MultiRowTestCaseSupplier.dateCases(1, 1000),
            MultiRowTestCaseSupplier.dateNanosCases(1, 1000),
            MultiRowTestCaseSupplier.booleanCases(1, 1000),
            MultiRowTestCaseSupplier.ipCases(1, 1000),
            MultiRowTestCaseSupplier.versionCases(1, 1000),
            MultiRowTestCaseSupplier.stringCases(1, 1000, DataType.KEYWORD),
            MultiRowTestCaseSupplier.stringCases(1, 1000, DataType.TEXT),
            MultiRowTestCaseSupplier.flattenedCases(1, 20),
            MultiRowTestCaseSupplier.geohashCases(1, 1000),
            MultiRowTestCaseSupplier.geotileCases(1, 1000),
            MultiRowTestCaseSupplier.geohexCases(1, 1000)
        ).flatMap(List::stream).forEach(fieldCaseSupplier -> suppliers.add(makeSupplier(fieldCaseSupplier)));

        for (var dataType : List.of(
            DataType.INTEGER,
            DataType.LONG,
            DataType.UNSIGNED_LONG,
            DataType.DOUBLE,
            DataType.DATETIME,
            DataType.DATE_NANOS,
            DataType.BOOLEAN,
            DataType.IP,
            DataType.VERSION,
            DataType.KEYWORD,
            DataType.TEXT,
            DataType.GEOHASH,
            DataType.GEOTILE,
            DataType.GEOHEX
        )) {
            var emptyFieldSupplier = new TestCaseSupplier.TypedDataSupplier(
                "No rows (" + dataType + ")",
                List::of,
                dataType,
                false,
                true,
                List.of()
            );
            suppliers.add(makeSupplier(emptyFieldSupplier));
        }
        return suppliers;
    }

    @Override
    protected Expression build(Source source, List<Expression> args) {
        return new CountDistinctExact(source, args.getFirst());
    }

    private static TestCaseSupplier makeSupplier(TestCaseSupplier.TypedDataSupplier fieldSupplier) {
        return new TestCaseSupplier(fieldSupplier.name(), List.of(fieldSupplier.type()), () -> {
            var fieldTypedData = fieldSupplier.get();
            var values = fieldTypedData.multiRowData();
            long expected;
            if (fieldTypedData.type() == DataType.DOUBLE) {
                expected = values.stream().filter(Objects::nonNull).mapToLong(v -> Double.doubleToLongBits((Double) v)).distinct().count();
            } else {
                expected = values.stream().filter(Objects::nonNull).distinct().count();
            }
            return new TestCaseSupplier.TestCase(
                List.of(fieldTypedData),
                standardAggregatorNameAllBytesTheSame("CountDistinctExact", fieldTypedData.type()),
                DataType.LONG,
                equalTo(expected)
            );
        });
    }
}
