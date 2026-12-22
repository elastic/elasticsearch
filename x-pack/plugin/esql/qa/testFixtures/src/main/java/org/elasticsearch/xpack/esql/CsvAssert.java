/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.LongRangeBlockBuilder;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Types;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.geometry.utils.Geohash;
import org.elasticsearch.geometry.utils.GeometryValidator;
import org.elasticsearch.geometry.utils.WellKnownText;
import org.elasticsearch.h3.H3;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.bucket.geogrid.GeoTileUtils;
import org.elasticsearch.test.ListMatcher;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.elasticsearch.xpack.versionfield.Version;
import org.hamcrest.Description;
import org.hamcrest.Matchers;
import org.hamcrest.StringDescription;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.lucene.geo.GeoEncodingUtils.decodeLatitude;
import static org.apache.lucene.geo.GeoEncodingUtils.decodeLongitude;
import static org.apache.lucene.geo.GeoEncodingUtils.encodeLatitude;
import static org.apache.lucene.geo.GeoEncodingUtils.encodeLongitude;
import static org.elasticsearch.common.logging.LoggerMessageFormat.format;
import static org.elasticsearch.xpack.esql.CsvTestUtils.TestResults;
import static org.elasticsearch.xpack.esql.CsvTestUtils.Type;
import static org.elasticsearch.xpack.esql.CsvTestUtils.Type.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.CsvTestUtils.Type.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.CsvTestUtils.logMetaData;
import static org.elasticsearch.xpack.esql.core.util.DateUtils.UTC_DATE_TIME_FORMATTER;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.unsignedLongAsNumber;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.CARTESIAN;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.GEO;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.DEFAULT_DATE_NANOS_FORMATTER;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.DEFAULT_DATE_TIME_FORMATTER;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.aggregateMetricDoubleLiteralToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.exponentialHistogramToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.histogramToString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public final class CsvAssert {
    private CsvAssert() {}

    public static void assertMetadata(TestResults expected, List<String> actualNames, List<Type> actualTypes, Logger logger) {
        assertMetadata(expected, actualNames, actualTypes, List.of(), logger);
    }

    public static void assertMetadata(
        TestResults expected,
        List<String> actualNames,
        List<Type> actualTypes,
        List<Page> pages,
        Logger logger
    ) {
        if (logger != null) {
            logMetaData(actualNames, actualTypes, logger);
        }

        var expectedNames = expected.columnNames();
        var expectedTypes = expected.columnTypes();

        assertThat(
            format(null, "Different number of columns returned; expected {} but actual was {}", expectedNames, actualNames),
            actualNames,
            Matchers.hasSize(expectedNames.size())
        );

        // loop through the metadata
        // first check the column names
        // then check the actual types
        for (int column = 0; column < expectedNames.size(); column++) {
            String expectedName = expectedNames.get(column);
            String actualName = actualNames.get(column);

            if (expectedName.equals(actualName) == false) {
                // to help debugging, indicate the previous column (which also happened to match and thus was correct)
                String expectedSet = expectedName;
                String actualSet = actualName;
                if (column > 1) {
                    expectedSet = expectedNames.get(column - 1) + "," + expectedName;
                    actualSet = actualNames.get(column - 1) + "," + actualName;
                }

                assertEquals("Different column name [" + column + "]", expectedSet, actualSet);
            }

            var expectedType = expectedTypes.get(column);
            var actualType = actualTypes.get(column);

            if (actualType == Type.INTEGER && expectedType == Type.LONG) {
                actualType = Type.LONG;
            }
            if (actualType == null) {
                actualType = Type.NULL;
            }

            assertEquals(
                "Different column type for column [" + expectedName + "] (" + expectedType + " != " + actualType + ")",
                expectedType,
                actualType
            );

            // perform another check against each returned page to make sure they have the same metadata
            for (int pageIndex = 0; pageIndex < pages.size(); pageIndex++) {
                var page = pages.get(pageIndex);
                var block = page.getBlock(column);
                var blockType = Type.asType(block.elementType(), actualType);

                if (blockType == Type.LONG
                    && (expectedType == Type.DATETIME
                        || expectedType == Type.DATE_NANOS
                        || expectedType == Type.GEO_POINT
                        || expectedType == Type.CARTESIAN_POINT
                        || expectedType == Type.GEOHASH
                        || expectedType == Type.GEOTILE
                        || expectedType == Type.GEOHEX
                        || expectedType == UNSIGNED_LONG)) {
                    continue;
                }
                if (blockType == Type.KEYWORD
                    && (expectedType == Type.IP
                        || expectedType == Type.VERSION
                        || expectedType == Type.TEXT
                        || expectedType == Type.SEMANTIC_TEXT)) {
                    // Type.asType translates all bytes references into keywords
                    continue;
                }
                if (blockType == Type.FLOAT && expectedType == DENSE_VECTOR) {
                    // DENSE_VECTOR is internally represented as a float block
                    continue;
                }
                if (blockType == Type.NULL) {
                    // Null pages don't have any real type information beyond "it's all null, man"
                    continue;
                }

                assertEquals(
                    format(
                        null,
                        "Different column type for column [{}][{}] as block inside page [{}]; ({} != {})",
                        expectedName,
                        column,
                        pageIndex,
                        expectedType,
                        blockType
                    ),
                    expectedType,
                    blockType
                );
            }
        }
    }

    public static void assertDocumentsFound(String expected, long actual) {
        if (expected != null) {
            assertTrue(
                format(null, "Different numbers of documents found; expected {} but actual was {}", expected, actual),
                CsvAssert.equals(CsvTestUtils.Type.LONG.convert(expected), actual, false)
            );
        }
    }

    public static void assertApproximationApplied(String expected, Boolean actual) {
        if (expected != null) {
            assertEquals("Incorrect approximation_applied", expected, String.valueOf(actual));
        }
    }

    private record DataFailure(int row, int column, Object expected, Object actual) {}

    public static void assertData(
        TestResults expected,
        List<List<Object>> actualValues,
        boolean ignoreOrder,
        boolean ignoreValueOrder,
        Logger logger
    ) {
        assertData(expected, actualValues, ignoreOrder, ignoreValueOrder, logger, (type, o) -> o);
    }

    public static void assertDataWithValueConverter(
        TestResults expected,
        List<List<Object>> actualValues,
        boolean ignoreOrder,
        boolean ignoreValueOrder,
        boolean enableRoundingDoubleValuesOnAsserting,
        Logger logger
    ) {
        assertData(
            expected,
            actualValues,
            ignoreOrder,
            ignoreValueOrder,
            logger,
            new ValueTransformer(enableRoundingDoubleValuesOnAsserting)
        );
    }

    private record ValueTransformer(boolean enableRoundingDoubleValuesOnAsserting) implements BiFunction<Type, Object, Object> {

        @Override
        public Object apply(Type type, Object value) {
            if (value == null) {
                return "null";
            }
            if (value instanceof CsvTestUtils.Range) {
                return value;
            }
            if (type == CsvTestUtils.Type.GEO_POINT || type == CsvTestUtils.Type.CARTESIAN_POINT) {
                // Point tests are failing in clustered integration tests because of tiny precision differences at very small scales
                if (value instanceof String wkt) {
                    try {
                        Geometry geometry = WellKnownText.fromWKT(GeometryValidator.NOOP, false, wkt);
                        if (geometry instanceof Point point) {
                            return normalizedPoint(type, point.getX(), point.getY());
                        }
                    } catch (Throwable ignored) {}
                }
            }
            if (type == CsvTestUtils.Type.EXPONENTIAL_HISTOGRAM) {
                if (value instanceof Map<?, ?> map) {
                    return ExponentialHistogramXContent.parseForTesting(Types.<Map<String, Object>>forciblyCast(map));
                }
                if (value instanceof String json) {
                    try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
                        return ExponentialHistogramXContent.parseForTesting(parser);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            }
            if (value instanceof List<?> vs) {
                return vs.stream().map(v -> apply(type, v)).toList();
            }
            if (type == CsvTestUtils.Type.DOUBLE && enableRoundingDoubleValuesOnAsserting) {
                if (value instanceof Double d) {
                    if (Double.isNaN(d) || Double.isInfinite(d)) {
                        return d;
                    }
                    return new BigDecimal(d).round(new MathContext(7, RoundingMode.HALF_DOWN)).doubleValue();
                } else if (value instanceof String s) {
                    Double nonFinite = nonFiniteDouble(s);
                    if (nonFinite != null) {
                        return nonFinite;
                    }
                    return new BigDecimal(s).round(new MathContext(7, RoundingMode.HALF_DOWN)).doubleValue();
                }
            }
            if (type == CsvTestUtils.Type.TEXT || type == CsvTestUtils.Type.KEYWORD || type == CsvTestUtils.Type.SEMANTIC_TEXT) {
                if (value instanceof String s) {
                    value = s.replaceAll("\\\\n", "\n").replaceAll("\\\\#", "#");
                }
            }
            if (type == CsvTestUtils.Type.DOUBLE) {
                if (value instanceof String s) {
                    Double nonFinite = nonFiniteDouble(s);
                    if (nonFinite != null) {
                        return nonFinite;
                    }
                }
                return ((Number) value).doubleValue();
            }
            if (type == CsvTestUtils.Type.INTEGER) {
                return ((Number) value).intValue();
            }
            if (type == CsvTestUtils.Type.LONG) {
                return ((Number) value).longValue();
            }
            return value.toString();
        }

        /**
         * JSON has no representation for non-finite doubles, so REST responses serialize them as the
         * strings {@code "NaN"}, {@code "Infinity"} and {@code "-Infinity"}; map those back to doubles.
         */
        private static Double nonFiniteDouble(String s) {
            return switch (s) {
                case "NaN" -> Double.NaN;
                case "Infinity" -> Double.POSITIVE_INFINITY;
                case "-Infinity" -> Double.NEGATIVE_INFINITY;
                default -> null;
            };
        }

        private static String normalizedPoint(CsvTestUtils.Type type, double x, double y) {
            if (type == CsvTestUtils.Type.GEO_POINT) {
                return normalizedGeoPoint(x, y);
            }
            return String.format(Locale.ROOT, "POINT (%f %f)", (float) x, (float) y);
        }

        private static String normalizedGeoPoint(double x, double y) {
            x = decodeLongitude(encodeLongitude(x));
            y = decodeLatitude(encodeLatitude(y));
            return String.format(Locale.ROOT, "POINT (%f %f)", x, y);
        }
    }

    private static void assertData(
        TestResults expected,
        List<List<Object>> actualValues,
        boolean ignoreOrder,
        boolean ignoreValueOrder,
        Logger logger,
        BiFunction<Type, Object, Object> valueTransformer
    ) {
        if (ignoreOrder) {
            // Reorder both sides so each expected row lines up with the actual row it was matched to (see pairRowsWithExpected).
            PairedRows paired = pairRowsWithExpected(expected, actualValues, ignoreValueOrder, valueTransformer);
            expected = new TestResults(expected.columnNames(), expected.columnTypes(), paired.expected());
            actualValues = paired.actual();
        }
        var expectedValues = expected.values();
        List<DataFailure> dataFailures = new ArrayList<>();

        for (int row = 0; row < expectedValues.size(); row++) {
            try {
                if (row >= actualValues.size()) {
                    dataFailure(
                        "Expected more data but no more entries found after [" + row + "]",
                        dataFailures,
                        expected,
                        actualValues,
                        valueTransformer
                    );
                }

                if (logger != null) {
                    logger.info(row(actualValues, row));
                }

                List<Object> expectedRow = expectedValues.get(row);
                List<Object> actualRow = actualValues.get(row);

                for (int column = 0; column < expectedRow.size(); column++) {
                    Type expectedType = expected.columnTypes().get(column);
                    Object expectedValue = convertExpectedValue(expectedType, expectedRow.get(column));
                    if (expectedValue == CsvTestUtils.ANY) {
                        continue;
                    }
                    Object actualValue = convertActualValue(expectedType, actualRow.get(column));

                    Object transformedExpected = valueTransformer.apply(expectedType, expectedValue);
                    Object transformedActual = valueTransformer.apply(expectedType, actualValue);

                    if (equals(transformedExpected, transformedActual, ignoreValueOrder) == false) {
                        dataFailures.add(new DataFailure(row, column, transformedExpected, transformedActual));
                    }
                    if (dataFailures.size() > 10) {
                        dataFailure("", dataFailures, expected, actualValues, valueTransformer);
                    }
                }

                if (actualRow.size() != expectedRow.size()) {
                    dataFailure(
                        "Plan has extra columns, returned [" + actualRow.size() + "], expected [" + expectedRow.size() + "]",
                        dataFailures,
                        expected,
                        actualValues,
                        valueTransformer
                    );
                }
            } catch (AssertionError ae) {
                if (logger != null && row + 1 < actualValues.size()) {
                    logger.info("^^^ Assertion failure ^^^");
                    logger.info(row(actualValues, row + 1));
                }
                throw ae;
            }
        }
        if (dataFailures.isEmpty() == false) {
            dataFailure("", dataFailures, expected, actualValues, valueTransformer);
        }
        if (expectedValues.size() < actualValues.size()) {
            dataFailure(
                "Elasticsearch still has data after [" + expectedValues.size() + "] entries",
                dataFailures,
                expected,
                actualValues,
                valueTransformer
            );
        }
    }

    private static boolean equals(Object expected, Object actual, boolean ignoreValueOrder) {
        if (expected instanceof List<?> expectedList && actual instanceof List<?> actualList) {
            if (expectedList.size() != actualList.size()) {
                return false;
            }
            if (ignoreValueOrder) {
                // Each expected element must pair with a distinct equal actual element: a perfect matching between the two, which,
                // the sizes being equal, is multiset equality. A plain element-by-element "find any equal one" would miss that, e.g.
                // accepting actual [a, b] for expected [a, a] by matching both expected a's to the one actual a.
                int[] matched = maximumMatching(expectedList, actualList, (e, a) -> equals(e, a, true));
                for (int m : matched) {
                    if (m == -1) {
                        return false;
                    }
                }
                return true;
            }
            for (int i = 0; i < expectedList.size(); i++) {
                if (equals(expectedList.get(i), actualList.get(i), false) == false) {
                    return false;
                }
            }
            return true;
        } else if (expected instanceof CsvTestUtils.Range expectedRange) {
            return expectedRange.includes(actual);
        } else {
            return Objects.equals(expected, actual);
        }
    }

    private static void dataFailure(
        String description,
        List<DataFailure> dataFailures,
        TestResults expectedValues,
        List<List<Object>> actualValues,
        BiFunction<Type, Object, Object> valueTransformer
    ) {
        var expected = pipeTable(
            "Expected:",
            expectedValues.columnNames(),
            expectedValues.columnTypes(),
            expectedValues.values(),
            (type, value) -> valueTransformer.apply(type, convertExpectedValue(type, value))
        );
        var actual = pipeTable("Actual:", expectedValues.columnNames(), expectedValues.columnTypes(), actualValues, valueTransformer);
        fail(description + System.lineSeparator() + describeFailures(dataFailures) + actual + expected);
    }

    private static final int MAX_ROWS = 50;

    private static String pipeTable(
        String description,
        List<String> headers,
        List<Type> types,
        List<List<Object>> values,
        BiFunction<Type, Object, Object> valueTransformer
    ) {
        int rows = Math.min(MAX_ROWS, values.size());
        int[] width = new int[headers.size()];
        String[][] printableValues = new String[rows][headers.size()];
        for (int c = 0; c < headers.size(); c++) {
            width[c] = header(headers.get(c), types.get(c)).length();
        }
        for (int r = 0; r < rows; r++) {
            assertThat("Mismatched header size and values", headers.size() == values.get(r).size());
            for (int c = 0; c < headers.size(); c++) {
                printableValues[r][c] = String.valueOf(valueTransformer.apply(types.get(c), values.get(r).get(c)));
                width[c] = Math.max(width[c], printableValues[r][c].length());
            }
        }

        var result = new StringBuilder().append(System.lineSeparator()).append(description).append(System.lineSeparator());
        // headers
        appendPaddedValue(result, header(headers.get(0), types.get(0)), width[0]);
        for (int c = 1; c < width.length; c++) {
            result.append(" | ");
            appendPaddedValue(result, header(headers.get(c), types.get(c)), width[c]);
        }
        result.append(System.lineSeparator());
        // values
        for (int r = 0; r < printableValues.length; r++) {
            appendPaddedValue(result, printableValues[r][0], width[0]);
            for (int c = 1; c < printableValues[r].length; c++) {
                result.append(" | ");
                appendPaddedValue(result, printableValues[r][c], width[c]);
            }
            result.append(System.lineSeparator());
        }
        if (values.size() > rows) {
            result.append("...").append(System.lineSeparator());
        }
        return result.toString().replaceAll("\\s+" + System.lineSeparator(), System.lineSeparator());
    }

    private static String header(String name, Type type) {
        return name + ':' + Strings.toLowercaseAscii(type.name());
    }

    private static void appendPaddedValue(StringBuilder result, String value, int width) {
        result.append(value);
        for (int i = 0; i < width - (value != null ? value.length() : 4); i++) {
            result.append(' ');
        }
    }

    private static String describeFailures(List<DataFailure> dataFailures) {
        return "Data mismatch:" + System.lineSeparator() + dataFailures.stream().map(f -> {
            Description description = new StringDescription();
            ListMatcher expected;
            if (f.expected instanceof List<?> e) {
                expected = ListMatcher.matchesList(e);
            } else {
                expected = ListMatcher.matchesList().item(f.expected);
            }
            List<?> actualList;
            if (f.actual instanceof List<?> a) {
                actualList = a;
            } else {
                // Do not use List::of - actual can be null.
                actualList = Collections.singletonList(f.actual);
            }
            expected.describeMismatch(actualList, description);
            String prefix = "row " + f.row + " column " + f.column + ":";
            return prefix + description.toString().replace("\n", "\n" + prefix);
        }).collect(Collectors.joining(System.lineSeparator()));
    }

    /** The expected and actual rows reordered by {@link #pairRowsWithExpected} so {@link #assertData} lines matched rows up by index. */
    private record PairedRows(List<List<Object>> expected, List<List<Object>> actual) {}

    /**
     * Pairs the actual rows with the expected rows for an {@code ignoreOrder:true} comparison and returns both sides reordered so that
     * the row-by-row comparison in {@link #assertData} lines each expected row up with an actual row it accepts.
     * <p>
     * An expected row accepts an actual row when every cell does: an expected {@link CsvTestUtils.Range} accepts a value between its
     * bounds, an expected {@link CsvTestUtils#ANY} accepts anything, and any other expected cell accepts an equal one. Because a range
     * or a wildcard accepts more than one actual value, which actual row an expected row pairs with is an assignment problem, not a sort:
     * sorting both sides and zipping them can pair the wrong rows when a cell's actual value sorts away from where its expected range or
     * wildcard would, e.g. expected {@code [(1..10), (3)]} against actual {@code [(3), (9)]}, or expected {@code [(ANY, a), (b, b)]}
     * against actual {@code [(a, a), (b, b)]}. So this finds a maximum matching between the two sides instead.
     * <p>
     * The matched pairs come first, each at the same index on both sides. Then come the expected rows no actual row was matched to: a
     * spare actual row still left lines up with one of these so the comparison names a real difference, while an expected row past the
     * spare ones has no actual row opposite it and is reported as missing at its own index, rather than being dropped and shifting the
     * rows after it so the comparison blames the wrong actual row (e.g. for expected {@code [a, b, c]} against actual {@code [a, c]},
     * {@code b} is reported missing, not compared against {@code c}). Any actual rows still over are appended, so the comparison reports
     * them as extra data. The matching does not depend on {@code ignoreOrder} being sensible for the spec: a spec whose rows no
     * assignment can pair up fails, just as it did when the rows were sorted.
     */
    private static PairedRows pairRowsWithExpected(
        TestResults expected,
        List<List<Object>> actualValues,
        boolean ignoreValueOrder,
        BiFunction<Type, Object, Object> valueTransformer
    ) {
        List<List<Object>> expectedRows = expected.values();
        // matchedActual[i] is the actual row expected row i is matched to, or -1 if expected row i is unmatched.
        int[] matchedActual = maximumMatching(
            expectedRows,
            actualValues,
            (expectedRow, actualRow) -> rowAccepts(expected, expectedRow, actualRow, ignoreValueOrder, valueTransformer)
        );
        boolean[] actualMatched = new boolean[actualValues.size()];
        for (int matched : matchedActual) {
            if (matched != -1) {
                actualMatched[matched] = true;
            }
        }

        List<List<Object>> orderedExpected = new ArrayList<>(expectedRows.size());
        List<List<Object>> orderedActual = new ArrayList<>(Math.max(expectedRows.size(), actualValues.size()));
        // Matched pairs first, each at the same index on both sides, so the comparison lines them up.
        for (int i = 0; i < expectedRows.size(); i++) {
            if (matchedActual[i] != -1) {
                orderedExpected.add(expectedRows.get(i));
                orderedActual.add(actualValues.get(matchedActual[i]));
            }
        }
        // Then the expected rows no actual row was matched to, so a spare actual row lines up with one or the row is reported missing.
        for (int i = 0; i < expectedRows.size(); i++) {
            if (matchedActual[i] == -1) {
                orderedExpected.add(expectedRows.get(i));
            }
        }
        // Finally any actual rows still over, so the comparison reports them as extra data.
        for (int j = 0; j < actualValues.size(); j++) {
            if (actualMatched[j] == false) {
                orderedActual.add(actualValues.get(j));
            }
        }
        return new PairedRows(orderedExpected, orderedActual);
    }

    /**
     * A maximum bipartite matching between {@code left} and {@code right} under {@code matches}, as an array giving, per left index, the
     * right index it is matched to, or -1 when it is left unmatched. A plain augmenting-path search (Kuhn's algorithm); the row and
     * multivalue counts it runs on are small, so its {@code O(V*E)} cost needs no faster algorithm.
     */
    private static <L, R> int[] maximumMatching(List<L> left, List<R> right, BiPredicate<L, R> matches) {
        // matchedLeft[j] is the left index right index j is matched to, or -1 if right index j is unmatched.
        int[] matchedLeft = new int[right.size()];
        Arrays.fill(matchedLeft, -1);
        for (int i = 0; i < left.size(); i++) {
            augment(i, left, right, matches, new boolean[right.size()], matchedLeft);
        }
        int[] matchedRight = new int[left.size()];
        Arrays.fill(matchedRight, -1);
        for (int j = 0; j < matchedLeft.length; j++) {
            if (matchedLeft[j] != -1) {
                matchedRight[matchedLeft[j]] = j;
            }
        }
        return matchedRight;
    }

    /**
     * Augments the matching along a path from left item {@code i}: finds a right item {@code i} matches that is either free or whose
     * current left item can be re-matched elsewhere, the standard augmenting-path step of a maximum-bipartite-matching search.
     *
     * @return whether left item {@code i} could be matched
     */
    private static <L, R> boolean augment(
        int i,
        List<L> left,
        List<R> right,
        BiPredicate<L, R> matches,
        boolean[] seen,
        int[] matchedLeft
    ) {
        for (int j = 0; j < right.size(); j++) {
            if (seen[j] || matches.test(left.get(i), right.get(j)) == false) {
                continue;
            }
            seen[j] = true;
            if (matchedLeft[j] == -1 || augment(matchedLeft[j], left, right, matches, seen, matchedLeft)) {
                matchedLeft[j] = i;
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the expected row accepts the actual row, cell by cell, by the same rules {@link #assertData} compares a paired row with:
     * an {@link CsvTestUtils#ANY} cell accepts anything, a {@link CsvTestUtils.Range} accepts a value between its bounds, and any other
     * cell accepts an equal one. Rows of different widths never pair, so a column-count difference is reported against a paired row.
     */
    private static boolean rowAccepts(
        TestResults expected,
        List<Object> expectedRow,
        List<Object> actualRow,
        boolean ignoreValueOrder,
        BiFunction<Type, Object, Object> valueTransformer
    ) {
        if (expectedRow.size() != actualRow.size()) {
            return false;
        }
        for (int column = 0; column < expectedRow.size(); column++) {
            Type expectedType = expected.columnTypes().get(column);
            Object expectedValue = convertExpectedValue(expectedType, expectedRow.get(column));
            if (expectedValue == CsvTestUtils.ANY) {
                continue;
            }
            Object actualValue = convertActualValue(expectedType, actualRow.get(column));
            Object transformedExpected = valueTransformer.apply(expectedType, expectedValue);
            Object transformedActual = valueTransformer.apply(expectedType, actualValue);
            if (equals(transformedExpected, transformedActual, ignoreValueOrder) == false) {
                return false;
            }
        }
        return true;
    }

    private static Object convertExpectedValue(Type expectedType, Object expectedValue) {
        if (expectedValue == null) {
            return null;
        }

        // convert the long from CSV back to its STRING form
        return switch (expectedType) {
            case Type.DATETIME -> rebuildExpected(expectedValue, Long.class, x -> UTC_DATE_TIME_FORMATTER.formatMillis((long) x));
            case Type.DATE_NANOS -> rebuildExpected(
                expectedValue,
                Long.class,
                x -> DateFormatter.forPattern("strict_date_optional_time_nanos").formatNanos((long) x)
            );
            case Type.GEO_POINT, Type.GEO_SHAPE -> rebuildExpected(expectedValue, BytesRef.class, x -> GEO.wkbToWkt((BytesRef) x));
            case Type.CARTESIAN_POINT, Type.CARTESIAN_SHAPE -> rebuildExpected(
                expectedValue,
                BytesRef.class,
                x -> CARTESIAN.wkbToWkt((BytesRef) x)
            );
            case Type.GEOHASH -> rebuildExpected(expectedValue, Long.class, x -> Geohash.stringEncode((long) x));
            case Type.GEOTILE -> rebuildExpected(expectedValue, Long.class, x -> GeoTileUtils.stringEncode((long) x));
            case Type.GEOHEX -> rebuildExpected(expectedValue, Long.class, x -> H3.h3ToString((long) x));
            case Type.IP -> // convert BytesRef-packed IP to String, allowing subsequent comparison with what's expected
                rebuildExpected(expectedValue, BytesRef.class, x -> DocValueFormat.IP.format((BytesRef) x));
            case Type.VERSION -> // convert BytesRef-packed Version to String
                rebuildExpected(expectedValue, BytesRef.class, x -> new Version((BytesRef) x).toString());
            case UNSIGNED_LONG -> rebuildExpected(expectedValue, Long.class, x -> unsignedLongAsNumber((long) x));
            case AGGREGATE_METRIC_DOUBLE -> rebuildExpected(
                expectedValue,
                AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral.class,
                x -> aggregateMetricDoubleLiteralToString((AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral) x)
            );
            case EXPONENTIAL_HISTOGRAM -> rebuildExpected(
                expectedValue,
                ExponentialHistogram.class,
                x -> exponentialHistogramToString((ExponentialHistogram) x)
            );
            case HISTOGRAM -> rebuildExpected(expectedValue, BytesRef.class, x -> histogramToString((BytesRef) x));
            case DATE_RANGE -> rebuildExpected(
                expectedValue,
                LongRangeBlockBuilder.LongRange.class,
                x -> EsqlDataTypeConverter.dateRangeToString((LongRangeBlockBuilder.LongRange) x)
            );
            case DOUBLE_RANGE -> rebuildExpected(
                expectedValue,
                DoubleRangeBlockBuilder.DoubleRange.class,
                x -> EsqlDataTypeConverter.doubleRangeToString((DoubleRangeBlockBuilder.DoubleRange) x)
            );
            case INTEGER, LONG, DOUBLE, FLOAT, HALF_FLOAT, SCALED_FLOAT, KEYWORD, TEXT, SEMANTIC_TEXT, IP_RANGE, JSON, NULL, BOOLEAN,
                DENSE_VECTOR, TDIGEST, UNSUPPORTED, FLATTENED, SOURCE, NESTED -> expectedValue;
        };
    }

    private static Object convertActualValue(Type expectedType, Object actualValue) {
        if (actualValue == null) {
            return null;
        }

        // The CSV assertions expect UTC dates
        return switch (expectedType) {
            case Type.DATETIME -> rebuildExpected(
                actualValue,
                String.class,
                x -> DEFAULT_DATE_TIME_FORMATTER.formatMillis(DEFAULT_DATE_TIME_FORMATTER.parseMillis((String) x))
            );
            case Type.DATE_NANOS -> rebuildExpected(
                actualValue,
                String.class,
                x -> DEFAULT_DATE_NANOS_FORMATTER.formatNanos(DEFAULT_DATE_NANOS_FORMATTER.parseNanos((String) x))
            );
            case NESTED -> {
                if (actualValue instanceof String json) {
                    yield json;
                }
                // REST tests return the nested objects of a row as a list of maps, and the assertions are json arrays
                try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
                    builder.value(actualValue);
                    yield BytesReference.bytes(builder).utf8ToString();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            case FLATTENED, SOURCE -> {
                if (actualValue instanceof List<?> list) {
                    // REST tests return List<Map> for multi-value flattened (e.g. from mv_append)
                    yield list.stream().map(CsvAssert::convertActualFlattenedValue).toList();
                }
                yield convertActualFlattenedValue(actualValue);
            }
            default -> actualValue;
        };
    }

    private static Object convertActualFlattenedValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            // REST tests come back as a LinkedHashMap and our assertions are json strings.
            // So we convert to json strings. This preserves order *because* of the LinkedHashMap.
            @SuppressWarnings("unchecked")
            Map<String, Object> typedMap = (Map<String, Object>) map;
            try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
                builder.map(typedMap);
                return BytesReference.bytes(builder).utf8ToString();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        // A FLATTENED value under CsvIT is already a JSON string from the block loader, so compare it directly. A SOURCE value is always
        // a Map and never reaches this point.
        return value;
    }

    private static Object rebuildExpected(Object expectedValue, Class<?> clazz, Function<Object, Object> mapper) {
        if (List.class.isAssignableFrom(expectedValue.getClass())) {
            assertThat(((List<?>) expectedValue).get(0), instanceOf(clazz));
            return ((List<?>) expectedValue).stream().map(mapper).toList();
        } else {
            assertThat(expectedValue, instanceOf(clazz));
            return mapper.apply(expectedValue);
        }
    }

    static String row(List<List<Object>> values, int row) {
        return values.get(row).toString();
    }
}
