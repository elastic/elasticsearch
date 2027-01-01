/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.index.IndexSource;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.AggregateMetricDoubleArrayBlock;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.ExponentialHistogramBlockBuilder;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongRangeBlockBuilder;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestBlockBuilder;
import org.elasticsearch.compute.data.TDigestHolder;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramCircuitBreaker;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class PageToEscfBatchTests extends ComputeTestCase {
    private static final BigInteger UNSIGNED_LONG_MAX = BigInteger.TWO.pow(64).subtract(BigInteger.ONE);

    private final MockBigArrays bigArrays;

    public PageToEscfBatchTests() {
        bigArrays = new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), ByteSizeValue.ofGb(1));
    }

    public void testLong() throws IOException {
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(2)) {
            b.appendLong(10_000_000_000L);
            b.appendLong(-10_000_000_000L);
            assertThat(
                rows(List.of(DataType.LONG), b.build()),
                equalTo(List.of(Map.of("c0", 10_000_000_000L), Map.of("c0", -10_000_000_000L)))
            );
        }
    }

    public void testInteger() throws IOException {
        try (IntBlock.Builder b = blockFactory().newIntBlockBuilder(2)) {
            b.appendInt(42);
            b.appendInt(-1);
            assertThat(rows(List.of(DataType.INTEGER), b.build()), equalTo(List.of(Map.of("c0", 42), Map.of("c0", -1))));
        }
    }

    public void testDouble() throws IOException {
        try (DoubleBlock.Builder b = blockFactory().newDoubleBlockBuilder(2)) {
            b.appendDouble(1.5);
            b.appendDouble(-3.14);
            assertThat(rows(List.of(DataType.DOUBLE), b.build()), equalTo(List.of(Map.of("c0", 1.5), Map.of("c0", -3.14))));
        }
    }

    // A single value next to a multi-value of the same column is an array of one, and a null stays absent
    public void testMultiValuedLong() throws IOException {
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(3)) {
            b.beginPositionEntry().appendLong(10_000_000_000L).appendLong(20_000_000_000L).endPositionEntry();
            b.appendLong(30_000_000_000L);
            b.appendNull();
            assertThat(
                rows(List.of(DataType.LONG), b.build()),
                equalTo(List.of(Map.of("c0", List.of(10_000_000_000L, 20_000_000_000L)), Map.of("c0", List.of(30_000_000_000L)), Map.of()))
            );
        }
    }

    public void testMultiValuedDouble() throws IOException {
        try (DoubleBlock.Builder b = blockFactory().newDoubleBlockBuilder(2)) {
            b.beginPositionEntry().appendDouble(1.1).appendDouble(2.2).endPositionEntry();
            b.appendDouble(3.3);
            assertThat(
                rows(List.of(DataType.DOUBLE), b.build()),
                equalTo(List.of(Map.of("c0", List.of(1.1, 2.2)), Map.of("c0", List.of(3.3))))
            );
        }
    }

    /**
     * A column that holds single values in its first pages and a multi-value in a later one is an array column, which the batch
     * mappers take, and not a union. Its rows without a value stay absent.
     */
    public void testMultiValueInALaterPageMakesAnArrayColumn() throws IOException {
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler())) {
            try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(2)) {
                b.appendLong(1L);
                b.appendNull();
                appendPage(builder, List.of(DataType.LONG), b.build());
            }
            try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(2)) {
                b.beginPositionEntry().appendLong(2L).appendLong(3L).endPositionEntry();
                b.appendLong(4L);
                appendPage(builder, List.of(DataType.LONG), b.build());
            }
            try (EscfBatch batch = builder.build()) {
                assertThat(EscfColumnKind.name(batch.column(0).kind()), equalTo(EscfColumnKind.name(EscfColumnKind.ARRAY)));
                assertThat(
                    toMaps(batch),
                    equalTo(List.of(Map.of("c0", List.of(1)), Map.of(), Map.of("c0", List.of(2, 3)), Map.of("c0", List.of(4))))
                );
            }
        }
    }

    /** Booleans have no array column, so a boolean column with a multi-value in a later page is still a union. */
    public void testBooleanMultiValueInALaterPageMakesAUnion() throws IOException {
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler())) {
            try (BooleanBlock.Builder b = blockFactory().newBooleanBlockBuilder(2)) {
                b.appendBoolean(true);
                b.appendNull();
                appendPage(builder, List.of(DataType.BOOLEAN), b.build());
            }
            try (BooleanBlock.Builder b = blockFactory().newBooleanBlockBuilder(2)) {
                b.beginPositionEntry().appendBoolean(true).appendBoolean(false).endPositionEntry();
                b.appendBoolean(false);
                appendPage(builder, List.of(DataType.BOOLEAN), b.build());
            }
            try (EscfBatch batch = builder.build()) {
                assertThat(EscfColumnKind.name(batch.column(0).kind()), equalTo(EscfColumnKind.name(EscfColumnKind.UNION)));
                assertThat(
                    toMaps(batch),
                    equalTo(List.of(Map.of("c0", true), Map.of(), Map.of("c0", List.of(true, false)), Map.of("c0", false)))
                );
            }
        }
    }

    public void testBoolean() throws IOException {
        try (BooleanBlock.Builder b = blockFactory().newBooleanBlockBuilder(2)) {
            b.appendBoolean(true);
            b.appendBoolean(false);
            assertThat(rows(List.of(DataType.BOOLEAN), b.build()), equalTo(List.of(Map.of("c0", true), Map.of("c0", false))));
        }
    }

    public void testMultiValuedBoolean() throws IOException {
        try (BooleanBlock.Builder b = blockFactory().newBooleanBlockBuilder(2)) {
            b.beginPositionEntry().appendBoolean(true).appendBoolean(false).endPositionEntry();
            b.appendBoolean(true);
            assertThat(
                rows(List.of(DataType.BOOLEAN), b.build()),
                equalTo(List.of(Map.of("c0", List.of(true, false)), Map.of("c0", true)))
            );
        }
    }

    public void testKeyword() throws IOException {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(2)) {
            b.appendBytesRef(new BytesRef("hello"));
            b.appendNull();
            assertThat(rows(List.of(DataType.KEYWORD), b.build()), equalTo(List.of(Map.of("c0", "hello"), Map.of())));
        }
    }

    public void testMultiValuedKeyword() throws IOException {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(2)) {
            b.beginPositionEntry().appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).endPositionEntry();
            b.appendBytesRef(new BytesRef("c"));
            assertThat(
                rows(List.of(DataType.KEYWORD), b.build()),
                equalTo(List.of(Map.of("c0", List.of("a", "b")), Map.of("c0", List.of("c"))))
            );
        }
    }

    public void testPageSpanningKeywordsAreCopied() throws IOException {
        byte[] first = filled((byte) 'a');
        byte[] second = filled((byte) 'b');
        try (
            BytesRefBlock.Builder left = blockFactory().newBytesRefBlockBuilder(1);
            BytesRefBlock.Builder right = blockFactory().newBytesRefBlockBuilder(1)
        ) {
            left.appendBytesRef(new BytesRef(first));
            right.appendBytesRef(new BytesRef(second));
            Map<String, String> c0 = Map.of("c0", string(first), "c1", string(second));
            assertThat(rows(List.of(DataType.KEYWORD, DataType.KEYWORD), left.build(), right.build()), equalTo(List.of(c0)));
        }
        try (BytesRefBlock.Builder values = blockFactory().newBytesRefBlockBuilder(1)) {
            values.beginPositionEntry().appendBytesRef(new BytesRef(first)).appendBytesRef(new BytesRef(second)).endPositionEntry();
            List<Map<String, List<String>>> c0 = List.of(Map.of("c0", List.of(string(first), string(second))));
            assertThat(rows(List.of(DataType.KEYWORD), values.build()), equalTo(c0));
        }
    }

    private static byte[] filled(byte value) {
        byte[] bytes = new byte[20000];
        java.util.Arrays.fill(bytes, value);
        return bytes;
    }

    public void testDatetimeUsesUtc() throws IOException {
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(1)) {
            b.appendLong(1_750_000_000_000L);
            assertThat(rows(List.of(DataType.DATETIME), b.build()), equalTo(List.of(Map.of("c0", "2025-06-15T15:06:40.000Z"))));
        }
    }

    public void testDateNanos() throws IOException {
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(1)) {
            b.appendLong(1_000_000_001L);
            assertThat(rows(List.of(DataType.DATE_NANOS), b.build()), equalTo(List.of(Map.of("c0", "1970-01-01T00:00:01.000000001Z"))));
        }
    }

    public void testIp() throws IOException {
        BytesRef ipBytes = new BytesRef(InetAddressPoint.encode(InetAddresses.forString("192.168.1.1")));
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.appendBytesRef(ipBytes);
            assertThat(rows(List.of(DataType.IP), b.build()), equalTo(List.of(Map.of("c0", "192.168.1.1"))));
        }
    }

    public void testUnsignedLongBelowLongMax() throws IOException {
        long encoded = NumericUtils.asLongUnsigned(BigInteger.valueOf(42L));
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(1)) {
            b.appendLong(encoded);
            assertThat(rows(List.of(DataType.UNSIGNED_LONG), b.build()), equalTo(List.of(Map.of("c0", 42))));
        }
    }

    // A JSON number above Long.MAX_VALUE cannot be stored as a long, so it is written as the decimal string an unsigned_long parses
    public void testUnsignedLongAboveLongMaxIsWrittenAsADecimalString() throws IOException {
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(2)) {
            b.appendLong(NumericUtils.asLongUnsigned(oversizedInteger()));
            b.appendLong(NumericUtils.asLongUnsigned(UNSIGNED_LONG_MAX));
            assertThat(
                rows(List.of(DataType.UNSIGNED_LONG), b.build()),
                equalTo(List.of(Map.of("c0", oversizedInteger().toString()), Map.of("c0", UNSIGNED_LONG_MAX.toString())))
            );
        }
    }

    public void testUnsignedLongArrayAboveLongMaxMixesNumbersAndDecimalStrings() throws IOException {
        int small = 7;
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(1)) {
            b.beginPositionEntry()
                .appendLong(NumericUtils.asLongUnsigned(BigInteger.valueOf(small)))
                .appendLong(NumericUtils.asLongUnsigned(UNSIGNED_LONG_MAX))
                .endPositionEntry();
            assertThat(
                rows(List.of(DataType.UNSIGNED_LONG), b.build()),
                equalTo(List.of(Map.of("c0", List.of(small, UNSIGNED_LONG_MAX.toString()))))
            );
        }
    }

    public void testUnsignedLongBelowLongMaxIsWrittenAsALong() throws IOException {
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(1)) {
            b.appendLong(NumericUtils.asLongUnsigned(BigInteger.valueOf(42L)));
            assertThat(rows(List.of(DataType.UNSIGNED_LONG), b.build()), equalTo(List.of(Map.of("c0", 42))));
        }
    }

    public void testSingleStringBeforeAMultiValueIsAnArrayOfOne() throws IOException {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(2)) {
            b.appendBytesRef(new BytesRef("c"));
            b.beginPositionEntry().appendBytesRef(new BytesRef("a")).appendBytesRef(new BytesRef("b")).endPositionEntry();
            assertThat(
                rows(List.of(DataType.KEYWORD), b.build()),
                equalTo(List.of(Map.of("c0", List.of("c")), Map.of("c0", List.of("a", "b"))))
            );
        }
    }

    public void testSourceBigIntegerIsRejected() {
        assertSourceRejected("{\"n\":" + oversizedInteger() + "}");
    }

    public void testSourceNestedBigIntegerIsRejected() {
        String big = oversizedInteger().toString();
        assertSourceRejected("{\"a\":{\"n\":" + big + "}}");
        assertSourceRejected("{\"a\":[1," + big + "]}");
        assertSourceRejected("{\"a\":[{\"n\":" + big + "}]}");
    }

    public void testMultiValueSourceIsRejected() {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.beginPositionEntry().appendBytesRef(new BytesRef("{\"n\":1}")).appendBytesRef(new BytesRef("{\"n\":2}")).endPositionEntry();
            EsqlIllegalArgumentException e = expectThrows(
                EsqlIllegalArgumentException.class,
                () -> rows(List.of(DataType.SOURCE), b.build())
            );
            assertThat(e.getMessage(), containsString("multi-value SOURCE"));
        }
    }

    private void assertSourceRejected(String json) {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.appendBytesRef(new BytesRef(json));
            EsqlIllegalArgumentException e = expectThrows(
                EsqlIllegalArgumentException.class,
                () -> rows(List.of(DataType.SOURCE), b.build())
            );
            assertThat(json, e.getMessage(), containsString("SOURCE"));
        }
    }

    private static BigInteger oversizedInteger() {
        return BigInteger.TWO.pow(63).add(BigInteger.ONE);
    }

    public void testSourceColumnIsAnObject() throws IOException {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.appendBytesRef(new BytesRef("{\"n\":1}"));
            assertThat(rows(List.of(DataType.SOURCE), b.build()), equalTo(List.of(Map.of("c0", Map.of("n", 1)))));
        }
    }

    public void testDenseVectorPreservesShortestDecimal() throws IOException {
        try (FloatBlock.Builder b = blockFactory().newFloatBlockBuilder(1)) {
            b.appendFloat(1.1f);
            List<Map<String, Object>> maps = rows(List.of(DataType.DENSE_VECTOR), b.build());
            assertThat(maps, hasSize(1));
            assertThat(maps.getFirst().get("c0"), equalTo(1.1));
        }
    }

    public void testMultiValuedDenseVectorIsNumeric() throws IOException {
        try (FloatBlock.Builder b = blockFactory().newFloatBlockBuilder(1)) {
            b.beginPositionEntry().appendFloat(1.5f).appendFloat(2.5f).endPositionEntry();
            assertThat(rows(List.of(DataType.DENSE_VECTOR), b.build()), equalTo(List.of(Map.of("c0", List.of(1.5, 2.5)))));
        }
    }

    public void testDoubleRangeIsAnObjectWithAnExclusiveUpperBoundAndNullForAnOpenBound() throws IOException {
        try (DoubleRangeBlockBuilder b = blockFactory().newDoubleRangeBlockBuilder(4)) {
            b.appendDoubleRange(1.0, 2.0);
            b.appendDoubleRange(1.5, Double.POSITIVE_INFINITY);
            b.appendDoubleRange(Double.NEGATIVE_INFINITY, 2.5);
            b.appendDoubleRange(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY);
            assertThat(
                rows(List.of(DataType.DOUBLE_RANGE), b.build()),
                equalTo(
                    List.of(
                        Map.of("c0", Map.of("gte", 1.0, "lt", 2.0)),
                        Map.of("c0", nullableMap("gte", 1.5, "lt", null)),
                        Map.of("c0", nullableMap("gte", null, "lt", 2.5)),
                        Map.of("c0", nullableMap("gte", null, "lt", null))
                    )
                )
            );
        }
    }

    public void testDateRangeIsAnObjectWithAnExclusiveUpperBoundAndNullForAnOpenBound() throws IOException {
        try (LongRangeBlockBuilder b = blockFactory().newLongRangeBlockBuilder(4)) {
            b.appendLongRange(1_768_480_496_789L, 1_768_566_896_789L);
            b.appendLongRange(1_768_480_496_789L, Long.MAX_VALUE);
            b.appendLongRange(Long.MIN_VALUE, 1_768_566_896_789L);
            b.appendLongRange(Long.MIN_VALUE, Long.MAX_VALUE);
            assertThat(
                rows(List.of(DataType.DATE_RANGE), b.build()),
                equalTo(
                    List.of(
                        Map.of("c0", Map.of("gte", "2026-01-15T12:34:56.789Z", "lt", "2026-01-16T12:34:56.789Z")),
                        Map.of("c0", nullableMap("gte", "2026-01-15T12:34:56.789Z", "lt", null)),
                        Map.of("c0", nullableMap("gte", null, "lt", "2026-01-16T12:34:56.789Z")),
                        Map.of("c0", nullableMap("gte", null, "lt", null))
                    )
                )
            );
        }
    }

    // The same shape as a single-valued range, so that a dynamic destination accepts both
    public void testMultiValuedDoubleRangeIsAnArrayOfObjects() throws IOException {
        try (DoubleRangeBlockBuilder b = blockFactory().newDoubleRangeBlockBuilder(1)) {
            b.beginPositionEntry().appendDoubleRange(1.0, 2.0).appendDoubleRange(3.0, Double.POSITIVE_INFINITY).endPositionEntry();
            assertThat(
                rows(List.of(DataType.DOUBLE_RANGE), b.build()),
                equalTo(List.of(Map.of("c0", List.of(Map.of("gte", 1.0, "lt", 2.0), nullableMap("gte", 3.0, "lt", null)))))
            );
        }
    }

    public void testMultiValuedDateRangeIsAnArrayOfObjects() throws IOException {
        try (LongRangeBlockBuilder b = blockFactory().newLongRangeBlockBuilder(1)) {
            b.beginPositionEntry()
                .appendLongRange(1_768_480_496_789L, 1_768_566_896_789L)
                .appendLongRange(Long.MIN_VALUE, 0L)
                .endPositionEntry();
            assertThat(
                rows(List.of(DataType.DATE_RANGE), b.build()),
                equalTo(
                    List.of(
                        Map.of(
                            "c0",
                            List.of(
                                Map.of("gte", "2026-01-15T12:34:56.789Z", "lt", "2026-01-16T12:34:56.789Z"),
                                nullableMap("gte", null, "lt", "1970-01-01T00:00:00.000Z")
                            )
                        )
                    )
                )
            );
        }
    }

    // The same shape as a single-valued point, so that a dynamic destination accepts both
    public void testMultiValuedGeoPointIsAnArrayOfLatAndLonObjects() throws IOException {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.beginPositionEntry()
                .appendBytesRef(SpatialCoordinateTypes.GEO.wktToWkb("POINT(1 2)"))
                .appendBytesRef(SpatialCoordinateTypes.GEO.wktToWkb("POINT(3 4)"))
                .endPositionEntry();
            assertThat(
                rows(List.of(DataType.GEO_POINT), b.build()),
                equalTo(List.of(Map.of("c0", List.of(Map.of("lat", 2.0, "lon", 1.0), Map.of("lat", 4.0, "lon", 3.0)))))
            );
        }
    }

    public void testSingleValuedGeoPointIsALatAndLonObject() throws IOException {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.appendBytesRef(SpatialCoordinateTypes.GEO.wktToWkb("POINT(1 2)"));
            assertThat(rows(List.of(DataType.GEO_POINT), b.build()), equalTo(List.of(Map.of("c0", Map.of("lat", 2.0, "lon", 1.0)))));
        }
    }

    public void testAggregateMetricDoubleIsAnObjectOfItsMetrics() throws IOException {
        List<AggregateMetricDoubleLiteral> values = List.of(
            new AggregateMetricDoubleLiteral(1.5, 2.5, 4.0, 2),
            new AggregateMetricDoubleLiteral(null, null, 3.0, 1)
        );
        List<List<String>> leafs = List.of(List.of("c0.min", "c0.max", "c0.sum", "c0.value_count"), List.of("c0.sum", "c0.value_count"));
        List<Map<String, Object>> sources = List.of(
            Map.of("min", 1.5, "max", 2.5, "sum", 4.0, "value_count", 2),
            Map.of("sum", 3.0, "value_count", 1)
        );
        for (int i = 0; i < values.size(); i++) {
            assertThat(leafs(List.of(DataType.AGGREGATE_METRIC_DOUBLE), aggregateMetricDouble(values.get(i))), equalTo(leafs.get(i)));
            assertThat(
                rows(List.of(DataType.AGGREGATE_METRIC_DOUBLE), aggregateMetricDouble(values.get(i))),
                equalTo(List.of(Map.of("c0", sources.get(i))))
            );
        }
    }

    /**
     * Each metric is read at the row of the value. A field that is mapped without a metric reads it as a block of nulls only,
     * which has no values to give an index of, so its index says nothing about where the values of the other metrics are.
     */
    public void testAggregateMetricDoubleRowsWithoutAMetricKeepTheirOwnMetrics() throws IOException {
        Block block;
        try (
            DoubleBlock.Builder max = blockFactory().newDoubleBlockBuilder(3);
            DoubleBlock.Builder sum = blockFactory().newDoubleBlockBuilder(3);
            IntBlock.Builder count = blockFactory().newIntBlockBuilder(3)
        ) {
            max.appendDouble(2.0).appendNull().appendDouble(6.0);
            sum.appendDouble(3.0).appendDouble(5.0).appendDouble(7.0);
            count.appendInt(1).appendInt(2).appendInt(3);
            block = new AggregateMetricDoubleArrayBlock(
                (DoubleBlock) blockFactory().newConstantNullBlock(3),
                max.build(),
                sum.build(),
                count.build()
            );
        }
        assertThat(
            rows(List.of(DataType.AGGREGATE_METRIC_DOUBLE), block),
            equalTo(
                List.of(
                    Map.of("c0", Map.of("max", 2.0, "sum", 3.0, "value_count", 1)),
                    Map.of("c0", Map.of("sum", 5.0, "value_count", 2)),
                    Map.of("c0", Map.of("max", 6.0, "sum", 7.0, "value_count", 3))
                )
            )
        );
    }

    /**
     * An exponential histogram is written from its value, with the fields that ES|QL shows it with, the nested ones included. It
     * has no limit on its buckets, which the text that ES|QL shows has.
     */
    public void testExponentialHistogramsAreWrittenAsEsqlShowsThem() throws IOException {
        int count = between(1, 20);
        List<Map<String, Object>> expected = new ArrayList<>();
        try (ExponentialHistogramBlockBuilder b = blockFactory().newExponentialHistogramBlockBuilder(count)) {
            for (int i = 0; i < count; i++) {
                ExponentialHistogram histogram = BlockTestUtils.randomExponentialHistogram();
                b.append(histogram);
                expected.add(Map.of("c0", parse(EsqlDataTypeConverter.exponentialHistogramToString(histogram))));
            }
            assertThat(rows(List.of(DataType.EXPONENTIAL_HISTOGRAM), b.build()), equalTo(expected));
        }
    }

    public void testExponentialHistogramLeafs() {
        ExponentialHistogram histogram = ExponentialHistogram.create(
            10,
            ExponentialHistogramCircuitBreaker.noop(),
            new double[] { -2, -1, 0, 0, 1, 2, 3 }
        );
        try (ExponentialHistogramBlockBuilder b = blockFactory().newExponentialHistogramBlockBuilder(1)) {
            assertThat(
                leafs(List.of(DataType.EXPONENTIAL_HISTOGRAM), b.append(histogram).build()),
                equalTo(
                    List.of(
                        "c0.scale",
                        "c0.sum",
                        "c0.min",
                        "c0.max",
                        "c0.zero.count",
                        "c0.positive.indices",
                        "c0.positive.counts",
                        "c0.negative.indices",
                        "c0.negative.counts"
                    )
                )
            );
        }
    }

    /** A t-digest is written from its centroids, with the fields that ES|QL shows it with. */
    public void testTDigestsAreWrittenAsEsqlShowsThem() throws IOException {
        int count = between(1, 20);
        List<Map<String, Object>> expected = new ArrayList<>();
        try (TDigestBlockBuilder b = blockFactory().newTDigestBlockBuilder(count)) {
            for (int i = 0; i < count; i++) {
                TDigestHolder digest = rarely() ? TDigestHolder.empty() : BlockTestUtils.randomTDigest();
                b.appendTDigest(digest);
                expected.add(Map.of("c0", parse(EsqlDataTypeConverter.tDigestToString(digest))));
            }
            assertThat(rows(List.of(DataType.TDIGEST), b.build()), equalTo(expected));
        }
    }

    /** A digest without centroids has empty arrays, which a column cannot tell the type of, so it is written whole. */
    public void testTDigestWithoutCentroidsIsWrittenWhole() throws IOException {
        try (TDigestBlockBuilder b = blockFactory().newTDigestBlockBuilder(2)) {
            assertThat(leafs(List.of(DataType.TDIGEST), b.appendTDigest(TDigestHolder.empty()).build()), equalTo(List.of("c0")));
        }
        try (TDigestBlockBuilder b = blockFactory().newTDigestBlockBuilder(1)) {
            assertThat(
                rows(List.of(DataType.TDIGEST), b.appendTDigest(TDigestHolder.empty()).build()),
                equalTo(List.of(Map.of("c0", Map.of("centroids", List.of(), "counts", List.of()))))
            );
        }
        try (TDigestBlockBuilder b = blockFactory().newTDigestBlockBuilder(1)) {
            assertThat(
                leafs(List.of(DataType.TDIGEST), b.appendTDigest(BlockTestUtils.randomTDigest()).build()),
                equalTo(List.of("c0.min", "c0.max", "c0.sum", "c0.centroids", "c0.counts"))
            );
        }
    }

    private static Map<String, Object> parse(String json) {
        return XContentHelper.convertToMap(new BytesArray(json), false, XContentType.JSON).v2();
    }

    public void testHistogramIsAnObjectOfItsValuesAndCounts() throws IOException {
        assertThat(leafs(List.of(DataType.HISTOGRAM), histogram()), equalTo(List.of("c0.values", "c0.counts")));
        assertThat(
            rows(List.of(DataType.HISTOGRAM), histogram()),
            equalTo(List.of(Map.of("c0", Map.of("values", List.of(0.1, 0.5), "counts", List.of(3, 7)))))
        );
    }

    /**
     * The columns that are keys of a field that takes its value as one object, such as a histogram, are written as that object,
     * since a destination that reads each dotted name on its own sees them as two objects, each with a key of the one that it needs.
     * A column that is not a key of it is written by its name.
     */
    public void testColumnsThatAreKeysOfAnObjectValuedFieldAreWrittenAsOneObject() throws IOException {
        try (
            DoubleBlock.Builder p75 = blockFactory().newDoubleBlockBuilder(1);
            DoubleBlock.Builder values = blockFactory().newDoubleBlockBuilder(1);
            LongBlock.Builder counts = blockFactory().newLongBlockBuilder(1);
            BytesRefBlock.Builder id = blockFactory().newBytesRefBlockBuilder(1)
        ) {
            p75.appendDouble(120.5);
            values.beginPositionEntry().appendDouble(100.0).appendDouble(200.0).appendDouble(400.0).endPositionEntry();
            counts.beginPositionEntry().appendLong(3).appendLong(2).appendLong(1).endPositionEntry();
            id.appendBytesRef(new BytesRef("h1"));
            assertThat(
                rows(
                    List.of("load_time.p75", "load_time.histogram.values", "load_time.histogram.counts", "_id"),
                    new String[] { null, "load_time.histogram", "load_time.histogram", null },
                    List.of(DataType.DOUBLE, DataType.DOUBLE, DataType.LONG, DataType.KEYWORD),
                    p75.build(),
                    values.build(),
                    counts.build(),
                    id.build()
                ),
                equalTo(
                    List.of(
                        Map.of(
                            "load_time.p75",
                            120.5,
                            "load_time.histogram",
                            Map.of("values", List.of(100.0, 200.0, 400.0), "counts", List.of(3, 2, 1)),
                            "_id",
                            "h1"
                        )
                    )
                )
            );
        }
    }

    /** The dots of a key after the name of its field are objects within the object of the field, as the field reads them. */
    public void testKeyWithADottedPathIsWrittenAsObjectsWithinTheObject() throws IOException {
        try (
            IntBlock.Builder scale = blockFactory().newIntBlockBuilder(1);
            LongBlock.Builder indices = blockFactory().newLongBlockBuilder(1)
        ) {
            scale.appendInt(0);
            indices.appendLong(7);
            assertThat(
                rows(
                    List.of("e.scale", "e.positive.indices"),
                    new String[] { "e", "e" },
                    List.of(DataType.INTEGER, DataType.LONG),
                    scale.build(),
                    indices.build()
                ),
                equalTo(List.of(Map.of("e", Map.of("scale", 0, "positive", Map.of("indices", 7)))))
            );
        }
    }

    /** A row without a value for a key has none for it in the object, and the object is still there for the others. */
    public void testNullInAKeyOfAnObjectLeavesTheRestOfTheObject() throws IOException {
        try (LongBlock.Builder min = blockFactory().newLongBlockBuilder(2); LongBlock.Builder max = blockFactory().newLongBlockBuilder(2)) {
            min.appendLong(1);
            min.appendNull();
            max.appendLong(5);
            max.appendLong(6);
            assertThat(
                rows(List.of("m.min", "m.max"), new String[] { "m", "m" }, List.of(DataType.LONG, DataType.LONG), min.build(), max.build()),
                equalTo(List.of(Map.of("m", Map.of("min", 1, "max", 5)), Map.of("m", Map.of("max", 6))))
            );
        }
    }

    /** The object of a field is the same one in a later page, so that a batch of several pages writes one object for it. */
    public void testKeysOfAnObjectInSeveralPagesShareIt() throws IOException {
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler())) {
            for (long page = 0; page < 2; page++) {
                try (
                    LongBlock.Builder values = blockFactory().newLongBlockBuilder(1);
                    LongBlock.Builder counts = blockFactory().newLongBlockBuilder(1)
                ) {
                    values.appendLong(page);
                    counts.appendLong(10 + page);
                    appendPage(
                        builder,
                        List.of("h.values", "h.counts"),
                        new String[] { "h", "h" },
                        List.of(DataType.LONG, DataType.LONG),
                        values.build(),
                        counts.build()
                    );
                }
            }
            assertThat(
                toMaps(builder),
                equalTo(List.of(Map.of("h", Map.of("values", 0, "counts", 10)), Map.of("h", Map.of("values", 1, "counts", 11))))
            );
        }
    }

    /** A column with no field of its own is written by its name, one top-level key, whatever dots the name has. */
    public void testColumnWithoutAnObjectFieldIsWrittenByItsName() throws IOException {
        try (
            LongBlock.Builder a = blockFactory().newLongBlockBuilder(1);
            LongBlock.Builder ab = blockFactory().newLongBlockBuilder(1);
            LongBlock.Builder dotted = blockFactory().newLongBlockBuilder(1)
        ) {
            a.appendLong(1);
            ab.appendLong(2);
            dotted.appendLong(3);
            List<String> names = List.of("a", "a.b", "a..b");
            List<DataType> types = List.of(DataType.LONG, DataType.LONG, DataType.LONG);
            Map<String, Object> expected = Map.of("a", 1, "a.b", 2, "a..b", 3);
            assertThat(rows(names, null, types, a.build(), ab.build(), dotted.build()), equalTo(List.of(expected)));
        }
    }

    public void testFlattenedShapes() throws IOException {
        record Shape(String json, List<String> leafs, Map<String, Object> source) {}
        List<Shape> shapes = List.of(
            // A value that has a column form is written as sub-columns
            new Shape(
                "{\"a\":\"b\",\"n\":[1,2],\"s\":[\"x\",\"y\"],\"o\":{\"x\":true}}",
                List.of("c0.a", "c0.n", "c0.s", "c0.o.x"),
                Map.of("a", "b", "n", List.of(1, 2), "s", List.of("x", "y"), "o", Map.of("x", true))
            ),
            new Shape("{\"a\":null,\"b\":1}", List.of("c0.a", "c0.b"), nullableMap("a", null, "b", 1)),
            new Shape("{\"a\":{},\"b\":1}", List.of("c0.a", "c0.b"), Map.of("a", Map.of(), "b", 1)),
            // A value that has not is written as one leaf
            new Shape("{\"a.b\":1}", List.of("c0"), Map.of("a.b", 1)),
            new Shape("{}", List.of("c0"), Map.of()),
            new Shape("{\"a\":[1,2.5]}", List.of("c0"), Map.of("a", List.of(1, 2.5)))
        );
        for (Shape shape : shapes) {
            assertThat(shape.json(), leafs(List.of(DataType.FLATTENED), flattened(shape.json())), equalTo(shape.leafs()));
            assertThat(
                shape.json(),
                rows(List.of(DataType.FLATTENED), flattened(shape.json())),
                equalTo(List.of(Map.of("c0", shape.source())))
            );
        }
    }

    public void testMultiValuedFlattenedIsAnArrayOfObjects() throws IOException {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.beginPositionEntry()
                .appendBytesRef(new BytesRef("{\"a\":\"b\"}"))
                .appendBytesRef(new BytesRef("{\"c\":1}"))
                .endPositionEntry();
            assertThat(
                rows(List.of(DataType.FLATTENED), b.build()),
                equalTo(List.of(Map.of("c0", List.of(Map.of("a", "b"), Map.of("c", 1)))))
            );
        }
    }

    public void testMultiValuedHistogramIsAnArrayOfObjects() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput(); BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            out.writeVLong(3);
            out.writeLong(Double.doubleToRawLongBits(0.1));
            BytesRef histogram = out.bytes().toBytesRef();
            b.beginPositionEntry().appendBytesRef(histogram).appendBytesRef(histogram).endPositionEntry();
            Map<String, Object> expected = Map.of("values", List.of(0.1), "counts", List.of(3));
            assertThat(rows(List.of(DataType.HISTOGRAM), b.build()), equalTo(List.of(Map.of("c0", List.of(expected, expected)))));
        }
    }

    private Block flattened(String json) {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.appendBytesRef(new BytesRef(json));
            return b.build();
        }
    }

    private Block aggregateMetricDouble(AggregateMetricDoubleLiteral value) {
        try (AggregateMetricDoubleBlockBuilder b = blockFactory().newAggregateMetricDoubleBlockBuilder(1)) {
            return b.appendLiteral(value).build();
        }
    }

    /** An ES|QL histogram has a count and a value for each bucket. */
    private Block histogram() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput(); BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            double[] values = { 0.1, 0.5 };
            long[] counts = { 3, 7 };
            for (int i = 0; i < values.length; i++) {
                out.writeVLong(counts[i]);
                out.writeLong(Double.doubleToRawLongBits(values[i]));
            }
            b.appendBytesRef(out.bytes().toBytesRef());
            return b.build();
        }
    }

    public void testFlattenedBigIntegerIsRejected() {
        try (BytesRefBlock.Builder b = blockFactory().newBytesRefBlockBuilder(1)) {
            b.appendBytesRef(new BytesRef("{\"n\":" + oversizedInteger() + "}"));
            expectThrows(
                EsqlIllegalArgumentException.class,
                containsString("big integer"),
                () -> rows(List.of(DataType.FLATTENED), b.build())
            );
        }
    }

    public void testAllNullColumnsOmitted() throws IOException {
        try (
            LongBlock.Builder aB = blockFactory().newLongBlockBuilder(2);
            LongBlock.Builder nullB = blockFactory().newLongBlockBuilder(2)
        ) {
            aB.appendLong(5_000_000_000L);
            aB.appendLong(6_000_000_000L);
            nullB.appendNull();
            nullB.appendNull();
            assertThat(
                rows(List.of(DataType.LONG, DataType.LONG), aB.build(), nullB.build()),
                equalTo(List.of(Map.of("c0", 5_000_000_000L), Map.of("c0", 6_000_000_000L)))
            );
        }
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(1)) {
            b.appendLong(7_000_000_000L);
            assertThat(
                rows(List.of(DataType.LONG, DataType.NULL), b.build(), blockFactory().newConstantNullBlock(1)),
                equalTo(List.of(Map.of("c0", 7_000_000_000L)))
            );
        }
    }

    public void testNullInterleaved() throws IOException {
        try (LongBlock.Builder b = blockFactory().newLongBlockBuilder(3)) {
            b.appendLong(10_000_000_000L);
            b.appendNull();
            b.beginPositionEntry().appendLong(20_000_000_000L).appendLong(30_000_000_000L).endPositionEntry();
            assertThat(
                rows(List.of(DataType.LONG), b.build()),
                equalTo(List.of(Map.of("c0", List.of(10_000_000_000L)), Map.of(), Map.of("c0", List.of(20_000_000_000L, 30_000_000_000L))))
            );
        }
    }

    public void testEmptyPage() throws IOException {
        assertThat(rows(List.of(DataType.LONG), blockFactory().newConstantNullBlock(0)), equalTo(List.of()));
    }

    /**
     * Pages are appended one column at a time, so a value that lands in the wrong row, or a null that takes no row, would shift the
     * rest of its column. Random pages with nulls and multi-values, appended to one batch, must come back as the rows they held.
     */
    public void testRandomPagesKeepTheirRows() throws IOException {
        List<DataType> types = randomList(
            1,
            6,
            () -> randomFrom(
                DataType.LONG,
                DataType.DOUBLE,
                DataType.BOOLEAN,
                DataType.KEYWORD,
                // A value of these is an object, whose fields have a column each
                DataType.GEO_POINT,
                DataType.DOUBLE_RANGE,
                DataType.FLATTENED
            )
        );
        List<String> names = IntStream.range(0, types.size()).mapToObj(i -> "c" + i).toList();
        int skipped = randomBoolean() ? -1 : between(0, types.size() - 1);
        List<Map<String, Object>> expected = new ArrayList<>();
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler())) {
            int pages = between(1, 4);
            for (int p = 0; p < pages; p++) {
                int positions = between(1, 50);
                // What each column holds at each position: null, a value, or a list of values
                List<List<Object>> values = new ArrayList<>();
                Block[] blocks = new Block[types.size()];
                for (int c = 0; c < blocks.length; c++) {
                    values.add(randomColumn(types.get(c), positions));
                    blocks[c] = block(types.get(c), values.get(c));
                }
                int[] rows = null;
                if (randomBoolean()) {
                    rows = new int[between(1, positions)];
                    for (int i = 0; i < rows.length; i++) {
                        rows[i] = between(0, positions - 1);
                    }
                }
                Page page = new Page(blocks);
                try {
                    PageToEscfBatch.append(builder, page, names, types, skipped, rows);
                } finally {
                    page.releaseBlocks();
                }
                for (int i = 0; i < (rows == null ? positions : rows.length); i++) {
                    Map<String, Object> row = new HashMap<>();
                    for (int c = 0; c < blocks.length; c++) {
                        Object value = values.get(c).get(rows == null ? i : rows[i]);
                        if (c != skipped && value != null) {
                            row.put(names.get(c), value);
                        }
                    }
                    expected.add(row);
                }
            }
            List<Map<String, Object>> actual = toMaps(builder);
            assertThat(actual.size(), equalTo(expected.size()));
            for (int row = 0; row < expected.size(); row++) {
                assertThat("row " + row, withLongs(actual.get(row)), equalTo(expected.get(row)));
            }
        }
    }

    private static List<Object> randomColumn(DataType type, int positions) {
        // Some columns are all null, which leaves them out of the page, and some have a value in every row
        int nulls = randomFrom(0, 30, 100);
        List<Object> column = new ArrayList<>(positions);
        for (int p = 0; p < positions; p++) {
            if (between(1, 100) <= nulls) {
                column.add(null);
            } else if (type != DataType.FLATTENED && rarely()) {
                column.add(randomList(2, 5, () -> randomValue(type)));
            } else {
                column.add(randomValue(type));
            }
        }
        return column;
    }

    private static Object randomValue(DataType type) {
        return switch (type) {
            case LONG -> randomBoolean() ? randomLong() : (long) between(-1000, 1000);
            case DOUBLE -> randomBoolean() ? randomDouble() : between(-1000, 1000) / 2.0;
            case BOOLEAN -> randomBoolean();
            case KEYWORD -> randomRealisticUnicodeOfLengthBetween(0, 20);
            case GEO_POINT -> Map.of("lat", (double) between(-80, 80), "lon", (double) between(-170, 170));
            case DOUBLE_RANGE -> Map.of("gte", between(-1000, 0) / 2.0, "lt", between(1, 1000) / 2.0);
            case FLATTENED -> {
                // The fields change from one row to the next, and so do their types
                Map<String, Object> object = new HashMap<>();
                for (String field : randomSubsetOf(List.of("a", "b", "c"))) {
                    object.put(field, switch (between(0, 2)) {
                        case 0 -> randomLong();
                        case 1 -> randomAlphaOfLength(5);
                        default -> Map.of("x", (long) between(0, 10));
                    });
                }
                yield object;
            }
            default -> throw new AssertionError(type);
        };
    }

    private Block block(DataType type, List<Object> column) {
        try (Block.Builder builder = PlannerUtils.toElementType(type).newBlockBuilder(column.size(), blockFactory())) {
            for (Object value : column) {
                if (value == null) {
                    builder.appendNull();
                } else if (value instanceof List<?> list) {
                    builder.beginPositionEntry();
                    for (Object element : list) {
                        appendValue(builder, type, element);
                    }
                    builder.endPositionEntry();
                } else {
                    appendValue(builder, type, value);
                }
            }
            return builder.build();
        }
    }

    private static void appendValue(Block.Builder builder, DataType type, Object value) {
        switch (type) {
            case LONG -> ((LongBlock.Builder) builder).appendLong((Long) value);
            case DOUBLE -> ((DoubleBlock.Builder) builder).appendDouble((Double) value);
            case BOOLEAN -> ((BooleanBlock.Builder) builder).appendBoolean((Boolean) value);
            case KEYWORD -> ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef((String) value));
            case GEO_POINT -> {
                Map<?, ?> point = (Map<?, ?>) value;
                String wkt = "POINT(" + point.get("lon") + " " + point.get("lat") + ")";
                ((BytesRefBlock.Builder) builder).appendBytesRef(SpatialCoordinateTypes.GEO.wktToWkb(wkt));
            }
            case DOUBLE_RANGE -> {
                Map<?, ?> range = (Map<?, ?>) value;
                ((DoubleRangeBlockBuilder) builder).appendDoubleRange((Double) range.get("gte"), (Double) range.get("lt"));
            }
            case FLATTENED -> {
                try (XContentBuilder json = JsonXContent.contentBuilder()) {
                    ((BytesRefBlock.Builder) builder).appendBytesRef(
                        new BytesRef(Strings.toString(json.map(withLongs((Map<?, ?>) value))))
                    );
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }
            default -> throw new AssertionError(type);
        }
    }

    /**
     * Makes a row read back comparable to the values of the blocks. JSON reads a small integer back as an {@link Integer}, so every
     * integer becomes a {@link Long}, as the blocks hold them. A single value in a column that also holds multi-values is read back
     * as an array of one, so that becomes the value, as the generated multi-values have at least two.
     */
    private static Map<String, Object> withLongs(Map<?, ?> row) {
        Map<String, Object> result = new HashMap<>();
        for (Map.Entry<?, ?> entry : row.entrySet()) {
            result.put(entry.getKey().toString(), withLongs(entry.getValue()));
        }
        return result;
    }

    private static Object withLongs(Object value) {
        return switch (value) {
            case Integer i -> Long.valueOf(i);
            case Map<?, ?> map -> withLongs(map);
            case List<?> list -> {
                List<Object> elements = new ArrayList<>(list.size());
                for (Object element : list) {
                    elements.add(withLongs(element));
                }
                yield elements.size() == 1 ? elements.getFirst() : elements;
            }
            default -> value;
        };
    }

    /** The full paths of the leaf columns that the page is written as. */
    private List<String> leafs(List<DataType> types, Block... blocks) {
        Page page = new Page(blocks);
        List<String> names = IntStream.range(0, types.size()).mapToObj(i -> "c" + i).toList();
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler())) {
            PageToEscfBatch.append(builder, page, names, types);
            try (EscfBatch batch = builder.build()) {
                return IntStream.range(0, batch.columnCount()).mapToObj(i -> batch.schema().getFullPath(i)).toList();
            }
        } finally {
            page.releaseBlocks();
        }
    }

    private static Map<String, Object> nullableMap(String firstKey, Object firstValue, String secondKey, Object secondValue) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put(firstKey, firstValue);
        map.put(secondKey, secondValue);
        return map;
    }

    private List<Map<String, Object>> rows(List<DataType> types, Block... blocks) throws IOException {
        return rows(IntStream.range(0, types.size()).mapToObj(i -> "c" + i).toList(), null, types, blocks);
    }

    /** The rows of the page, with columns named {@code names}, of which those with an entry of {@code objectFields} are keys of it. */
    private List<Map<String, Object>> rows(List<String> names, String[] objectFields, List<DataType> types, Block... blocks)
        throws IOException {
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler())) {
            appendPage(builder, names, objectFields, types, blocks);
            return builder.docCount() == 0 ? List.of() : toMaps(builder);
        }
    }

    /** Appends the page of {@code blocks}, with columns named {@code c0}, {@code c1}..., and releases it. */
    private static void appendPage(EscfColumnBatchBuilder builder, List<DataType> types, Block... blocks) {
        appendPage(builder, IntStream.range(0, types.size()).mapToObj(i -> "c" + i).toList(), null, types, blocks);
    }

    /** Appends the page of {@code blocks}, with columns named {@code names}, and releases it. */
    private static void appendPage(
        EscfColumnBatchBuilder builder,
        List<String> names,
        @Nullable String[] objectFields,
        List<DataType> types,
        Block... blocks
    ) {
        Page page = new Page(blocks);
        try {
            PageToEscfBatch.append(builder, page, names, types, -1, null, objectFields);
        } finally {
            page.releaseBlocks();
        }
    }

    private static List<Map<String, Object>> toMaps(EscfColumnBatchBuilder builder) throws IOException {
        try (EscfBatch batch = builder.build()) {
            return toMaps(batch);
        }
    }

    private static List<Map<String, Object>> toMaps(EscfBatch batch) throws IOException {
        List<Map<String, Object>> result = new ArrayList<>();
        for (int row = 0; row < batch.docCount(); row++) {
            IndexSource src = new IndexSource();
            src.setSourceRow(batch, row, XContentType.JSON);
            src.ensureInlineSource();
            result.add(XContentHelper.convertToMap(src.bytes(), false, XContentType.JSON).v2());
        }
        return result;
    }

    private static String string(byte[] first) {
        return new String(first, StandardCharsets.UTF_8);
    }
}
