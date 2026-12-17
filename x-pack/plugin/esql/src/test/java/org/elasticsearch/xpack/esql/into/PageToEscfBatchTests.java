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
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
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

    public void testBooleanMultiValueInALaterPage() throws IOException {
        checkBooleanMultiValue(false);
        checkBooleanMultiValue(true);
    }

    private void checkBooleanMultiValue(boolean booleanArrayColumns) throws IOException {
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler(), booleanArrayColumns)) {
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
                if (booleanArrayColumns) {
                    assertThat(batch.column(0).kind(), equalTo(EscfColumnKind.ARRAY));
                    assertThat(batch.column(0).leafValueKind(), equalTo(EscfColumnKind.BOOL));
                    assertThat(
                        toMaps(batch),
                        equalTo(
                            List.of(Map.of("c0", List.of(true)), Map.of(), Map.of("c0", List.of(true, false)), Map.of("c0", List.of(false)))
                        )
                    );
                } else {
                    assertThat(batch.column(0).kind(), equalTo(EscfColumnKind.UNION));
                    assertThat(
                        toMaps(batch),
                        equalTo(List.of(Map.of("c0", true), Map.of(), Map.of("c0", List.of(true, false)), Map.of("c0", false)))
                    );
                }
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

    public void testDoubleRangeRendersAsString() throws IOException {
        try (DoubleRangeBlockBuilder b = blockFactory().newDoubleRangeBlockBuilder(1)) {
            b.appendDoubleRange(1.0, 2.0);
            List<Map<String, Object>> maps = rows(List.of(DataType.DOUBLE_RANGE), b.build());
            assertThat(maps, equalTo(List.of(Map.of("c0", "1.0..2.0"))));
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
        List<DataType> types = randomList(1, 6, () -> randomFrom(DataType.LONG, DataType.DOUBLE, DataType.BOOLEAN, DataType.KEYWORD));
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
                assertThat("row " + row, normalize(actual.get(row)), equalTo(expected.get(row)));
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
            } else if (rarely()) {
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
                        appendValue(builder, element);
                    }
                    builder.endPositionEntry();
                } else {
                    appendValue(builder, value);
                }
            }
            return builder.build();
        }
    }

    private static void appendValue(Block.Builder builder, Object value) {
        switch (value) {
            case Long l -> ((LongBlock.Builder) builder).appendLong(l);
            case Double d -> ((DoubleBlock.Builder) builder).appendDouble(d);
            case Boolean b -> ((BooleanBlock.Builder) builder).appendBoolean(b);
            case String s -> ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef(s));
            default -> throw new AssertionError(value);
        }
    }

    /**
     * Makes a row read back comparable to the values of the blocks. JSON reads a small integer back as an {@link Integer}, so every
     * integer becomes a {@link Long}, as the blocks hold them. A single value in a column that also holds multi-values is read back
     * as an array of one, so that becomes the value, as the generated multi-values have at least two.
     */
    private static Map<String, Object> normalize(Map<String, Object> row) {
        Map<String, Object> result = new HashMap<>();
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            Object value = entry.getValue();
            if (value instanceof List<?> list && list.size() == 1) {
                value = list.getFirst();
            }
            if (value instanceof List<?> list) {
                List<Object> elements = new ArrayList<>(list.size());
                for (Object element : list) {
                    elements.add(element instanceof Integer i ? Long.valueOf(i) : element);
                }
                value = elements;
            } else if (value instanceof Integer i) {
                value = Long.valueOf(i);
            }
            result.put(entry.getKey(), value);
        }
        return result;
    }

    private List<Map<String, Object>> rows(List<DataType> types, Block... blocks) throws IOException {
        try (EscfColumnBatchBuilder builder = new EscfColumnBatchBuilder(bigArrays.bytesRefRecycler())) {
            appendPage(builder, types, blocks);
            return builder.docCount() == 0 ? List.of() : toMaps(builder);
        }
    }

    /** Appends the page of {@code blocks}, with columns named {@code c0}, {@code c1}..., and releases it. */
    private static void appendPage(EscfColumnBatchBuilder builder, List<DataType> types, Block... blocks) {
        Page page = new Page(blocks);
        List<String> names = IntStream.range(0, types.size()).mapToObj(i -> "c" + i).toList();
        try {
            PageToEscfBatch.append(builder, page, names, types);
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
