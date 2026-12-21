/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class SplitThresholdSkipTests extends ESTestCase {

    public void testNoBoundDoesNotSkip() {
        try (DynamicThreshold threshold = threshold(true, 0, false, false)) {
            ExternalSplit split = splitWithRange("s3://b/a.parquet", "value", 100L, 200L);
            assertFalse(SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testAscendingSkipsStrictlyAboveBound() {
        try (DynamicThreshold threshold = threshold(true, 10, true, false)) {
            assertTrue(SplitThresholdSkip.dominated(splitWithRange("s3://b/high.parquet", "value", 11L, 20L), threshold));
            assertFalse(SplitThresholdSkip.dominated(splitWithRange("s3://b/tie.parquet", "value", 10L, 20L), threshold));
            assertFalse(SplitThresholdSkip.dominated(splitWithRange("s3://b/low.parquet", "value", 1L, 5L), threshold));
        }
    }

    public void testDescendingSkipsStrictlyBelowBound() {
        try (DynamicThreshold threshold = threshold(false, 10, true, false)) {
            assertTrue(SplitThresholdSkip.dominated(splitWithRange("s3://b/low.parquet", "value", 1L, 9L), threshold));
            assertFalse(SplitThresholdSkip.dominated(splitWithRange("s3://b/tie.parquet", "value", 1L, 10L), threshold));
            assertFalse(SplitThresholdSkip.dominated(splitWithRange("s3://b/high.parquet", "value", 11L, 20L), threshold));
        }
    }

    public void testMissingStatsAreNotSkipped() {
        try (DynamicThreshold threshold = threshold(true, 10, true, false)) {
            ExternalSplit noStats = new FileSplit("test", StoragePath.of("s3://b/text.csv"), 0, 10, "csv", Map.of(), Map.of());
            assertFalse(SplitThresholdSkip.dominated(noStats, threshold));
        }
    }

    public void testStatsLackingSortColumnAreNotAllNull() {
        try (DynamicThreshold threshold = threshold(true, 10, true, false)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("other", 0L, 1L, 2L, 8L);
            SplitStats stats = builder.build();
            ExternalSplit split = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/data.parquet"),
                0,
                1024,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
            assertFalse("absent sort column is not all-null", SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testHivePartitionWinsOverStatsThatLackTheKey() {
        try (DynamicThreshold threshold = yearThreshold(2020, true)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("value", 0L, 1L, 2L, 8L);
            SplitStats stats = builder.build();
            FileSplit oldYear = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/year=2019/f.parquet"),
                0,
                10,
                "parquet",
                Map.of(),
                Map.of("year", 2019),
                null,
                stats
            );
            assertTrue(SplitThresholdSkip.dominated(oldYear, threshold));
        }
    }

    public void testUnusableMinMaxAreNotAllNull() {
        try (DynamicThreshold threshold = threshold(true, 10, true, false)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("value", 3L, null, null, 8L);
            SplitStats stats = builder.build();
            ExternalSplit split = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/partial.parquet"),
                0,
                1024,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
            assertFalse(SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testAllNullColumnIsSkippedWhenNullsLast() {
        try (DynamicThreshold threshold = threshold(true, 10, true, false)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("value", 10L, null, null, 8L);
            SplitStats stats = builder.build();
            ExternalSplit split = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/nulls.parquet"),
                0,
                1024,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
            assertTrue(SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testNullsFirstDoesNotSkipRangeWithNulls() {
        try (DynamicThreshold threshold = threshold(true, 10, true, true)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("value", 2L, 20L, 30L, 8L);
            SplitStats stats = builder.build();
            ExternalSplit split = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/nulls-first.parquet"),
                0,
                1024,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
            assertFalse(SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testNanMinIsNotDominated() {
        try (DynamicThreshold threshold = doubleThreshold(0.0d, true)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("value", 0L, Double.NaN, 1.0d, 8L);
            SplitStats stats = builder.build();
            ExternalSplit split = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/nan.parquet"),
                0,
                1024,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
            assertFalse(SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testDoubleStatsDoNotSkipALongThreshold() {
        try (DynamicThreshold threshold = threshold(true, 10, true, false)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("value", 0L, 100.0d, 200.0d, 8L);
            SplitStats stats = builder.build();
            ExternalSplit split = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/double.parquet"),
                0,
                1024,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
            assertFalse(SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testCoalescedSkipsOnlyWhenEveryChildIsDominated() {
        try (DynamicThreshold threshold = threshold(true, 10, true, false)) {
            ExternalSplit high = splitWithRange("s3://b/high.parquet", "value", 20L, 30L);
            ExternalSplit low = splitWithRange("s3://b/low.parquet", "value", 1L, 5L);
            assertTrue(SplitThresholdSkip.dominated(new CoalescedSplit("parquet", List.of(high, high)), threshold));
            assertFalse(SplitThresholdSkip.dominated(new CoalescedSplit("parquet", List.of(high, low)), threshold));
        }
    }

    public void testLogicalSortColumnLookupIgnoresPhysicalThresholdName() {
        try (DynamicThreshold physical = namedThreshold("file_col", 10L, true)) {
            SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
            builder.addColumn("query_col", 0L, 20L, 30L, 8L);
            builder.addColumn("file_col", 0L, 1L, 5L, 8L);
            SplitStats stats = builder.build();
            ExternalSplit split = FileSplit.withSplitStats(
                "test",
                StoragePath.of("s3://b/swap.parquet"),
                0,
                1024,
                "parquet",
                Map.of(),
                Map.of(),
                null,
                stats
            );
            assertFalse("physical name is the other column", SplitThresholdSkip.dominated(split, physical));
            assertTrue("logical stats name is the sort column", SplitThresholdSkip.dominated(split, physical, "query_col"));
        }
    }

    public void testPartitionValueIsAPointBound() {
        try (DynamicThreshold threshold = yearThreshold(2020, true)) {
            FileSplit oldYear = new FileSplit(
                "test",
                StoragePath.of("s3://b/year=2019/f.csv"),
                0,
                10,
                "csv",
                Map.of(),
                Map.of("year", 2019)
            );
            FileSplit newYear = new FileSplit(
                "test",
                StoragePath.of("s3://b/year=2021/f.csv"),
                0,
                10,
                "csv",
                Map.of(),
                Map.of("year", 2021)
            );
            assertTrue(SplitThresholdSkip.dominated(oldYear, threshold));
            assertFalse(SplitThresholdSkip.dominated(newYear, threshold));
        }
    }

    public void testBestFirstComparatorStringsAndAbsentColumnAsUnknown() {
        SplitStats.Builder s1 = new SplitStats.Builder().rowCount(10);
        s1.addColumn("name", 0L, "alpha", "charlie", 8L);
        SplitStats.Builder s2 = new SplitStats.Builder().rowCount(10);
        s2.addColumn("name", 0L, "delta", "zulu", 8L);
        SplitStats.Builder absentCol = new SplitStats.Builder().rowCount(10);
        absentCol.addColumn("other", 0L, 1L, 2L, 8L);

        ExternalSplit sp1 = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/1"),
            0,
            10,
            "csv",
            Map.of(),
            Map.of(),
            null,
            s1.build()
        );
        ExternalSplit sp2 = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/2"),
            0,
            10,
            "csv",
            Map.of(),
            Map.of(),
            null,
            s2.build()
        );
        ExternalSplit spAbsent = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/absent"),
            0,
            10,
            "csv",
            Map.of(),
            Map.of(),
            null,
            absentCol.build()
        );

        // Absent column is treated uniformly as unknown (middle bucket under NULLS LAST), NOT all-null.
        List<ExternalSplit> list = sortedBy(
            List.of(spAbsent, sp1, sp2),
            SplitThresholdSkip.bestFirstOrder("name", ElementType.BYTES_REF, false, false)
        );
        assertEquals(List.of(sp2, sp1, spAbsent), list);

        // Under NULLS FIRST, absent column is STILL unknown (placed last), NOT prioritized as nulls.
        list = sortedBy(List.of(spAbsent, sp1, sp2), SplitThresholdSkip.bestFirstOrder("name", ElementType.BYTES_REF, true, true));
        assertEquals(List.of(sp1, sp2, spAbsent), list);
    }

    private static List<ExternalSplit> sortedBy(List<ExternalSplit> splits, SplitThresholdSkip.SplitOrder order) {
        SplitThresholdSkip.RankedSplit[] ranked = order.rankAndSort(splits);
        List<ExternalSplit> out = new ArrayList<>(ranked.length);
        for (SplitThresholdSkip.RankedSplit entry : ranked) {
            out.add(entry.split());
        }
        return out;
    }

    private static DynamicThreshold threshold(boolean ascending, long bound, boolean offer, boolean nullsFirst) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(ascending, nullsFirst);
        SharedNumericThreshold channel = supplier.get();
        if (offer) {
            channel.offer(bound);
        }
        return new DynamicThreshold("value", ElementType.LONG, ascending, nullsFirst, channel);
    }

    private static DynamicThreshold namedThreshold(String column, long bound, boolean ascending) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(ascending, false);
        SharedNumericThreshold channel = supplier.get();
        channel.offer(bound);
        return new DynamicThreshold(column, ElementType.LONG, ascending, false, channel);
    }

    private static DynamicThreshold yearThreshold(long bound, boolean descending) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(descending == false, false);
        SharedNumericThreshold channel = supplier.get();
        channel.offer(bound);
        return new DynamicThreshold("year", ElementType.LONG, descending == false, false, channel);
    }

    private static DynamicThreshold doubleThreshold(double bound, boolean ascending) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(ascending, false);
        SharedNumericThreshold channel = supplier.get();
        channel.offer(org.apache.lucene.util.NumericUtils.doubleToSortableLong(bound));
        return new DynamicThreshold("value", ElementType.DOUBLE, ascending, false, channel);
    }

    private static ExternalSplit splitWithRange(String path, String column, long min, long max) {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
        builder.addColumn(column, 0L, min, max, 8L);
        SplitStats stats = builder.build();
        return FileSplit.withSplitStats("test", StoragePath.of(path), 0, 1024, "parquet", Map.of(), Map.of(), null, stats);
    }

    public void testStringStatsGuardHandlesReplacementCharAndInteriorMalformedUtf8() {
        // ASC: SplitStats decoded via toStringUsingUTF8 turns raw \xC0 into U+FFFD (> \u0800); must fail open.
        SplitStats.Builder ascBuilder = new SplitStats.Builder().rowCount(10);
        ascBuilder.addColumn("name", 0L, "\uFFFD", "\uFFFD", 8L);
        ExternalSplit ascSplit = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/a"),
            0,
            10,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            ascBuilder.build()
        );
        try (DynamicThreshold t = bytesThreshold("\u0800", true)) {
            assertFalse(SplitThresholdSkip.dominated(ascSplit, t));
        }

        // DESC: Valid min/max strings with non-ASCII prefix (possible interior malformed UTF-8) must fail open.
        SplitStats.Builder descBuilder = new SplitStats.Builder().rowCount(10);
        descBuilder.addColumn("name", 0L, "b\u00E9", "b\u0100", 8L);
        ExternalSplit descSplit = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/b"),
            0,
            10,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            descBuilder.build()
        );
        try (DynamicThreshold t = bytesThreshold("b\u0101", false)) {
            assertFalse(SplitThresholdSkip.dominated(descSplit, t));
        }

        // ASC: ASCII SplitStats still skip normally.
        SplitStats.Builder asciiBuilder = new SplitStats.Builder().rowCount(10);
        asciiBuilder.addColumn("name", 0L, "m", "z", 8L);
        ExternalSplit asciiSplit = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/c"),
            0,
            10,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            asciiBuilder.build()
        );
        try (DynamicThreshold t = bytesThreshold("a", true)) {
            assertTrue(SplitThresholdSkip.dominated(asciiSplit, t));
        }
    }

    public void testSingleDirectionalEndpointPrunesWhenOppositeBoundPoisoned() {
        // Range ["a", "é"] poisons MAX only, leaving MIN="a" present; ASC with threshold "0" must still skip.
        SplitStats.Builder ascOnlyMin = new SplitStats.Builder().rowCount(10);
        ascOnlyMin.addColumn("name", 0L, "a", null, 8L);
        ExternalSplit ascSplit = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/asc-min-only"),
            0,
            10,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            ascOnlyMin.build()
        );
        try (DynamicThreshold asc = bytesThreshold("0", true)) {
            assertTrue(SplitThresholdSkip.dominated(ascSplit, asc));
        }
        try (DynamicThreshold desc = bytesThreshold("z", false)) {
            assertFalse("DESC requires MAX bound", SplitThresholdSkip.dominated(ascSplit, desc));
        }

        // Only MAX present: DESC may skip when safe, ASC must fail open.
        SplitStats.Builder descOnlyMax = new SplitStats.Builder().rowCount(10);
        descOnlyMax.addColumn("name", 0L, null, "b", 8L);
        ExternalSplit descSplit = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/desc-max-only"),
            0,
            10,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            descOnlyMax.build()
        );
        try (DynamicThreshold desc = bytesThreshold("z", false)) {
            assertTrue(SplitThresholdSkip.dominated(descSplit, desc));
        }
        try (DynamicThreshold asc = bytesThreshold("0", true)) {
            assertFalse("ASC requires MIN bound", SplitThresholdSkip.dominated(descSplit, asc));
        }
    }

    public void testPartitionConstantExactPruningPreserved() {
        // Partition values are already decoded keyword strings (never raw Parquet bytes): "é" < DESC "ê" must still skip.
        ExternalSplit split = FileSplit.withSplitStats(
            "test",
            StoragePath.of("s3://b/p"),
            0,
            10,
            "parquet",
            Map.of(),
            Map.of("name", "\u00E9"),
            null,
            null
        );
        try (DynamicThreshold desc = bytesThreshold("\u00EA", false)) {
            assertTrue(SplitThresholdSkip.dominated(split, desc));
        }
        try (DynamicThreshold descTie = bytesThreshold("\u00E9", false)) {
            assertFalse(SplitThresholdSkip.dominated(split, descTie));
        }
    }

    private static DynamicThreshold bytesThreshold(String boundValue, boolean ascending) {
        SharedMinCompetitive.KeyConfig keyConfig = new SharedMinCompetitive.KeyConfig(
            ElementType.BYTES_REF,
            TopNEncoder.UTF8,
            ascending,
            false
        );
        SharedMinCompetitive channel = new SharedMinCompetitive.Supplier(NoopCircuitBreaker.INSTANCE, List.of(keyConfig)).get();
        TopNEncoder encoder = TopNEncoder.UTF8;
        try (BreakingBytesRefBuilder builder = new BreakingBytesRefBuilder(NoopCircuitBreaker.INSTANCE, "bound")) {
            builder.append((byte) 0x01);
            encoder.toSortable(ascending).encodeBytesRef(new BytesRef(boundValue), builder);
            channel.offer(builder.bytesRefView());
        }
        return new DynamicThreshold("name", ascending, false, channel);
    }
}
