/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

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
}
