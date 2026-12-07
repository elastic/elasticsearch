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
        try (DynamicThreshold threshold = threshold(true, 0, false)) {
            ExternalSplit split = splitWithRange("s3://b/a.parquet", "value", 100L, 200L);
            assertFalse(SplitThresholdSkip.dominated(split, threshold));
        }
    }

    public void testAscendingSkipsStrictlyAboveBound() {
        try (DynamicThreshold threshold = threshold(true, 10, true)) {
            assertTrue(SplitThresholdSkip.dominated(splitWithRange("s3://b/high.parquet", "value", 11L, 20L), threshold));
            assertFalse(SplitThresholdSkip.dominated(splitWithRange("s3://b/tie.parquet", "value", 10L, 20L), threshold));
            assertFalse(SplitThresholdSkip.dominated(splitWithRange("s3://b/low.parquet", "value", 1L, 5L), threshold));
        }
    }

    public void testMissingStatsAreNotSkipped() {
        try (DynamicThreshold threshold = threshold(true, 10, true)) {
            ExternalSplit noStats = new FileSplit("test", StoragePath.of("s3://b/text.csv"), 0, 10, "csv", Map.of(), Map.of());
            assertFalse(SplitThresholdSkip.dominated(noStats, threshold));
        }
    }

    public void testCoalescedSkipsOnlyWhenEveryChildIsDominated() {
        try (DynamicThreshold threshold = threshold(true, 10, true)) {
            ExternalSplit high = splitWithRange("s3://b/high.parquet", "value", 20L, 30L);
            ExternalSplit low = splitWithRange("s3://b/low.parquet", "value", 1L, 5L);
            assertTrue(SplitThresholdSkip.dominated(new CoalescedSplit("parquet", List.of(high, high)), threshold));
            assertFalse(SplitThresholdSkip.dominated(new CoalescedSplit("parquet", List.of(high, low)), threshold));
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

    private static DynamicThreshold threshold(boolean ascending, long bound, boolean offer) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(ascending, false);
        SharedNumericThreshold channel = supplier.get();
        if (offer) {
            channel.offer(bound);
        }
        return new DynamicThreshold("value", ElementType.LONG, ascending, false, channel);
    }

    private static DynamicThreshold yearThreshold(long bound, boolean descending) {
        SharedNumericThreshold.Supplier supplier = new SharedNumericThreshold.Supplier(descending == false, false);
        SharedNumericThreshold channel = supplier.get();
        channel.offer(bound);
        return new DynamicThreshold("year", ElementType.LONG, descending == false, false, channel);
    }

    private static ExternalSplit splitWithRange(String path, String column, long min, long max) {
        SplitStats.Builder builder = new SplitStats.Builder().rowCount(10);
        builder.addColumn(column, 0L, min, max, 8L);
        SplitStats stats = builder.build();
        return FileSplit.withSplitStats("test", StoragePath.of(path), 0, 1024, "parquet", Map.of(), Map.of(), null, stats);
    }
}
