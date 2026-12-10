/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class ParquetRowWindowsTests extends ESTestCase {

    public void testPiecesSpreadAndHonorTheMinimum() {
        assertArrayEquals(new int[] { 1, 1 }, ParquetRowWindows.pieces(new long[] { 100_000, 100_000 }, 0));
        assertArrayEquals(new int[] { 2, 2 }, ParquetRowWindows.pieces(new long[] { 100_000, 100_000 }, 2));
        // 40_000 / 3 drops below the minimum, so the extra deficit is left unused.
        assertArrayEquals(new int[] { 2 }, ParquetRowWindows.pieces(new long[] { 40_000 }, 10));
    }

    public void testWindowStatsScaleTheSliceAndDropExtrema() {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100_000);
        builder.sizeInBytes(50_000);
        int age = builder.addColumn("age");
        builder.nullCount(age, 10);
        builder.valueCount(age, 90);
        builder.min(age, 1);
        builder.max(age, 9);
        builder.sizeBytes(age, 4_000);
        SplitStats window = ParquetRowWindows.windowStats(builder.build(), 100_000, 25_000);

        assertThat(window.rowCount(), equalTo(25_000L));
        Map<String, Object> map = window.toMap();
        assertThat(map.get(SourceStatisticsSerializer.STATS_SIZE_BYTES), equalTo(12_500L));
        assertThat(map.get(SourceStatisticsSerializer.columnSizeBytesKey("age")), equalTo(1_000L));
        assertThat(map.get(SourceStatisticsSerializer.columnNullCountKey("age")), nullValue());
        assertThat(map.get(SourceStatisticsSerializer.columnValueCountKey("age")), nullValue());
        assertThat(map.get(SourceStatisticsSerializer.columnMinKey("age")), nullValue());
        assertThat(map.get(SourceStatisticsSerializer.columnMinUnservableKey("age")), equalTo(Boolean.TRUE));
        assertThat(map.get(SourceStatisticsSerializer.columnMaxUnservableKey("age")), equalTo(Boolean.TRUE));
    }

    public void testWindowsPartitionTheGroupAndKeepItsByteRange() {
        SplitStats.Builder builder = new SplitStats.Builder();
        builder.rowCount(100_000);
        builder.sizeInBytes(100_000);
        FileSplit src = FileSplit.withSplitStats(
            "test",
            StoragePath.of("memory://group.parquet"),
            10,
            1_000,
            "parquet",
            Map.of(),
            Map.of(),
            null,
            builder.build()
        );
        var windows = ParquetRowWindows.windows(src, 100_000, 2);
        assertThat(windows.size(), equalTo(2));
        long rows = 0;
        long end = 0;
        for (FileSplit window : windows) {
            assertThat(window.offset(), equalTo(10L));
            assertThat(window.length(), equalTo(1_000L));
            assertThat(window.estimatedSizeInBytes(), not(equalTo(1_000L)));
            assertThat(window.config().get(FileSplitProvider.RANGE_SPLIT_KEY), equalTo("true"));
            rows += window.splitStats().rowCount();
            end = window.parquetRowWindowEnd();
        }
        assertThat(windows.get(0).parquetRowWindowStart(), equalTo(0L));
        assertThat(end, equalTo(100_000L));
        assertThat(rows, equalTo(100_000L));
    }

    public void testOlderTransportDoesNotClaimTheWindow() {
        assertFalse(TransportVersion.fromName("esql_split_discovery_cpu_nanos").supports(ParquetRowWindows.VERSION));
    }
}
