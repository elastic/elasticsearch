/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ReadConfigFingerprint;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

public class SourceStatisticsSerializerTests extends ESTestCase {

    public void testMergeStatisticsEmpty() {
        assertNull(SourceStatisticsSerializer.mergeStatistics(null));
        assertNull(SourceStatisticsSerializer.mergeStatistics(List.of()));
    }

    public void testMergeStatisticsSingleSplit() {
        Map<String, Object> stats = Map.of(
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            100L,
            SourceStatisticsSerializer.STATS_SIZE_BYTES,
            5000L
        );
        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(stats));
        assertNotNull(result);
        assertEquals(100L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testMergeStatisticsSingleSplitWithoutRowCount() {
        Map<String, Object> stats = Map.of(SourceStatisticsSerializer.STATS_SIZE_BYTES, 5000L);
        assertNull(SourceStatisticsSerializer.mergeStatistics(List.of(stats)));
    }

    public void testMergeStatisticsMultipleSplits() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s1.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, 5000L);
        s1.put("_stats.columns.age.null_count", 10L);
        s1.put("_stats.columns.age.min", 18);
        s1.put("_stats.columns.age.max", 50);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s2.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, 8000L);
        s2.put("_stats.columns.age.null_count", 5L);
        s2.put("_stats.columns.age.min", 22);
        s2.put("_stats.columns.age.max", 65);

        Map<String, Object> s3 = new HashMap<>();
        s3.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 300L);
        s3.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, 12000L);
        s3.put("_stats.columns.age.null_count", 0L);
        s3.put("_stats.columns.age.min", 25);
        s3.put("_stats.columns.age.max", 40);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2, s3));
        assertNotNull(result);
        assertEquals(600L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(25000L, result.get(SourceStatisticsSerializer.STATS_SIZE_BYTES));
        assertEquals(15L, result.get("_stats.columns.age.null_count"));
        assertEquals(18, result.get("_stats.columns.age.min"));
        assertEquals(65, result.get("_stats.columns.age.max"));
    }

    /**
     * A list column is published with a size marker but no null count. Across a
     * multi-file UNION merge it is "present but null-count-less" in every file and must be poisoned —
     * the merged map keeps the size key (so {@code findColumn} hits) but drops the null_count key, so
     * {@code COUNT} declines and scans instead of being answered as 0. A flat column keeps its count.
     */
    public void testMergeStatisticsListColumnNullCountStaysUnknown() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s1.put(SourceStatisticsSerializer.columnSizeBytesKey("tags"), 4000L); // list column: size only, no null_count
        s1.put(SourceStatisticsSerializer.columnNullCountKey("id"), 3L);      // flat control: real null_count
        s1.put(SourceStatisticsSerializer.columnSizeBytesKey("id"), 800L);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s2.put(SourceStatisticsSerializer.columnSizeBytesKey("tags"), 9000L);
        s2.put(SourceStatisticsSerializer.columnNullCountKey("id"), 7L);
        s2.put(SourceStatisticsSerializer.columnSizeBytesKey("id"), 1600L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2));
        assertNotNull(result);
        assertEquals(300L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        // The list column is registered (size present) but its null count is unknown (key dropped),
        // so COUNT(tags) declines the pushdown and scans — never answered as 0.
        assertEquals(13000L, result.get(SourceStatisticsSerializer.columnSizeBytesKey("tags")));
        assertFalse(
            "list column null_count must stay unknown (poisoned), not fabricated",
            result.containsKey(SourceStatisticsSerializer.columnNullCountKey("tags"))
        );
        // The flat column keeps its summed null count — footer fast path preserved.
        assertEquals(10L, result.get(SourceStatisticsSerializer.columnNullCountKey("id")));
    }

    public void testMergeStatisticsMissingSplitReturnsNull() {
        Map<String, Object> s1 = Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        Map<String, Object> s2 = Map.of(SourceStatisticsSerializer.STATS_SIZE_BYTES, 5000L);

        assertNull(SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2)));
    }

    public void testMergeStatisticsNullSplitReturnsNull() {
        Map<String, Object> s1 = Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        List<Map<String, Object>> list = new ArrayList<>();
        list.add(s1);
        list.add(null);

        assertNull(SourceStatisticsSerializer.mergeStatistics(list));
    }

    public void testColumnSizeBytesRoundTrip() {
        Map<String, Object> meta = new HashMap<>();
        meta.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 1000L);
        meta.put(SourceStatisticsSerializer.columnSizeBytesKey("age"), 50000L);
        meta.put(SourceStatisticsSerializer.columnSizeBytesKey("name"), 120000L);

        assertEquals(Long.valueOf(50000L), SourceStatisticsSerializer.extractColumnSizeBytes(meta, "age"));
        assertEquals(Long.valueOf(120000L), SourceStatisticsSerializer.extractColumnSizeBytes(meta, "name"));
        assertNull(SourceStatisticsSerializer.extractColumnSizeBytes(meta, "missing"));
        assertNull(SourceStatisticsSerializer.extractColumnSizeBytes(null, "age"));
    }

    public void testMergeStatisticsCrossTypeIntegerLong() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s1.put(SourceStatisticsSerializer.columnMinKey("price"), 10);
        s1.put(SourceStatisticsSerializer.columnMaxKey("price"), 50);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s2.put(SourceStatisticsSerializer.columnMinKey("price"), 5L);
        s2.put(SourceStatisticsSerializer.columnMaxKey("price"), 60L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2));
        assertNotNull(result);
        assertEquals(300L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(5L, result.get(SourceStatisticsSerializer.columnMinKey("price")));
        assertEquals(60L, result.get(SourceStatisticsSerializer.columnMaxKey("price")));
    }

    public void testMergeStatisticsCrossTypeIntegerDouble() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s1.put(SourceStatisticsSerializer.columnMinKey("score"), 3);
        s1.put(SourceStatisticsSerializer.columnMaxKey("score"), 80);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s2.put(SourceStatisticsSerializer.columnMinKey("score"), 1.5);
        s2.put(SourceStatisticsSerializer.columnMaxKey("score"), 99.9);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2));
        assertNotNull(result);
        assertEquals(1.5, result.get(SourceStatisticsSerializer.columnMinKey("score")));
        assertEquals(99.9, result.get(SourceStatisticsSerializer.columnMaxKey("score")));
    }

    public void testMergeStatisticsCrossTypeLongDoubleIncompatibleClearsStats() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s1.put(SourceStatisticsSerializer.columnMinKey("val"), 10L);
        s1.put(SourceStatisticsSerializer.columnMaxKey("val"), 50L);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s2.put(SourceStatisticsSerializer.columnMinKey("val"), 5.0);
        s2.put(SourceStatisticsSerializer.columnMaxKey("val"), 60.0);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2));
        assertNotNull(result);
        assertNull("incompatible types should clear min entry", result.get(SourceStatisticsSerializer.columnMinKey("val")));
        assertNull("incompatible types should clear max entry", result.get(SourceStatisticsSerializer.columnMaxKey("val")));
    }

    public void testMergeStatisticsCrossTypeLongDoubleIncompatibleReversed() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s1.put(SourceStatisticsSerializer.columnMinKey("val"), 5.0);
        s1.put(SourceStatisticsSerializer.columnMaxKey("val"), 60.0);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s2.put(SourceStatisticsSerializer.columnMinKey("val"), 10L);
        s2.put(SourceStatisticsSerializer.columnMaxKey("val"), 50L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2));
        assertNotNull(result);
        assertNull("incompatible types should clear min regardless of order", result.get(SourceStatisticsSerializer.columnMinKey("val")));
        assertNull("incompatible types should clear max regardless of order", result.get(SourceStatisticsSerializer.columnMaxKey("val")));
    }

    public void testMergeStatisticsIncompatibleStaysPoisonedWithThirdSplit() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s1.put(SourceStatisticsSerializer.columnMinKey("val"), 10L);
        s1.put(SourceStatisticsSerializer.columnMaxKey("val"), 50L);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s2.put(SourceStatisticsSerializer.columnMinKey("val"), 5.0);
        s2.put(SourceStatisticsSerializer.columnMaxKey("val"), 60.0);

        Map<String, Object> s3 = new HashMap<>();
        s3.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 300L);
        s3.put(SourceStatisticsSerializer.columnMinKey("val"), 1L);
        s3.put(SourceStatisticsSerializer.columnMaxKey("val"), 100L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2, s3));
        assertNotNull(result);
        assertEquals(600L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertNull("once poisoned, min must stay cleared", result.get(SourceStatisticsSerializer.columnMinKey("val")));
        assertNull("once poisoned, max must stay cleared", result.get(SourceStatisticsSerializer.columnMaxKey("val")));
    }

    /**
     * A NaN extremum is skipped by the fold, matching the runtime MIN/MAX aggregators, at both levels of the
     * two-level fold (stripe fragments -&gt; per-stripe, then per-stripe -&gt; whole-file). The finite extrema are
     * served and the COUNT-family (null_count/value_count) folds as usual.
     */
    public void testMergeStatisticsNaNFragmentIsSkippedAndCountsHold() {
        // Level 1 (text path, implicitNullsForAbsentColumn=false): two fragments of ONE stripe; the NaN
        // fragment is skipped. null_count/value_count are present, as the real harvest always emits them.
        Map<String, Object> finiteFragment = new HashMap<>();
        finiteFragment.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        finiteFragment.put(SourceStatisticsSerializer.columnNullCountKey("v"), 0L);
        finiteFragment.put(SourceStatisticsSerializer.columnValueCountKey("v"), 10L);
        finiteFragment.put(SourceStatisticsSerializer.columnMinKey("v"), 5.0);
        finiteFragment.put(SourceStatisticsSerializer.columnMaxKey("v"), 9.0);

        Map<String, Object> nanFragment = new HashMap<>();
        nanFragment.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        nanFragment.put(SourceStatisticsSerializer.columnNullCountKey("v"), 0L);
        nanFragment.put(SourceStatisticsSerializer.columnValueCountKey("v"), 10L);
        nanFragment.put(SourceStatisticsSerializer.columnMinKey("v"), Double.NaN);
        nanFragment.put(SourceStatisticsSerializer.columnMaxKey("v"), Double.NaN);

        Map<String, Object> poisonedStripe = SourceStatisticsSerializer.mergeStatistics(List.of(finiteFragment, nanFragment), false);
        assertNotNull(poisonedStripe);
        assertEquals(20L, poisonedStripe.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        // NaN is skipped: the finite fragment's extrema are served and no unservable marker is set.
        assertEquals(5.0, poisonedStripe.get(SourceStatisticsSerializer.columnMinKey("v")));
        assertEquals(9.0, poisonedStripe.get(SourceStatisticsSerializer.columnMaxKey("v")));
        assertNull(poisonedStripe.get(SourceStatisticsSerializer.columnMinUnservableKey("v")));
        assertNull(poisonedStripe.get(SourceStatisticsSerializer.columnMaxUnservableKey("v")));
        // COUNT-family SURVIVES -- an extremum taint does not invalidate a count.
        assertEquals(
            "null_count folds across the NaN fragment",
            0L,
            poisonedStripe.get(SourceStatisticsSerializer.columnNullCountKey("v"))
        );
        assertEquals(
            "value_count folds across the NaN fragment",
            20L,
            poisonedStripe.get(SourceStatisticsSerializer.columnValueCountKey("v"))
        );

        // Level 2: fold the stripe with a finite sibling stripe; the finite extrema still serve and COUNT holds.
        Map<String, Object> finiteStripe = new HashMap<>();
        finiteStripe.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        finiteStripe.put(SourceStatisticsSerializer.columnNullCountKey("v"), 0L);
        finiteStripe.put(SourceStatisticsSerializer.columnValueCountKey("v"), 10L);
        finiteStripe.put(SourceStatisticsSerializer.columnMinKey("v"), 5.0);
        finiteStripe.put(SourceStatisticsSerializer.columnMaxKey("v"), 9.0);

        Map<String, Object> wholeFile = SourceStatisticsSerializer.mergeStatistics(List.of(poisonedStripe, finiteStripe), false);
        assertNotNull(wholeFile);
        assertEquals(5.0, wholeFile.get(SourceStatisticsSerializer.columnMinKey("v")));
        assertEquals(9.0, wholeFile.get(SourceStatisticsSerializer.columnMaxKey("v")));
        assertNull(wholeFile.get(SourceStatisticsSerializer.columnMinUnservableKey("v")));
        // COUNT-family folds through both levels: value_count = 20 (first stripe) + 10 (sibling) = 30.
        assertEquals("value_count still folds and serves", 30L, wholeFile.get(SourceStatisticsSerializer.columnValueCountKey("v")));
    }

    /**
     * A fragment whose MIN is NaN but whose MAX is finite contributes only its MAX: the NaN min is skipped in
     * favour of the sibling's finite min.
     */
    public void testMergeStatisticsNaNMinIsSkipped() {
        Map<String, Object> nanMinFragment = new HashMap<>();
        nanMinFragment.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        nanMinFragment.put(SourceStatisticsSerializer.columnNullCountKey("v"), 0L);
        nanMinFragment.put(SourceStatisticsSerializer.columnMinKey("v"), Double.NaN);
        nanMinFragment.put(SourceStatisticsSerializer.columnMaxKey("v"), 8.0);

        Map<String, Object> finiteFragment = new HashMap<>();
        finiteFragment.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        finiteFragment.put(SourceStatisticsSerializer.columnNullCountKey("v"), 0L);
        finiteFragment.put(SourceStatisticsSerializer.columnMinKey("v"), 5.0);
        finiteFragment.put(SourceStatisticsSerializer.columnMaxKey("v"), 9.0);

        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(List.of(nanMinFragment, finiteFragment), false);
        assertNotNull(merged);
        // The NaN min is skipped in favour of the finite min; neither extremum is marked unservable.
        assertEquals("NaN min is skipped", 5.0, merged.get(SourceStatisticsSerializer.columnMinKey("v")));
        assertNull(merged.get(SourceStatisticsSerializer.columnMinUnservableKey("v")));
        assertEquals(9.0, merged.get(SourceStatisticsSerializer.columnMaxKey("v")));
        assertNull(merged.get(SourceStatisticsSerializer.columnMaxUnservableKey("v")));
        // COUNT-family unaffected by an extremum taint.
        assertEquals(0L, merged.get(SourceStatisticsSerializer.columnNullCountKey("v")));
    }

    /**
     * A summed size of zero is NOT emitted -- it matches the "no file reported a size" contract, so downstream
     * reads it as unknown rather than a real zero-byte file. Characterization test for the zero-size cleanup branch.
     */
    public void testMergeStatisticsOmitsZeroTotalSize() {
        Map<String, Object> a = new HashMap<>();
        a.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        a.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, 0L);
        Map<String, Object> b = new HashMap<>();
        b.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 20L);
        b.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, 0L);

        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(List.of(a, b), false);
        assertNotNull(merged);
        assertEquals(30L, merged.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertFalse("a zero total size is not emitted", merged.containsKey(SourceStatisticsSerializer.STATS_SIZE_BYTES));
    }

    /**
     * A text-dropped column must carry NO stats at all -- not even an orphaned extremum marker. When a column is
     * both poisoned (NaN vs finite) AND absent from a non-empty split, text mode drops it entirely; the poison
     * marker must not linger (the former in-place fold emitted the marker AFTER the drop, leaving a harmless
     * orphan -- this pins the cleaned-up behavior).
     */
    public void testTextDropRemovesEvenAPoisonedExtremumMarker() {
        Map<String, Object> a = new HashMap<>();
        a.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        a.put(SourceStatisticsSerializer.columnMinKey("v"), Double.NaN);
        a.put(SourceStatisticsSerializer.columnMaxKey("v"), 8.0);
        Map<String, Object> b = new HashMap<>();
        b.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        b.put(SourceStatisticsSerializer.columnMinKey("v"), 5.0);
        b.put(SourceStatisticsSerializer.columnMaxKey("v"), 9.0);
        Map<String, Object> c = new HashMap<>(); // non-empty split without "v" -> forces the text-drop of "v"
        c.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);

        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(List.of(a, b, c), false);
        assertNotNull(merged);
        assertEquals(30L, merged.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertFalse(
            "dropped column carries no min_unservable orphan",
            merged.containsKey(SourceStatisticsSerializer.columnMinUnservableKey("v"))
        );
        assertFalse(merged.containsKey(SourceStatisticsSerializer.columnMaxUnservableKey("v")));
        assertFalse("dropped column carries no min value", merged.containsKey(SourceStatisticsSerializer.columnMinKey("v")));
        assertFalse("dropped column carries no null_count", merged.containsKey(SourceStatisticsSerializer.columnNullCountKey("v")));
    }

    public void testMergeStatisticsAddsImplicitNullsForAbsentColumns() {
        // File A: 100 rows, has bonus with 5 explicit nulls.
        Map<String, Object> a = new HashMap<>();
        a.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        a.put(SourceStatisticsSerializer.columnNullCountKey("bonus"), 5L);
        a.put(SourceStatisticsSerializer.columnMinKey("bonus"), 10);
        a.put(SourceStatisticsSerializer.columnMaxKey("bonus"), 50);
        a.put(SourceStatisticsSerializer.columnSizeBytesKey("bonus"), 800L);

        // File B: 200 rows, no bonus column at all (no _stats.columns.bonus.* keys).
        Map<String, Object> b = new HashMap<>();
        b.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);

        // File C: 700 rows, has bonus with 10 explicit nulls.
        Map<String, Object> c = new HashMap<>();
        c.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 700L);
        c.put(SourceStatisticsSerializer.columnNullCountKey("bonus"), 10L);
        c.put(SourceStatisticsSerializer.columnMinKey("bonus"), 20);
        c.put(SourceStatisticsSerializer.columnMaxKey("bonus"), 70);
        c.put(SourceStatisticsSerializer.columnSizeBytesKey("bonus"), 5600L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(a, b, c));
        assertNotNull(result);
        assertEquals(1000L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        // 5 (A explicit) + 10 (C explicit) + 200 (B implicit, every row counts as null) = 215.
        assertEquals(215L, result.get(SourceStatisticsSerializer.columnNullCountKey("bonus")));
        // Min/max/size_bytes only consider files where the column is present.
        assertEquals(10, result.get(SourceStatisticsSerializer.columnMinKey("bonus")));
        assertEquals(70, result.get(SourceStatisticsSerializer.columnMaxKey("bonus")));
        assertEquals(6400L, result.get(SourceStatisticsSerializer.columnSizeBytesKey("bonus")));
    }

    public void testMergeStatisticsImplicitNullsAcrossMultipleColumns() {
        // File A has only "x"; file B has only "y". Each file's row count flows to the other column.
        Map<String, Object> a = new HashMap<>();
        a.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        a.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> b = new HashMap<>();
        b.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 250L);
        b.put(SourceStatisticsSerializer.columnNullCountKey("y"), 7L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(a, b));
        assertNotNull(result);
        assertEquals(350L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        // x absent in B (250 rows): 0 + 250 = 250.
        assertEquals(250L, result.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        // y absent in A (100 rows): 7 + 100 = 107.
        assertEquals(107L, result.get(SourceStatisticsSerializer.columnNullCountKey("y")));
    }

    public void testMergeStatisticsPoisonsNullCountWhenAnyFilePresentsColumnWithoutNullCount() {
        // File A: bonus with full stats.
        Map<String, Object> a = new HashMap<>();
        a.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        a.put(SourceStatisticsSerializer.columnNullCountKey("bonus"), 5L);
        a.put(SourceStatisticsSerializer.columnMinKey("bonus"), 10);
        a.put(SourceStatisticsSerializer.columnMaxKey("bonus"), 50);
        a.put(SourceStatisticsSerializer.columnSizeBytesKey("bonus"), 800L);

        // File B: bonus is physically present (size_bytes set) but reader produced no null_count
        // (rare Parquet path with stats disabled). We must not invent a count for those rows.
        Map<String, Object> b = new HashMap<>();
        b.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        b.put(SourceStatisticsSerializer.columnSizeBytesKey("bonus"), 1600L);

        // File C: bonus absent entirely.
        Map<String, Object> c = new HashMap<>();
        c.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 700L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(a, b, c));
        assertNotNull(result);
        assertEquals(1000L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertFalse(
            "null_count must be dropped when any present file lacks a null_count value",
            result.containsKey(SourceStatisticsSerializer.columnNullCountKey("bonus"))
        );
        // File B presents bonus (size_bytes) but harvested no min/max AND no null_count, so its 200 rows'
        // extrema are UNKNOWN — we cannot rule out a bonus value below 10 or above 50. Min/max must POISON
        // (drop), consistent with how null_count is dropped above, rather than serve file A's subset extremum
        // (the #150920 ColumnFold vs MergedSplitStats divergence). size_bytes is additive, not an extremum.
        assertFalse(
            "min must poison when a present file harvested no extremum",
            result.containsKey(SourceStatisticsSerializer.columnMinKey("bonus"))
        );
        assertFalse(
            "max must poison when a present file harvested no extremum",
            result.containsKey(SourceStatisticsSerializer.columnMaxKey("bonus"))
        );
        assertEquals(2400L, result.get(SourceStatisticsSerializer.columnSizeBytesKey("bonus")));
    }

    public void testMergeStatistics_sumsSizeBytes() {
        Map<String, Object> s1 = new HashMap<>();
        s1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        s1.put(SourceStatisticsSerializer.columnSizeBytesKey("age"), 5000L);
        s1.put(SourceStatisticsSerializer.columnSizeBytesKey("name"), 10000L);

        Map<String, Object> s2 = new HashMap<>();
        s2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L);
        s2.put(SourceStatisticsSerializer.columnSizeBytesKey("age"), 8000L);
        s2.put(SourceStatisticsSerializer.columnSizeBytesKey("name"), 15000L);

        Map<String, Object> result = SourceStatisticsSerializer.mergeStatistics(List.of(s1, s2));
        assertNotNull(result);
        assertEquals(300L, result.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(13000L, result.get(SourceStatisticsSerializer.columnSizeBytesKey("age")));
        assertEquals(25000L, result.get(SourceStatisticsSerializer.columnSizeBytesKey("name")));
    }

    /**
     * Reproduces the production double-merge of the warm multi-file path: each file's whole-file map is
     * itself the result of {@code mergeStatistics} over that file's stripes, carrying the non-{@code _stats.columns.*}
     * keying fields (mtime, fingerprint, per-stripe entry maps). The dataset-wide merge then folds the N
     * per-file maps, and the optimizer reads the result through {@link SplitStats#of}. Asserts the column
     * min/max survives both hops and the {@link SplitStats} round-trip across many files (the single-file
     * fold ITs never exercise this).
     */
    public void testDoubleMergeManyFilesPreservesColumnMinMax() {
        int fileCount = 25;
        int stripesPerFile = 4;
        long rowsPerStripe = 10_000L;
        List<Map<String, Object>> perFileMaps = new ArrayList<>(fileCount);
        long globalRow = 0;
        for (int f = 0; f < fileCount; f++) {
            List<Map<String, Object>> stripeMaps = new ArrayList<>(stripesPerFile);
            for (int s = 0; s < stripesPerFile; s++) {
                Map<String, Object> stripe = new HashMap<>();
                stripe.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowsPerStripe);
                stripe.put(SourceStatisticsSerializer.columnNullCountKey("EventDate"), 0L);
                stripe.put(SourceStatisticsSerializer.columnMinKey("EventDate"), globalRow);
                stripe.put(SourceStatisticsSerializer.columnMaxKey("EventDate"), globalRow + rowsPerStripe - 1);
                globalRow += rowsPerStripe;
                stripeMaps.add(stripe);
            }
            Map<String, Object> wholeFile = SourceStatisticsSerializer.mergeStatistics(stripeMaps);
            assertNotNull(wholeFile);
            // Re-attach the keying fields the real cache entry carries (these must NOT corrupt the merge).
            wholeFile.put("_stats.file_mtime_millis", 1_700_000_000_000L + f);
            wholeFile.put("_stats.config_fingerprint", "fp");
            wholeFile.put("_stats.stripe.0", Map.of("inner", "ignored"));
            perFileMaps.add(wholeFile);
        }
        long totalRows = globalRow;

        Map<String, Object> dataset = SourceStatisticsSerializer.mergeStatistics(perFileMaps);
        assertNotNull(dataset);
        assertEquals(totalRows, ((Number) dataset.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        assertEquals(0L, dataset.get(SourceStatisticsSerializer.columnMinKey("EventDate")));
        assertEquals(totalRows - 1, dataset.get(SourceStatisticsSerializer.columnMaxKey("EventDate")));

        // The optimizer reads the merged dataset stats through SplitStats.of; min/max must survive that hop.
        SplitStats stats = SplitStats.of(dataset);
        assertNotNull(stats);
        assertEquals(totalRows, stats.rowCount());
        assertEquals(0L, stats.columnMin("EventDate"));
        assertEquals(totalRows - 1, stats.columnMax("EventDate"));
    }

    public void testMergeStatisticsTextDropsColumnNotObservedInEveryFile() {
        // Text partial-harvest (implicitNulls=false): file A harvested value's min/max, file B never
        // observed value (e.g. a COUNT(*) scan). The dataset cannot serve a correct MIN(value), so
        // value is dropped entirely -> the consumer safe-misses rather than serving A's subset min.
        Map<String, Object> withValue = new HashMap<>();
        withValue.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 20_000L);
        withValue.put(SourceStatisticsSerializer.columnMinKey("value"), 1_000_000L);
        withValue.put(SourceStatisticsSerializer.columnMaxKey("value"), 1_019_999L);

        Map<String, Object> countOnly = new HashMap<>();
        countOnly.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 20_000L);

        Map<String, Object> text = SourceStatisticsSerializer.mergeStatistics(List.of(withValue, countOnly), false);
        assertNotNull(text);
        assertEquals("COUNT(*) stays warm", 40_000L, ((Number) text.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        assertFalse("value unobserved in some file -> dropped", text.containsKey(SourceStatisticsSerializer.columnMinKey("value")));
        assertFalse(text.containsKey(SourceStatisticsSerializer.columnMaxKey("value")));

        // Same inputs under footer semantics (implicitNulls=true) keep value's extremum: an absent
        // column is all-null, which does not move the min/max.
        Map<String, Object> footer = SourceStatisticsSerializer.mergeStatistics(List.of(withValue, countOnly), true);
        assertEquals(1_000_000L, footer.get(SourceStatisticsSerializer.columnMinKey("value")));
    }

    public void testNormalizeStatsToReconciledRescalesTemporalMillisToNanos() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        stats.put(SourceStatisticsSerializer.columnMinKey("ts"), 2L); // epoch-millis in a DATETIME file
        stats.put(SourceStatisticsSerializer.columnMaxKey("ts"), 5L);
        Map<String, DataType> fileTypes = Map.of("ts", DataType.DATETIME);
        Map<String, DataType> reconciled = Map.of("ts", DataType.DATE_NANOS);
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertEquals("min rescaled millis->nanos", 2_000_000L, out.get(SourceStatisticsSerializer.columnMinKey("ts")));
        assertEquals("max rescaled millis->nanos", 5_000_000L, out.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        assertEquals("row count untouched", 100L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testNormalizeStatsToReconciledSameTypeUnchanged() {
        Map<String, Object> stats = Map.of(
            SourceStatisticsSerializer.columnMinKey("ts"),
            2L,
            SourceStatisticsSerializer.columnMaxKey("ts"),
            5L
        );
        Map<String, DataType> types = Map.of("ts", DataType.DATE_NANOS);
        assertSame(
            "unchanged when file type == reconciled type",
            stats,
            SourceStatisticsSerializer.normalizeStatsToReconciled(stats, types, types)
        );
    }

    public void testNormalizeStatsToReconciledTemporalOverflowMarksUnservable() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("ts"), 1L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("ts"), Long.MAX_VALUE / 2); // *1e6 overflows
        Map<String, DataType> fileTypes = Map.of("ts", DataType.DATETIME);
        Map<String, DataType> reconciled = Map.of("ts", DataType.DATE_NANOS);
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertEquals("min rescaled", 1_000_000L, out.get(SourceStatisticsSerializer.columnMinKey("ts")));
        assertFalse("overflowed max value dropped", out.containsKey(SourceStatisticsSerializer.columnMaxKey("ts")));
        assertEquals(
            "overflowed max marked unservable -> safe-miss",
            Boolean.TRUE,
            out.get(SourceStatisticsSerializer.columnMaxUnservableKey("ts"))
        );
    }

    public void testNormalizeStatsToReconciledNumericToKeywordMarksUnservable() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("c"), 3L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("c"), 9L);
        Map<String, DataType> fileTypes = Map.of("c", DataType.LONG);
        Map<String, DataType> reconciled = Map.of("c", DataType.KEYWORD); // non-widenable fallback
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertFalse("numeric min dropped under KEYWORD reconcile", out.containsKey(SourceStatisticsSerializer.columnMinKey("c")));
        assertEquals("min marked unservable", Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("c")));
        assertEquals("max marked unservable", Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMaxUnservableKey("c")));
    }

    public void testNormalizeStatsToReconciledNumericToTextMarksUnservable() {
        // The reconcile's non-widenable fallback can land on TEXT as well as KEYWORD. Both are served under
        // lexicographic BytesRef order, so a numeric per-file extremum passed through unchanged would serve a
        // warm MIN/MAX in the wrong order domain. The TEXT half of the representation-change arm must drop and
        // mark exactly like the KEYWORD half.
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("c"), 3L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("c"), 9L);
        Map<String, DataType> fileTypes = Map.of("c", DataType.LONG);
        Map<String, DataType> reconciled = Map.of("c", DataType.TEXT);
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertFalse("numeric min dropped under TEXT reconcile", out.containsKey(SourceStatisticsSerializer.columnMinKey("c")));
        assertFalse("numeric max dropped under TEXT reconcile", out.containsKey(SourceStatisticsSerializer.columnMaxKey("c")));
        assertEquals("min marked unservable", Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("c")));
        assertEquals("max marked unservable", Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMaxUnservableKey("c")));
    }

    public void testNormalizeStatsToReconciledLongToDoubleWidensExtrema() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("v"), 10L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("v"), 9007199254740993L);
        Map<String, DataType> fileTypes = Map.of("v", DataType.LONG);
        Map<String, DataType> reconciled = Map.of("v", DataType.DOUBLE);
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertEquals(10.0, out.get(SourceStatisticsSerializer.columnMinKey("v")));
        assertEquals(9007199254740992.0, out.get(SourceStatisticsSerializer.columnMaxKey("v")));
    }

    public void testNormalizeStatsToReconciledIntegerToDoubleWidensExtrema() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("v"), 3);
        stats.put(SourceStatisticsSerializer.columnMaxKey("v"), 9);
        Map<String, DataType> fileTypes = Map.of("v", DataType.INTEGER);
        Map<String, DataType> reconciled = Map.of("v", DataType.DOUBLE);
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertEquals(3.0, out.get(SourceStatisticsSerializer.columnMinKey("v")));
        assertEquals(9.0, out.get(SourceStatisticsSerializer.columnMaxKey("v")));
    }

    public void testNormalizeStatsToReconciledUnsignedLongDoesNotWidenToDouble() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("v"), 3L);
        Map<String, DataType> fileTypes = Map.of("v", DataType.UNSIGNED_LONG);
        Map<String, DataType> reconciled = Map.of("v", DataType.DOUBLE);
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertEquals(3L, out.get(SourceStatisticsSerializer.columnMinKey("v")));
    }

    public void testNormalizeThenMergeLongAndDoubleExtremaFolds() {
        Map<String, Object> longStats = new HashMap<>();
        longStats.put(SourceStatisticsSerializer.columnMinKey("v"), 9007199254740993L);
        longStats.put(SourceStatisticsSerializer.columnMaxKey("v"), 9007199254740993L);
        Map<String, Object> widened = SourceStatisticsSerializer.normalizeStatsToReconciled(
            longStats,
            Map.of("v", DataType.LONG),
            Map.of("v", DataType.DOUBLE)
        );
        Object min = SplitStats.mergedMin(widened.get(SourceStatisticsSerializer.columnMinKey("v")), 1.5);
        Object max = SplitStats.mergedMax(widened.get(SourceStatisticsSerializer.columnMaxKey("v")), 1.5);
        assertEquals(1.5, min);
        assertEquals(9007199254740992.0, max);
    }

    public void testNormalizeStatsToReconciledNanosToMillisNarrowingMarksUnservable() {
        // Widening reconciliation never narrows DATE_NANOS to DATETIME, but if a file/reconciled pairing in that
        // direction ever reaches the normalizer, passing the epoch-nanos value through unchanged would serve it
        // as epoch-millis — a warm MIN/MAX a million times too large. The narrowing arm must safe-miss, never
        // pass through.
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("ts"), 2_000_000L); // epoch-nanos in a DATE_NANOS file
        Map<String, DataType> fileTypes = Map.of("ts", DataType.DATE_NANOS);
        Map<String, DataType> reconciled = Map.of("ts", DataType.DATETIME);
        Map<String, Object> out = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, fileTypes, reconciled);
        assertFalse("nanos value must not pass through as millis", out.containsKey(SourceStatisticsSerializer.columnMinKey("ts")));
        assertEquals("min marked unservable", Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("ts")));
    }

    public void testOverlayRekeyMovesWholeFamilyAndOnlyExactColumn() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        stats.put(SourceStatisticsSerializer.columnMinKey("emp_no"), 1L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("emp_no"), 9L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("emp_no"), 90L);
        stats.put(SourceStatisticsSerializer.columnNullCountKey("emp_no"), 10L);
        stats.put(SourceStatisticsSerializer.columnSizeBytesKey("emp_no"), 800L);
        // A distinct dotted-sibling column whose name starts with "emp_no." — a prefix rekey would wrongly capture it.
        stats.put(SourceStatisticsSerializer.columnMinKey("emp_no.x"), 42L);

        Map<String, Object> out = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(stats, Map.of("emp_no", "id"), Set.of());

        assertEquals(1L, out.get(SourceStatisticsSerializer.columnMinKey("id")));
        assertEquals(9L, out.get(SourceStatisticsSerializer.columnMaxKey("id")));
        assertEquals(90L, out.get(SourceStatisticsSerializer.columnValueCountKey("id")));
        assertEquals(10L, out.get(SourceStatisticsSerializer.columnNullCountKey("id")));
        assertEquals(800L, out.get(SourceStatisticsSerializer.columnSizeBytesKey("id")));
        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("emp_no")));
        assertEquals(42L, out.get(SourceStatisticsSerializer.columnMinKey("emp_no.x"))); // sibling untouched
        assertEquals(100L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testOverlayRekeySwapRoundTrips() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.columnMinKey("a"), 1L);
        stats.put(SourceStatisticsSerializer.columnMinKey("b"), 2L);
        Map<String, Object> out = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(stats, Map.of("a", "b", "b", "a"), Set.of());
        // Two-phase (stage-then-write): a's stat lands under b and vice-versa, no sequential clobber.
        assertEquals(1L, out.get(SourceStatisticsSerializer.columnMinKey("b")));
        assertEquals(2L, out.get(SourceStatisticsSerializer.columnMinKey("a")));
    }

    /**
     * {@code ts} is read from the file column {@code start}. A file column literally named {@code ts} is not what the
     * query reads, so its statistics are not served as {@code ts}'s, whether or not {@code start} is in the file.
     */
    public void testOverlayDropsAFileColumnShadowedByARename() {
        Map<String, String> startToTs = Map.of("start", "ts");
        Map<String, Object> onlyShadow = new HashMap<>(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L));
        onlyShadow.putAll(epochStats("ts", 7L, 9L, 2L));
        Map<String, Object> out = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(onlyShadow, startToTs, Set.of());
        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("ts")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        assertNull(out.get(SourceStatisticsSerializer.columnValueCountKey("ts")));
        assertEquals(2L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));

        Map<String, Object> both = new HashMap<>(epochStats("ts", 7L, 9L, 2L));
        both.putAll(epochStats("start", 100L, 200L, 1L));
        both.remove(SourceStatisticsSerializer.columnNullCountKey("start")); // only the shadow carries a null count
        out = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(both, startToTs, Set.of());
        assertEquals(100L, out.get(SourceStatisticsSerializer.columnMinKey("ts")));
        assertEquals(200L, out.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        assertEquals(1L, out.get(SourceStatisticsSerializer.columnValueCountKey("ts")));
        assertNull("no suffix of the shadow survives", out.get(SourceStatisticsSerializer.columnNullCountKey("ts")));
    }

    /** The epoch rescale reads only the column a logical name is read from, never a file column shadowed by a rename. */
    public void testRescaleSkipsAFileColumnShadowedByARename() {
        SourceStatisticsSerializer.EpochScale seconds = new SourceStatisticsSerializer.EpochScale(DataType.DATETIME, 1_000L);
        SourceStatisticsSerializer.EpochRescale out = SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
            epochStats("ts", 7L, 9L, 2L),
            Map.of("start", "ts"),
            Map.of("ts", seconds),
            Map.of("ts", DataType.LONG)
        );
        assertEquals(Set.of(), out.unpoisoned());
        assertEquals(7L, out.stats().get(SourceStatisticsSerializer.columnMinKey("ts")));
    }

    public void testOverlayPoisonSafeMissesAndKeepsCountStar() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        stats.put(SourceStatisticsSerializer.columnMinKey("amount"), 5L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("amount"), 50L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("amount"), 100L);
        stats.put(SourceStatisticsSerializer.columnNullCountKey("amount"), 0L);
        stats.put(SourceStatisticsSerializer.columnSizeBytesKey("amount"), 400L);

        Map<String, Object> out = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(stats, Map.of(), Set.of("amount"));

        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("amount")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxKey("amount")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("amount")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMaxUnservableKey("amount")));
        assertNull(out.get(SourceStatisticsSerializer.columnValueCountKey("amount")));
        assertNull(out.get(SourceStatisticsSerializer.columnNullCountKey("amount")));
        assertEquals(400L, out.get(SourceStatisticsSerializer.columnSizeBytesKey("amount"))); // byte signal survives
        assertEquals(100L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT)); // COUNT(*) stays warm

        // Through SplitStats the poisoned column safe-misses: family present (no implicit-nulls COUNT=0), counts -1,
        // extrema null.
        SplitStats split = SplitStats.of(out);
        assertTrue(split.hasColumn("amount"));
        assertEquals(-1L, split.columnValueCount("amount"));
        assertEquals(-1L, split.columnNullCount("amount"));
        assertNull(split.columnMin("amount"));
        assertNull(split.columnMax("amount"));
    }

    public void testOverlayIdentityReturnsSameInstance() {
        Map<String, Object> stats = Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        assertSame(stats, SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(stats, Map.of(), Set.of()));
    }

    /**
     * Table-driven pin of {@link SourceStatisticsSerializer#rescaleDeclaredEpochColumns}: physical keys
     * are rewritten in the declared unit; overlay is the only rekey. INTEGER extrema {@code longValue()};
     * out-of-range / already-marked / calendar / compound stay poisoned.
     */
    public void testRescaleDeclaredEpochColumns() {
        long rawMin = 1_763_596_800L;
        long rawMax = 1_763_597_100L;
        SourceStatisticsSerializer.EpochScale datetimeSeconds = new SourceStatisticsSerializer.EpochScale(DataType.DATETIME, 1_000L);
        SourceStatisticsSerializer.EpochScale nanosSeconds = new SourceStatisticsSerializer.EpochScale(DataType.DATE_NANOS, 1_000_000_000L);

        // in-range exact, no rename
        {
            Map<String, Object> stats = epochStats("start", rawMin, rawMax, 12L);
            SourceStatisticsSerializer.EpochRescale out = SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                stats,
                Map.of(),
                Map.of("start", datetimeSeconds),
                Map.of("start", DataType.LONG)
            );
            assertEquals(Set.of("start"), out.unpoisoned());
            assertEquals(rawMin * 1_000L, out.stats().get(SourceStatisticsSerializer.columnMinKey("start")));
            assertEquals(rawMax * 1_000L, out.stats().get(SourceStatisticsSerializer.columnMaxKey("start")));
            assertEquals(12L, out.stats().get(SourceStatisticsSerializer.columnValueCountKey("start")));
            assertEquals(rawMin, stats.get(SourceStatisticsSerializer.columnMinKey("start"))); // input not mutated
        }

        // path rename: physical start scaled in place; overlay will rekey to @timestamp
        {
            Map<String, Object> stats = epochStats("start", rawMin, rawMax, 12L);
            SourceStatisticsSerializer.EpochRescale out = SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                stats,
                Map.of("start", "@timestamp"),
                Map.of("@timestamp", datetimeSeconds),
                Map.of("start", DataType.LONG)
            );
            assertEquals(Set.of("@timestamp"), out.unpoisoned());
            assertEquals(rawMin * 1_000L, out.stats().get(SourceStatisticsSerializer.columnMinKey("start")));
            assertEquals(rawMax * 1_000L, out.stats().get(SourceStatisticsSerializer.columnMaxKey("start")));
            assertNull("helper does not write logical keys", out.stats().get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
            Map<String, Object> overlaid = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(
                out.stats(),
                Map.of("start", "@timestamp"),
                Set.of()
            );
            assertEquals(rawMin * 1_000L, overlaid.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
            assertEquals(rawMax * 1_000L, overlaid.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
            assertNull(overlaid.get(SourceStatisticsSerializer.columnMinKey("start")));
        }

        // INTEGER extrema
        {
            Map<String, Object> stats = new HashMap<>();
            stats.put(SourceStatisticsSerializer.columnMinKey("ts"), Integer.valueOf(1_704_067_200));
            stats.put(SourceStatisticsSerializer.columnMaxKey("ts"), Integer.valueOf(1_704_067_299));
            stats.put(SourceStatisticsSerializer.columnValueCountKey("ts"), 10L);
            SourceStatisticsSerializer.EpochRescale out = SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                stats,
                Map.of(),
                Map.of("ts", datetimeSeconds),
                Map.of("ts", DataType.INTEGER)
            );
            assertEquals(Set.of("ts"), out.unpoisoned());
            assertEquals(1_704_067_200L * 1_000L, out.stats().get(SourceStatisticsSerializer.columnMinKey("ts")));
            assertEquals(1_704_067_299L * 1_000L, out.stats().get(SourceStatisticsSerializer.columnMaxKey("ts")));
        }

        // min below range / max above range / DATE_NANOS pre-epoch / DATETIME overflow → poison
        assertTrue(
            SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                epochStats("ts", Math.ceilDiv(Long.MIN_VALUE, 1_000L) - 1, rawMax, 1L),
                Map.of(),
                Map.of("ts", datetimeSeconds),
                Map.of("ts", DataType.LONG)
            ).unpoisoned().isEmpty()
        );
        assertTrue(
            SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                epochStats("ts", rawMin, Long.MAX_VALUE / 1_000L + 1, 1L),
                Map.of(),
                Map.of("ts", datetimeSeconds),
                Map.of("ts", DataType.LONG)
            ).unpoisoned().isEmpty()
        );
        assertTrue(
            SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                epochStats("ts", -1L, 10L, 1L),
                Map.of(),
                Map.of("ts", nanosSeconds),
                Map.of("ts", DataType.LONG)
            ).unpoisoned().isEmpty()
        );

        // existing unservable marker stays; column not unpoisoned
        {
            Map<String, Object> stats = epochStats("ts", rawMin, rawMax, 1L);
            stats.put(SourceStatisticsSerializer.columnMinUnservableKey("ts"), Boolean.TRUE);
            SourceStatisticsSerializer.EpochRescale out = SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                stats,
                Map.of(),
                Map.of("ts", datetimeSeconds),
                Map.of("ts", DataType.LONG)
            );
            assertTrue(out.unpoisoned().isEmpty());
            assertSame(stats, out.stats());
        }

        // absent column / UNSIGNED_LONG / DOUBLE / calendar / compound → never unpoisoned
        assertTrue(
            SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                epochStats("other", rawMin, rawMax, 1L),
                Map.of(),
                Map.of("ts", datetimeSeconds),
                Map.of("other", DataType.LONG)
            ).unpoisoned().isEmpty()
        );
        assertTrue(
            SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                epochStats("ts", rawMin, rawMax, 1L),
                Map.of(),
                Map.of("ts", datetimeSeconds),
                Map.of("ts", DataType.UNSIGNED_LONG)
            ).unpoisoned().isEmpty()
        );
        assertTrue(
            SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                epochStats("ts", rawMin, rawMax, 1L),
                Map.of(),
                Map.of("ts", datetimeSeconds),
                Map.of("ts", DataType.DOUBLE)
            ).unpoisoned().isEmpty()
        );
        assertTrue(
            "calendar formats have no scale",
            SourceStatisticsSerializer.epochScales(Map.of("ts", "yyyyMMdd"), Map.of("ts", DataType.DATETIME)).isEmpty()
        );
        assertTrue(
            "compound formats have no scale",
            SourceStatisticsSerializer.epochScales(Map.of("ts", "epoch_second||epoch_millis"), Map.of("ts", DataType.DATETIME)).isEmpty()
        );
    }

    public void testRestoreVerifiedExtremaSurvivesFoldPoison() {
        Map<String, Object> before = epochStats("ts", 1_000L, 2_000L, 12L);
        Map<String, Object> folded = new HashMap<>();
        folded.put(SourceStatisticsSerializer.columnMinUnservableKey("ts"), Boolean.TRUE);
        folded.put(SourceStatisticsSerializer.columnMaxUnservableKey("ts"), Boolean.TRUE);
        folded.put(SourceStatisticsSerializer.columnValueCountKey("ts"), 12L);
        folded.put(SourceStatisticsSerializer.columnNullCountKey("ts"), 0L);
        Map<String, Object> afterFold = SourceStatisticsSerializer.alignHarvestWithFold(before, folded);
        assertEquals(Boolean.TRUE, afterFold.get(SourceStatisticsSerializer.columnMinUnservableKey("ts")));
        assertNull(afterFold.get(SourceStatisticsSerializer.columnMinKey("ts")));
        Map<String, Object> restored = SourceStatisticsSerializer.restoreVerifiedColumnStats(afterFold, before, Set.of("ts"));
        assertEquals(1_000L, restored.get(SourceStatisticsSerializer.columnMinKey("ts")));
        assertEquals(2_000L, restored.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        assertNull(restored.get(SourceStatisticsSerializer.columnMinUnservableKey("ts")));
        assertEquals(12L, restored.get(SourceStatisticsSerializer.columnValueCountKey("ts")));
    }

    /**
     * The fold comes from the real declared overlay: a declared epoch format poisons the dataset-level column and
     * drops its counts. A file that rescaled the column exactly (every value in range, so no cell fails coercion)
     * gets its counts back together with its extrema; a column it did not verify keeps the fold's loss.
     */
    public void testRestoreVerifiedColumnStatsRestoresCountsDroppedByDeclaredOverlay() {
        Map<String, Object> datasetHarvest = epochStats("start", 1_700_000_000L, 1_700_000_100L, 24L);
        datasetHarvest.putAll(epochStats("other", 1L, 2L, 24L));
        Map<String, Object> folded = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(
            datasetHarvest,
            Map.of("start", "@timestamp"),
            Set.of("@timestamp", "other")
        );
        Map<String, Object> before = epochStats("@timestamp", 1_700_000_000_000L, 1_700_000_050_000L, 12L);
        before.putAll(epochStats("other", 1L, 2L, 12L));
        before.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 12L);
        Map<String, Object> afterFold = SourceStatisticsSerializer.alignHarvestWithFold(before, folded);
        assertNull(afterFold.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp")));

        Map<String, Object> restored = SourceStatisticsSerializer.restoreVerifiedColumnStats(afterFold, before, Set.of("@timestamp"));
        assertEquals(1_700_000_000_000L, restored.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(1_700_000_050_000L, restored.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertNull(restored.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
        assertNull(restored.get(SourceStatisticsSerializer.columnMaxUnservableKey("@timestamp")));
        assertEquals(12L, restored.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp")));
        assertEquals(0L, restored.get(SourceStatisticsSerializer.columnNullCountKey("@timestamp")));
        assertNull("unverified column keeps the fold's count loss", restored.get(SourceStatisticsSerializer.columnValueCountKey("other")));
        assertEquals(Boolean.TRUE, restored.get(SourceStatisticsSerializer.columnMinUnservableKey("other")));
    }

    private static Map<String, Object> epochStats(String column, long min, long max, long valueCount) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, valueCount);
        stats.put(SourceStatisticsSerializer.columnMinKey(column), min);
        stats.put(SourceStatisticsSerializer.columnMaxKey(column), max);
        stats.put(SourceStatisticsSerializer.columnValueCountKey(column), valueCount);
        stats.put(SourceStatisticsSerializer.columnNullCountKey(column), 0L);
        return stats;
    }

    public void testRewriteColumnAsAllNullCopiesAndStripsLeftoverUnservableMarkers() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        stats.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("x"), 20L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        stats.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        stats.put(SourceStatisticsSerializer.columnMinUnservableKey("x"), Boolean.TRUE);
        stats.put(SourceStatisticsSerializer.columnMaxUnservableKey("x"), Boolean.TRUE);
        stats.put(SourceStatisticsSerializer.columnMinKey("id"), 1L);
        Map<String, Object> frozen = Map.copyOf(stats);

        Map<String, Object> out = SourceStatisticsSerializer.rewriteColumnsAsAllNull(frozen, List.of("x"));

        assertNotSame(frozen, out);
        assertEquals(2L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(0L, out.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertEquals(2L, out.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(1L, out.get(SourceStatisticsSerializer.columnMinKey("id")));
        assertEquals(-10L, frozen.get(SourceStatisticsSerializer.columnMinKey("x")));
    }

    public void testAlignHarvestWithFoldPoisonsAndDropsCountsWhenFoldDroppedTheColumn() {
        Map<String, Object> harvest = new HashMap<>();
        harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        harvest.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        harvest.put(SourceStatisticsSerializer.columnMaxKey("x"), 200L);
        harvest.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        harvest.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        harvest.put(SourceStatisticsSerializer.columnMinKey("id"), 1L);
        Map<String, Object> frozenHarvest = Map.copyOf(harvest);

        Map<String, Object> folded = new HashMap<>();
        folded.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 4L);
        folded.put(SourceStatisticsSerializer.columnMinUnservableKey("x"), Boolean.TRUE);
        folded.put(SourceStatisticsSerializer.columnMaxUnservableKey("x"), Boolean.TRUE);

        Map<String, Object> out = SourceStatisticsSerializer.alignHarvestWithFold(frozenHarvest, folded);

        assertNotSame(frozenHarvest, out);
        assertEquals(2L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertNull(out.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(1L, out.get(SourceStatisticsSerializer.columnMinKey("id")));
        assertEquals(-10L, frozenHarvest.get(SourceStatisticsSerializer.columnMinKey("x")));
    }

    public void testAlignHarvestWithFoldPoisonsExtremaAndKeepsCountsWhenFoldKeptCounts() {
        Map<String, Object> harvest = new HashMap<>();
        harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        harvest.put(SourceStatisticsSerializer.columnMinKey("x"), 1L);
        harvest.put(SourceStatisticsSerializer.columnMaxKey("x"), 2L);
        harvest.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        harvest.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> folded = new HashMap<>();
        folded.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 4L);
        folded.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        folded.put(SourceStatisticsSerializer.columnNullCountKey("x"), 2L);
        folded.put(SourceStatisticsSerializer.columnMinUnservableKey("x"), Boolean.TRUE);
        folded.put(SourceStatisticsSerializer.columnMaxUnservableKey("x"), Boolean.TRUE);

        Map<String, Object> out = SourceStatisticsSerializer.alignHarvestWithFold(harvest, folded);

        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(2L, out.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertEquals(0L, out.get(SourceStatisticsSerializer.columnNullCountKey("x")));
    }

    public void testAlignHarvestWithFoldKeepsTheExtremumTheFoldStillServes() {
        Map<String, Object> harvest = new HashMap<>();
        harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        harvest.put(SourceStatisticsSerializer.columnMinKey("x"), 1.0);
        harvest.put(SourceStatisticsSerializer.columnMaxKey("x"), 100.0);
        harvest.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        harvest.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> folded = new HashMap<>();
        folded.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 4L);
        folded.put(SourceStatisticsSerializer.columnMaxKey("x"), 100.0);
        folded.put(SourceStatisticsSerializer.columnMinUnservableKey("x"), Boolean.TRUE);
        folded.put(SourceStatisticsSerializer.columnValueCountKey("x"), 4L);
        folded.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> out = SourceStatisticsSerializer.alignHarvestWithFold(harvest, folded);

        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(100.0, out.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
    }

    public void testAlignHarvestWithFoldKeepsTheMinimumWhenOnlyTheMaximumIsUnservable() {
        Map<String, Object> harvest = new HashMap<>();
        harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        harvest.put(SourceStatisticsSerializer.columnMinKey("x"), -100.0);
        harvest.put(SourceStatisticsSerializer.columnMaxKey("x"), -1.0);
        harvest.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        harvest.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> folded = new HashMap<>();
        folded.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 4L);
        folded.put(SourceStatisticsSerializer.columnMinKey("x"), -100.0);
        folded.put(SourceStatisticsSerializer.columnMaxUnservableKey("x"), Boolean.TRUE);
        folded.put(SourceStatisticsSerializer.columnValueCountKey("x"), 4L);
        folded.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> out = SourceStatisticsSerializer.alignHarvestWithFold(harvest, folded);

        assertEquals(-100.0, out.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
    }

    public void testAlignHarvestWithFoldIsIdentityWhenFoldServedTheColumn() {
        Map<String, Object> harvest = new HashMap<>();
        harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        harvest.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        harvest.put(SourceStatisticsSerializer.columnMaxKey("x"), 20L);
        harvest.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        harvest.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        Map<String, Object> frozen = Map.copyOf(harvest);

        Map<String, Object> folded = new HashMap<>();
        folded.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 4L);
        folded.put(SourceStatisticsSerializer.columnMinKey("x"), 1L);
        folded.put(SourceStatisticsSerializer.columnMaxKey("x"), 2L);
        folded.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        folded.put(SourceStatisticsSerializer.columnNullCountKey("x"), 2L);

        assertSame(frozen, SourceStatisticsSerializer.alignHarvestWithFold(frozen, folded));
    }

    public void testOverlayPinnedColumnsPoisonsExtremaAndDropsCountsKeepingRowCount() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 3L);
        stats.put(SourceStatisticsSerializer.columnMinKey("col"), 10L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("col"), 20L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("col"), 2L);
        stats.put(SourceStatisticsSerializer.columnNullCountKey("col"), 1L);
        stats.put(SourceStatisticsSerializer.columnSizeBytesKey("col"), 24L);

        // null_field: the pinned column's harvest was taken at a narrower read type, so its extrema and value/null
        // counts are untrustworthy and must safe-miss. The row count is unaffected under null_field (no row dropped).
        Map<String, Object> out = SourceStatisticsSerializer.overlayPinnedColumnsOnStats(stats, Set.of("col"), false);

        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("col")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxKey("col")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMinUnservableKey("col")));
        assertEquals(Boolean.TRUE, out.get(SourceStatisticsSerializer.columnMaxUnservableKey("col")));
        assertNull(out.get(SourceStatisticsSerializer.columnValueCountKey("col")));
        assertNull(out.get(SourceStatisticsSerializer.columnNullCountKey("col")));
        assertEquals("byte signal survives", 24L, out.get(SourceStatisticsSerializer.columnSizeBytesKey("col")));
        assertEquals("null_field keeps the row count", 3L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testOverlayPinnedColumnsDropsRowCountUnderSkipRow() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("col"), 2L);

        // skip_row: the narrow read dropped the whole row that failed to parse, so the harvested row count is short
        // by that row and COUNT(*) must safe-miss too.
        Map<String, Object> out = SourceStatisticsSerializer.overlayPinnedColumnsOnStats(stats, Set.of("col"), true);

        assertNull(out.get(SourceStatisticsSerializer.columnValueCountKey("col")));
        assertNull("skip_row drops the stale row count", out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testOverlayPinnedColumnsIdentityReturnsSameInstance() {
        Map<String, Object> stats = Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        assertSame(stats, SourceStatisticsSerializer.overlayPinnedColumnsOnStats(stats, Set.of(), false));
    }

    public void testRemoveColumnStatFamiliesStripsWholeFamilyKeepingRowCountAndOtherColumns() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 3L);
        stats.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, 512L);
        stats.put(SourceStatisticsSerializer.columnMinKey("col"), 10L);
        stats.put(SourceStatisticsSerializer.columnMaxKey("col"), 20L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("col"), 3L);
        stats.put(SourceStatisticsSerializer.columnNullCountKey("col"), 0L);
        stats.put(SourceStatisticsSerializer.columnSizeBytesKey("col"), 24L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("other"), 5L);

        // Commit path under null_field: strip the pinned column's whole family so the shared entry keeps the solo
        // narrow read's own committed stats. Unlike the serve-side overlay, no unservable markers are written and
        // size_bytes is removed too, and the row count survives (null_field keeps the row).
        Map<String, Object> out = SourceStatisticsSerializer.removeColumnStatFamilies(stats, Set.of("col"), false);

        assertNull(out.get(SourceStatisticsSerializer.columnMinKey("col")));
        assertNull(out.get(SourceStatisticsSerializer.columnMaxKey("col")));
        assertNull(out.get(SourceStatisticsSerializer.columnValueCountKey("col")));
        assertNull(out.get(SourceStatisticsSerializer.columnNullCountKey("col")));
        assertNull(out.get(SourceStatisticsSerializer.columnSizeBytesKey("col")));
        assertNull("strip does not write unservable markers", out.get(SourceStatisticsSerializer.columnMinUnservableKey("col")));
        assertNull("strip does not write unservable markers", out.get(SourceStatisticsSerializer.columnMaxUnservableKey("col")));
        assertEquals("null_field keeps the row count", 3L, out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals("file byte signal is untouched", 512L, out.get(SourceStatisticsSerializer.STATS_SIZE_BYTES));
        assertEquals("an unpinned column's stats survive", 5L, out.get(SourceStatisticsSerializer.columnValueCountKey("other")));
    }

    public void testRemoveColumnStatFamiliesDropsRowCountUnderSkipRow() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 3L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("col"), 3L);

        // skip_row: the pinned read parsed a row the narrow read drops, so its row count is stale for the shared entry.
        Map<String, Object> out = SourceStatisticsSerializer.removeColumnStatFamilies(stats, Set.of("col"), true);

        assertNull(out.get(SourceStatisticsSerializer.columnValueCountKey("col")));
        assertNull("skip_row drops the stale row count", out.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testRemoveColumnStatFamiliesIdentityReturnsSameInstanceWhenNothingPinned() {
        Map<String, Object> stats = Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        assertSame(stats, SourceStatisticsSerializer.removeColumnStatFamilies(stats, Set.of(), false));
    }

    /**
     * The serve gate. A query must not be handed statistics measured by a read configured differently — the dual of
     * the publish gate, and the only thing standing between a mapped dataset under a lenient policy and its inferred
     * sibling's row count (the declared overlay poisons columns, but the row count is not a column).
     */
    public void testRestrictToReadConfigDropsForeignMeasurements() {
        Map<String, Object> stats = statsWithReadConfig("config-inferred", 100L, 7L);

        Map<String, Object> restricted = SourceStatisticsSerializer.restrictToReadConfig(stats, "config-declared");

        assertFalse(
            "a row count measured by a differently-configured read must not be served",
            restricted.containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
        );
        assertFalse("nor may its per-column statistics", restricted.containsKey(SourceStatisticsSerializer.columnMinKey("id")));
    }

    /** The one licensed crossing: under FAIL_FAST the physical record count is the same number for every read. */
    public void testRestrictToReadConfigKeepsOnlyTheLicensedCount() {
        Map<String, Object> stats = statsWithReadConfig("config-inferred", 100L, 7L);
        stats.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);

        Map<String, Object> restricted = SourceStatisticsSerializer.restrictToReadConfig(stats, "config-declared");

        assertEquals("the licensed count crosses", 100L, restricted.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertFalse(
            "a column extremum depends on the type the column was read at and never crosses",
            restricted.containsKey(SourceStatisticsSerializer.columnMinKey("id"))
        );
    }

    /**
     * The licence is granted under a decode-semantics revision and honoured only under the same one. A producer
     * from before the value carried a revision wrote {@code Boolean.TRUE}; one from a later revision writes that
     * revision. Either way the count measured rows this node would not produce, and the rolling upgrade across a
     * revision bump is exactly when both appear, so the count is refused rather than served under a rule it never
     * ran. Without this the fingerprint bump separates only the per-column statistics, since the count is the one
     * measurement licensed to cross a fingerprint mismatch.
     */
    public void testRestrictToReadConfigRefusesACountLicensedUnderAnotherRevision() {
        for (Object foreign : List.of(Boolean.TRUE, ExternalStats.ROW_COUNT_LICENCE + 1)) {
            Map<String, Object> stats = statsWithReadConfig("config-inferred", 100L, 7L);
            stats.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, foreign);

            Map<String, Object> restricted = SourceStatisticsSerializer.restrictToReadConfig(stats, "config-declared");

            assertFalse(
                "a count licensed under [" + foreign + "] must not cross: " + restricted,
                restricted.containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    /** Its own configuration serves everything, or the gate would take every warm read cold. */
    public void testRestrictToReadConfigPassesItsOwnMeasurements() {
        Map<String, Object> stats = statsWithReadConfig("config-inferred", 100L, 7L);

        Map<String, Object> restricted = SourceStatisticsSerializer.restrictToReadConfig(stats, "config-inferred");

        assertEquals(100L, restricted.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(7L, restricted.get(SourceStatisticsSerializer.columnMinKey("id")));
    }

    /**
     * An entry carrying no configuration predates this identity, or came from a rail that records none (the columnar
     * readers). It behaves exactly as it did before, rather than going cold on an identity it never participated in.
     */
    public void testRestrictToReadConfigLeavesConfiglessEntriesAlone() {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        stats.put(SourceStatisticsSerializer.columnMinKey("id"), 7L);

        Map<String, Object> restricted = SourceStatisticsSerializer.restrictToReadConfig(stats, "config-declared");

        assertEquals(100L, restricted.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(7L, restricted.get(SourceStatisticsSerializer.columnMinKey("id")));
    }

    /**
     * A fold over files measured by the SAME resolved read configuration was itself measured by it, so the merged
     * map must carry it. Without this the multi-file fold arrives at the serve gate unstamped, takes the
     * pass-through meant for the columnar readers that stamp nothing, and hands one dataset a measurement another
     * dataset's read produced.
     */
    public void testMergeStatisticsReattachesAgreedReadConfig() {
        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(
            List.of(statsWithReadConfig("aaa", 100L, 7L), statsWithReadConfig("aaa", 200L, 9L))
        );

        assertEquals(
            "the fold inherits the configuration every input shared",
            "aaa",
            merged.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY)
        );
        assertFalse(
            "and is therefore refused to a differently-configured read",
            SourceStatisticsSerializer.restrictToReadConfig(merged, "bbb").containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
        );
        assertEquals(
            "while its own read is served",
            300L,
            SourceStatisticsSerializer.restrictToReadConfig(merged, "aaa").get(SourceStatisticsSerializer.STATS_ROW_COUNT)
        );
    }

    /**
     * The columnar readers harvest without stamping a read configuration. A fold over their contributions must stay
     * unstamped so the serve gate's deliberate pass-through still applies -- stamping anything here would take
     * warmth away from a rail that never joins this identity.
     */
    public void testMergeStatisticsLeavesUnstampedFoldUnstamped() {
        Map<String, Object> a = new HashMap<>(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L));
        Map<String, Object> b = new HashMap<>(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 200L));

        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(List.of(a, b));

        assertFalse(
            "an unstamped fold must not acquire a configuration it never had",
            merged.containsKey(ExternalStats.READ_CONFIG_FINGERPRINT_KEY)
        );
        assertEquals(300L, SourceStatisticsSerializer.restrictToReadConfig(merged, "aaa").get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    /**
     * A union_by_name glob legitimately resolves per-file-different read configurations, so the fold belongs to no
     * single one. Leaving it unstamped would be indistinguishable from the columnar case and would serve it to
     * everybody; the sentinel makes it known-and-never-matching instead. Mixed PRESENCE -- one stamped input, one
     * not -- is the same situation and gets the same answer.
     */
    public void testMergeStatisticsStampsMixedSentinel() {
        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(
            List.of(statsWithReadConfig("aaa", 100L, 7L), statsWithReadConfig("ccc", 200L, 9L))
        );

        assertEquals(ReadConfigFingerprint.MIXED, merged.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY));
        assertFalse(
            "not even a constituent configuration may be served a fold it only partly measured",
            SourceStatisticsSerializer.restrictToReadConfig(merged, "aaa").containsKey(SourceStatisticsSerializer.STATS_ROW_COUNT)
        );

        Map<String, Object> unstamped = new HashMap<>(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 50L));
        Map<String, Object> mixedPresence = SourceStatisticsSerializer.mergeStatistics(
            List.of(statsWithReadConfig("aaa", 100L, 7L), unstamped)
        );
        assertEquals(ReadConfigFingerprint.MIXED, mixedPresence.get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY));
    }

    /**
     * The licence that lets a physical record count cross configurations folds as an AND: a sum of
     * configuration-independent counts is itself configuration-independent, but one unlicensed input makes the sum
     * depend on how that file's rows were read. Note what still crosses under the licence -- the count, never the
     * extrema.
     */
    public void testMergeStatisticsLicenceRequiresEveryInput() {
        Map<String, Object> first = statsWithReadConfig("aaa", 100L, 7L);
        first.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);
        Map<String, Object> second = statsWithReadConfig("ccc", 200L, 9L);
        second.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);

        Map<String, Object> allLicensed = SourceStatisticsSerializer.mergeStatistics(List.of(first, second));
        assertEquals(ExternalStats.ROW_COUNT_LICENCE, allLicensed.get(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY));
        Map<String, Object> served = SourceStatisticsSerializer.restrictToReadConfig(allLicensed, "foreign");
        assertEquals("the licensed count crosses", 300L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertFalse("the extrema do not", served.containsKey(SourceStatisticsSerializer.columnMinKey("id")));

        Map<String, Object> unlicensed = statsWithReadConfig("aaa", 200L, 9L);
        Map<String, Object> partly = SourceStatisticsSerializer.mergeStatistics(List.of(first, unlicensed));
        assertFalse(
            "one unlicensed input withdraws the licence from the sum",
            partly.containsKey(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY)
        );
    }

    public void testEmbedAndExtractReadableUnitCount() {
        SourceStatistics stats = new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(10L);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.of(100L);
            }

            @Override
            public OptionalLong readableUnitCount() {
                return OptionalLong.of(1L);
            }
        };
        Map<String, Object> embedded = SourceStatisticsSerializer.embedStatistics(Map.of(), stats);
        assertEquals(1L, embedded.get(SourceStatisticsSerializer.STATS_READABLE_UNIT_COUNT));
        SourceStatistics extracted = SourceStatisticsSerializer.extractStatistics(embedded).orElseThrow();
        assertEquals(1L, extracted.readableUnitCount().orElse(-1));
    }

    public void testFromSourcePrefersTypedThenReconstructsFromFlatMap() {
        SourceStatistics typed = new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(7L);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.empty();
            }

            @Override
            public OptionalLong readableUnitCount() {
                return OptionalLong.of(1L);
            }
        };
        SourceMetadata withTyped = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return List.of();
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "s3://b/f.parquet";
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                return Optional.of(typed);
            }
        };
        assertSame(typed, SourceStatisticsSerializer.fromSource(withTyped));

        Map<String, Object> cached = new HashMap<>();
        cached.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 7L);
        cached.put(SourceStatisticsSerializer.STATS_READABLE_UNIT_COUNT, 1L);
        SourceMetadata cacheHit = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return List.of();
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "s3://b/f.parquet";
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return cached;
            }
        };
        SourceStatistics reconstructed = SourceStatisticsSerializer.fromSource(cacheHit);
        assertNotNull(reconstructed);
        assertEquals(7L, reconstructed.rowCount().orElse(-1));
        assertEquals(1L, reconstructed.readableUnitCount().orElse(-1));
        assertNull(SourceStatisticsSerializer.fromSource(null));
    }

    public void testMergeStatisticsDropsReadableUnitCount() {
        Map<String, Object> a = new HashMap<>();
        a.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        a.put(SourceStatisticsSerializer.STATS_READABLE_UNIT_COUNT, 1L);
        Map<String, Object> b = new HashMap<>();
        b.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 20L);
        b.put(SourceStatisticsSerializer.STATS_READABLE_UNIT_COUNT, 1L);
        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(List.of(a, b));
        assertEquals(30L, merged.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertFalse(
            "readable unit count is per-file shape and must not fold into a dataset total",
            merged.containsKey(SourceStatisticsSerializer.STATS_READABLE_UNIT_COUNT)
        );
    }

    public void testMultivaluedColumnsSurviveReadConfigRestrictionAndRename() {
        Map<String, Object> base = SourceStatisticsSerializer.stampMultivaluedColumns(
            statsWithReadConfig("rc-1", 10L, 1L),
            List.of("raw_tags", "other")
        );
        Map<String, Object> restricted = SourceStatisticsSerializer.restrictToReadConfig(base, "rc-2");
        assertEquals(Set.of("raw_tags", "other"), SourceStatisticsSerializer.multivaluedColumnNames(restricted));

        Map<String, Object> overlaid = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(
            restricted,
            Map.of("raw_tags", "tags"),
            Set.of()
        );
        assertEquals(Set.of("tags", "other"), SourceStatisticsSerializer.multivaluedColumnNames(overlaid));
    }

    private static Map<String, Object> statsWithReadConfig(String readConfig, long rowCount, long columnMin) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowCount);
        stats.put(SourceStatisticsSerializer.columnMinKey("id"), columnMin);
        return stats;
    }
}
