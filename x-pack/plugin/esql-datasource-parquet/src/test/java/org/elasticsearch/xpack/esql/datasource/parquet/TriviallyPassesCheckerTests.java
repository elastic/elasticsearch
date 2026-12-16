/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.DoubleStatistics;
import org.apache.parquet.column.statistics.FloatStatistics;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.file.Path;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link TriviallyPassesChecker}. These tests construct {@link BlockMetaData}
 * directly with synthetic {@link Statistics} so that each predicate / stats combination can be
 * exercised in isolation without writing real Parquet files.
 */
public class TriviallyPassesCheckerTests extends ESTestCase {

    private static final String COL = "id";

    // ----- Eq -----

    public void testEqTriviallyPassesWhenMinEqualsMaxEqualsValue() {
        BlockMetaData block = blockWithIntStats(5, 5, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.eq(FilterApi.intColumn(COL), 5), block));
    }

    public void testEqDoesNotTriviallyPassWhenRangeStraddlesValue() {
        BlockMetaData block = blockWithIntStats(3, 7, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.eq(FilterApi.intColumn(COL), 5), block));
    }

    public void testEqDoesNotTriviallyPassWhenColumnHasNulls() {
        BlockMetaData block = blockWithIntStats(5, 5, 1L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.eq(FilterApi.intColumn(COL), 5), block));
    }

    public void testEqWithNullLiteralTriviallyPassesWhenAllRowsNull() {
        BlockMetaData block = blockWithAllNullIntStats(50L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.eq(FilterApi.intColumn(COL), null), block));
    }

    public void testEqWithNullLiteralDoesNotTriviallyPassWhenSomeRowsNonNull() {
        BlockMetaData block = blockWithIntStats(1, 1, 5L, 50L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.eq(FilterApi.intColumn(COL), null), block));
    }

    // ----- NotEq -----

    public void testNotEqTriviallyPassesWhenValueAboveMax() {
        BlockMetaData block = blockWithIntStats(1, 5, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(FilterApi.intColumn(COL), 6), block));
    }

    public void testNotEqTriviallyPassesWhenValueBelowMin() {
        BlockMetaData block = blockWithIntStats(10, 20, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(FilterApi.intColumn(COL), 9), block));
    }

    public void testNotEqDoesNotTriviallyPassWhenValueWithinRange() {
        BlockMetaData block = blockWithIntStats(1, 10, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.notEq(FilterApi.intColumn(COL), 5), block));
    }

    public void testNotEqDoesNotTriviallyPassWhenColumnHasNulls() {
        BlockMetaData block = blockWithIntStats(1, 5, 1L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.notEq(FilterApi.intColumn(COL), 100), block));
    }

    public void testNotEqWithNullLiteralTriviallyPassesWhenNoNulls() {
        BlockMetaData block = blockWithIntStats(1, 5, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(FilterApi.intColumn(COL), null), block));
    }

    public void testNotEqWithNullLiteralDoesNotTriviallyPassWhenAnyNulls() {
        BlockMetaData block = blockWithIntStats(1, 5, 1L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.notEq(FilterApi.intColumn(COL), null), block));
    }

    // ----- Lt / LtEq / Gt / GtEq -----

    public void testLtTriviallyPasses() {
        BlockMetaData block = blockWithIntStats(0, 9, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.lt(FilterApi.intColumn(COL), 10), block));
    }

    public void testLtBoundaryDoesNotTriviallyPass() {
        // max == value, so Lt fails for max
        BlockMetaData block = blockWithIntStats(0, 10, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.lt(FilterApi.intColumn(COL), 10), block));
    }

    public void testLtEqTriviallyPassesAtBoundary() {
        BlockMetaData block = blockWithIntStats(0, 10, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.ltEq(FilterApi.intColumn(COL), 10), block));
    }

    public void testGtEqTriviallyPasses() {
        BlockMetaData block = blockWithIntStats(15, 20, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.gtEq(FilterApi.intColumn(COL), 10), block));
    }

    public void testGtEqDoesNotTriviallyPassWhenStatsStraddleThreshold() {
        BlockMetaData block = blockWithIntStats(5, 20, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gtEq(FilterApi.intColumn(COL), 10), block));
    }

    public void testGtTriviallyPassesAtBoundary() {
        // min == 11, value == 10, so min > 10 holds for every row
        BlockMetaData block = blockWithIntStats(11, 20, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.gt(FilterApi.intColumn(COL), 10), block));
    }

    public void testGtEqualBoundaryDoesNotTriviallyPass() {
        BlockMetaData block = blockWithIntStats(10, 20, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(FilterApi.intColumn(COL), 10), block));
    }

    public void testRangePredicateAndTriviallyPasses() {
        // x BETWEEN 10 AND 20 (inclusive both ends)
        FilterPredicate pred = FilterApi.and(FilterApi.gtEq(FilterApi.intColumn(COL), 10), FilterApi.ltEq(FilterApi.intColumn(COL), 20));
        BlockMetaData block = blockWithIntStats(12, 18, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(pred, block));
    }

    public void testRangePredicateAndDoesNotTriviallyPassWhenOneSideFails() {
        FilterPredicate pred = FilterApi.and(FilterApi.gtEq(FilterApi.intColumn(COL), 10), FilterApi.ltEq(FilterApi.intColumn(COL), 20));
        BlockMetaData block = blockWithIntStats(12, 25, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(pred, block));
    }

    // ----- In / NotIn -----

    public void testInWithSingletonValueRangeTriviallyPasses() {
        // min == max == 5, set contains 5
        BlockMetaData block = blockWithIntStats(5, 5, 0L, 50L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), Set.of(5, 10)), block));
    }

    public void testInWithMultiValueRangeDoesNotTriviallyPass() {
        BlockMetaData block = blockWithIntStats(5, 7, 0L, 50L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), Set.of(5, 10)), block));
    }

    public void testInDoesNotTriviallyPassWhenColumnHasNulls() {
        BlockMetaData block = blockWithIntStats(5, 5, 1L, 50L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), Set.of(5, 10)), block));
    }

    public void testInIgnoresNullMemberWhenAnotherMemberMatchesConstantColumn() {
        BlockMetaData block = blockWithIntStats(5, 5, 0L, 100L);
        Set<Integer> values = new HashSet<>(Arrays.asList(5, null));
        assertTrue(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), values), block));
    }

    public void testInWithOnlyNullMemberDoesNotTriviallyPass() {
        BlockMetaData block = blockWithIntStats(5, 5, 0L, 100L);
        Set<Integer> values = new HashSet<>(Arrays.asList((Integer) null));
        assertFalse(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), values), block));
    }

    public void testNotInWithNullMemberDoesNotTriviallyPass() {
        BlockMetaData block = blockWithIntStats(5, 9, 0L, 100L);
        Set<Integer> values = new HashSet<>(Arrays.asList(99, null));
        assertFalse(TriviallyPassesChecker.check(FilterApi.notIn(FilterApi.intColumn(COL), values), block));
    }

    public void testInWithContiguousSignedRangeTriviallyPasses() {
        BlockMetaData intBlock = blockWithIntStats(10, 12, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), Set.of(10, 11, 12, 99)), intBlock));
        assertFalse(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), Set.of(10, 12, 99)), intBlock));
        Set<Integer> withNull = new HashSet<>(List.of(99, 12, 10, 11));
        withNull.add(null);
        assertTrue(TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), withNull), intBlock));

        BlockMetaData longBlock = blockWithLongStats(10L, 12L, 0L, 100L, null);
        assertTrue(TriviallyPassesChecker.check(FilterApi.in(FilterApi.longColumn(COL), Set.of(10L, 11L, 12L, 99L)), longBlock));
        assertFalse(TriviallyPassesChecker.check(FilterApi.in(FilterApi.longColumn(COL), Set.of(10L, 12L, 99L)), longBlock));
    }

    public void testInNearCoveredMissDoesNotRescanAndCapsSpan() {
        class CountingSet<T> extends AbstractSet<T> {
            private final Set<T> delegate;
            final AtomicInteger containsCalls = new AtomicInteger();
            final AtomicInteger iteratorCalls = new AtomicInteger();

            CountingSet(Set<T> delegate) {
                this.delegate = delegate;
            }

            @Override
            public boolean contains(Object o) {
                containsCalls.incrementAndGet();
                return delegate.contains(o);
            }

            @Override
            public Iterator<T> iterator() {
                iteratorCalls.incrementAndGet();
                return delegate.iterator();
            }

            @Override
            public int size() {
                return delegate.size();
            }
        }

        // Near-covered miss: [1000, 1999] vs {1000..1997, 1999, 5000} must not perform a second
        // linear pass over the literal set and must stop at the missing 1998.
        Set<Integer> nearMissInts = new HashSet<>();
        Set<Long> nearMissLongs = new HashSet<>();
        for (int i = 1000; i <= 1997; i++) {
            nearMissInts.add(i);
            nearMissLongs.add((long) i);
        }
        nearMissInts.add(1999);
        nearMissInts.add(5000);
        nearMissLongs.add(1999L);
        nearMissLongs.add(5000L);

        CountingSet<Integer> trackedInts = new CountingSet<>(nearMissInts);
        assertFalse(
            TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), trackedInts), blockWithIntStats(1000, 1999, 0L, 2000L))
        );
        assertEquals(0, trackedInts.iteratorCalls.get());
        assertTrue("expected single bounded scan, got " + trackedInts.containsCalls.get(), trackedInts.containsCalls.get() <= 1000);

        CountingSet<Long> trackedLongs = new CountingSet<>(nearMissLongs);
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), trackedLongs),
                blockWithLongStats(1000L, 1999L, 0L, 2000L, null)
            )
        );
        assertEquals(0, trackedLongs.iteratorCalls.get());
        assertTrue("expected single bounded scan, got " + trackedLongs.containsCalls.get(), trackedLongs.containsCalls.get() <= 1000);

        // Singleton bounds check in O(1) without iterating the set.
        trackedInts.containsCalls.set(0);
        assertTrue(
            TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), trackedInts), blockWithIntStats(1000, 1000, 0L, 2000L))
        );
        assertEquals(0, trackedInts.iteratorCalls.get());
        assertEquals(1, trackedInts.containsCalls.get());

        // Pin the exact cap boundary for both INT32 and INT64: span 4096 (4097 inclusive values)
        // passes, while span 4097 (4098 inclusive values) declines with zero probes.
        Set<Integer> boundaryInts = new HashSet<>();
        Set<Long> boundaryLongs = new HashSet<>();
        for (int i = 0; i <= 4097; i++) {
            boundaryInts.add(i);
            boundaryLongs.add((long) i);
        }
        CountingSet<Integer> trackedBoundaryInts = new CountingSet<>(boundaryInts);
        assertTrue(
            TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), trackedBoundaryInts), blockWithIntStats(0, 4096, 0L, 5000L))
        );
        assertEquals(0, trackedBoundaryInts.iteratorCalls.get());
        assertEquals(4097, trackedBoundaryInts.containsCalls.get());

        trackedBoundaryInts.containsCalls.set(0);
        assertFalse(
            TriviallyPassesChecker.check(FilterApi.in(FilterApi.intColumn(COL), trackedBoundaryInts), blockWithIntStats(0, 4097, 0L, 5000L))
        );
        assertEquals(0, trackedBoundaryInts.iteratorCalls.get());
        assertEquals(0, trackedBoundaryInts.containsCalls.get());

        CountingSet<Long> trackedBoundaryLongs = new CountingSet<>(boundaryLongs);
        assertTrue(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), trackedBoundaryLongs),
                blockWithLongStats(0L, 4096L, 0L, 5000L, null)
            )
        );
        assertEquals(0, trackedBoundaryLongs.iteratorCalls.get());
        assertEquals(4097, trackedBoundaryLongs.containsCalls.get());

        trackedBoundaryLongs.containsCalls.set(0);
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), trackedBoundaryLongs),
                blockWithLongStats(0L, 4097L, 0L, 5000L, null)
            )
        );
        assertEquals(0, trackedBoundaryLongs.iteratorCalls.get());
        assertEquals(0, trackedBoundaryLongs.containsCalls.get());
    }

    public void testInContiguousSignedEdgesAndOverflowSafety() {
        assertTrue(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.intColumn(COL), Set.of(Integer.MAX_VALUE - 1, Integer.MAX_VALUE)),
                blockWithIntStats(Integer.MAX_VALUE - 1, Integer.MAX_VALUE, 0L, 50L)
            )
        );
        assertTrue(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.intColumn(COL), Set.of(Integer.MIN_VALUE, Integer.MIN_VALUE + 1)),
                blockWithIntStats(Integer.MIN_VALUE, Integer.MIN_VALUE + 1, 0L, 50L)
            )
        );
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.intColumn(COL), Set.of(Integer.MIN_VALUE, Integer.MAX_VALUE)),
                blockWithIntStats(Integer.MIN_VALUE, Integer.MAX_VALUE, 0L, 50L)
            )
        );
        assertTrue(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), Set.of(Long.MAX_VALUE - 1, Long.MAX_VALUE)),
                blockWithLongStats(Long.MAX_VALUE - 1, Long.MAX_VALUE, 0L, 50L, null)
            )
        );
        assertTrue(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), Set.of(Long.MIN_VALUE, Long.MIN_VALUE + 1)),
                blockWithLongStats(Long.MIN_VALUE, Long.MIN_VALUE + 1, 0L, 50L, null)
            )
        );
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), Set.of(Long.MIN_VALUE, Long.MAX_VALUE)),
                blockWithLongStats(Long.MIN_VALUE, Long.MAX_VALUE, 0L, 50L, null)
            )
        );
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), Set.of(-1L, Long.MAX_VALUE)),
                blockWithLongStats(-1L, Long.MAX_VALUE, 0L, 50L, null)
            )
        );
    }

    public void testInContiguousInvalidStatsAndValueCountMismatch() {
        FilterPredicate intIn = FilterApi.in(FilterApi.intColumn(COL), Set.of(10, 11, 12));
        assertFalse(TriviallyPassesChecker.check(intIn, blockWithIntStats(10, 12, 1L, 100L)));

        IntStatistics unsetNulls = new IntStatistics();
        unsetNulls.setMinMax(10, 12);
        unsetNulls.setNumNulls(-1L);
        assertFalse(TriviallyPassesChecker.check(intIn, blockWithStats(unsetNulls, 100L)));
        assertFalse(TriviallyPassesChecker.check(intIn, blockWithStats(new IntStatistics(), 100L)));
        assertFalse(TriviallyPassesChecker.check(intIn, blockWithIntStats(12, 10, 0L, 100L)));
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.longColumn(COL), Set.of(10L, 11L, 12L)),
                blockWithLongStats(12L, 10L, 0L, 100L, null)
            )
        );
        assertFalse(TriviallyPassesChecker.check(intIn, blockWithIntStats(10, 12, 0L, 150L, 100L, null)));
    }

    public void testInContiguousTypeAndMismatchControls() {
        FilterPredicate intIn = FilterApi.in(FilterApi.intColumn(COL), Set.of(10, 11, 12));
        FilterPredicate longIn = FilterApi.in(FilterApi.longColumn(COL), Set.of(10L, 11L, 12L));

        assertTrue(TriviallyPassesChecker.check(intIn, blockWithIntStats(10, 12, 0L, 100L, 100L, LogicalTypeAnnotation.intType(32, true))));
        assertTrue(TriviallyPassesChecker.check(intIn, blockWithIntStats(10, 12, 0L, 100L, 100L, LogicalTypeAnnotation.intType(16, true))));
        assertTrue(TriviallyPassesChecker.check(longIn, blockWithLongStats(10L, 12L, 0L, 100L, LogicalTypeAnnotation.intType(64, true))));

        for (LogicalTypeAnnotation declinedInt : List.of(
            LogicalTypeAnnotation.intType(32, false),
            LogicalTypeAnnotation.decimalType(2, 9),
            LogicalTypeAnnotation.dateType()
        )) {
            assertFalse(TriviallyPassesChecker.check(intIn, blockWithIntStats(10, 12, 0L, 100L, 100L, declinedInt)));
        }
        for (LogicalTypeAnnotation declinedLong : List.of(
            LogicalTypeAnnotation.intType(64, false),
            LogicalTypeAnnotation.decimalType(2, 18),
            LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS),
            LogicalTypeAnnotation.timeType(true, LogicalTypeAnnotation.TimeUnit.MICROS)
        )) {
            assertFalse(TriviallyPassesChecker.check(longIn, blockWithLongStats(10L, 12L, 0L, 100L, declinedLong)));
        }

        DoubleStatistics doubleStats = new DoubleStatistics();
        doubleStats.setMinMax(10.0d, 12.0d);
        doubleStats.setNumNulls(0L);
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.doubleColumn(COL), Set.of(10.0d, 11.0d, 12.0d)),
                blockWithStats(doubleStats, 100L)
            )
        );
        BinaryStatistics binaryStats = new BinaryStatistics();
        binaryStats.setMinMax(Binary.fromString("a"), Binary.fromString("c"));
        binaryStats.setNumNulls(0L);
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.in(FilterApi.binaryColumn(COL), Set.of(Binary.fromString("a"), Binary.fromString("b"), Binary.fromString("c"))),
                blockWithStats(binaryStats, 100L)
            )
        );

        assertFalse(TriviallyPassesChecker.check(longIn, blockWithIntStats(10, 12, 0L, 100L)));
        assertFalse(TriviallyPassesChecker.check(longIn, blockWithIntStats(10, 10, 0L, 100L)));
        assertFalse(TriviallyPassesChecker.check(intIn, blockWithLongStats(10L, 12L, 0L, 100L, null)));
        assertFalse(TriviallyPassesChecker.check(intIn, blockWithLongStats(10L, 10L, 0L, 100L, null)));
    }

    public void testNotInTriviallyPassesWhenSetEntirelyOutsideRange() {
        BlockMetaData block = blockWithIntStats(50, 60, 0L, 100L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.notIn(FilterApi.intColumn(COL), Set.of(5, 10)), block));
    }

    public void testNotInDoesNotTriviallyPassWhenSetIntersectsRange() {
        BlockMetaData block = blockWithIntStats(5, 60, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.notIn(FilterApi.intColumn(COL), Set.of(50, 70)), block));
    }

    // ----- Or -----

    public void testOrTriviallyPassesWhenEitherSideTriviallyPasses() {
        // x == 5 (min=max=5, no nulls) OR x > 100 (min=20, max=30 → false)
        BlockMetaData block = blockWithIntStats(5, 5, 0L, 50L);
        FilterPredicate pred = FilterApi.or(FilterApi.eq(FilterApi.intColumn(COL), 5), FilterApi.gt(FilterApi.intColumn(COL), 100));
        assertTrue(TriviallyPassesChecker.check(pred, block));
    }

    public void testOrDoesNotTriviallyPassWhenNeitherSideTriviallyPasses() {
        BlockMetaData block = blockWithIntStats(0, 50, 0L, 100L);
        FilterPredicate pred = FilterApi.or(FilterApi.eq(FilterApi.intColumn(COL), 5), FilterApi.gt(FilterApi.intColumn(COL), 100));
        assertFalse(TriviallyPassesChecker.check(pred, block));
    }

    // ----- Not -----

    public void testNotTriviallyPassesWhenInnerProvablyEmpty() {
        // Stats: id ∈ [50, 60]. Inner predicate id == 5 cannot match any row → Not trivially passes.
        BlockMetaData block = blockWithIntStats(50, 60, 0L, 100L);
        FilterPredicate pred = FilterApi.not(FilterApi.eq(FilterApi.intColumn(COL), 5));
        assertTrue(TriviallyPassesChecker.check(pred, block));
    }

    public void testNotDoesNotTriviallyPassWhenInnerCanMatch() {
        BlockMetaData block = blockWithIntStats(0, 100, 0L, 100L);
        FilterPredicate pred = FilterApi.not(FilterApi.eq(FilterApi.intColumn(COL), 5));
        assertFalse(TriviallyPassesChecker.check(pred, block));
    }

    public void testNestedNotReturnsFalseGracefully() {
        // StatisticsFilter throws IllegalArgumentException on nested Not (asks for
        // LogicalInverseRewriter). The checker must degrade to false, not throw.
        BlockMetaData block = blockWithIntStats(50, 60, 0L, 100L);
        FilterPredicate inner = FilterApi.not(FilterApi.eq(FilterApi.intColumn(COL), 5));
        FilterPredicate nestedNot = FilterApi.not(inner);
        assertFalse(TriviallyPassesChecker.check(nestedNot, block));
    }

    public void testNotRequiresNullFreeColumnsForNonNullChecks() {
        // Negated value predicate with nulls present: inner is droppable, but NOT is unknown on nulls.
        BlockMetaData nullableBlock = blockWithIntStats(50, 60, 1L, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.not(FilterApi.eq(FilterApi.intColumn(COL), 5)), nullableBlock));

        BinaryStatistics nullableUrlStats = new BinaryStatistics();
        nullableUrlStats.setMinMax(Binary.fromString("zzz"), Binary.fromString("zzz"));
        nullableUrlStats.setNumNulls(1L);
        BlockMetaData nullableUrlBlock = blockWithStats(nullableUrlStats, 100L);
        FilterPredicate startsWith = FilterApi.and(
            FilterApi.gtEq(FilterApi.binaryColumn(COL), Binary.fromString("abc")),
            FilterApi.lt(FilterApi.binaryColumn(COL), Binary.fromString("abd"))
        );
        assertFalse(TriviallyPassesChecker.check(FilterApi.not(startsWith), nullableUrlBlock));

        // Pure null checks under Not remain valid when null counts prove them.
        assertTrue(
            TriviallyPassesChecker.check(FilterApi.not(FilterApi.eq(FilterApi.intColumn(COL), null)), blockWithIntStats(50, 60, 0L, 100L))
        );
        assertTrue(
            TriviallyPassesChecker.check(FilterApi.not(FilterApi.notEq(FilterApi.intColumn(COL), null)), blockWithAllNullIntStats(100L))
        );
    }

    public void testFloatingPointComparisonsAndTotalOrderSupport() {
        DoubleStatistics doubleStats = new DoubleStatistics();
        doubleStats.setMinMax(6.0d, 7.0d);
        doubleStats.setNumNulls(0L);
        PrimitiveType typeDefinedDouble = Types.required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.typeDefined())
            .named(COL);
        BlockMetaData typeOrderBlock = blockWithStats(doubleStats, 100L, typeDefinedDouble);
        Operators.DoubleColumn dCol = FilterApi.doubleColumn(COL);
        // TYPE_ORDER with explicit nan_count == 0 and non-NaN bounds keeps value comparisons.
        assertTrue(TriviallyPassesChecker.check(FilterApi.gt(dCol, 5.0d), typeOrderBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.gtEq(dCol, 6.0d), typeOrderBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.lt(dCol, 8.0d), typeOrderBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.ltEq(dCol, 7.0d), typeOrderBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(dCol, 5.0d), typeOrderBlock));
        assertFalse(TriviallyPassesChecker.check(FilterApi.in(dCol, Set.of(6.0d)), typeOrderBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.notIn(dCol, Set.of(5.0d)), typeOrderBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.not(FilterApi.lt(dCol, 5.0d)), typeOrderBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(dCol, null), typeOrderBlock));
        // Zero and NaN literals still decline under TYPE_ORDER.
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(dCol, 0.0d), typeOrderBlock));
        assertFalse(TriviallyPassesChecker.check(FilterApi.lt(dCol, Double.NaN), typeOrderBlock));

        DoubleStatistics singletonDoubleStats = new DoubleStatistics();
        singletonDoubleStats.setMinMax(6.0d, 6.0d);
        singletonDoubleStats.setNumNulls(0L);
        assertTrue(TriviallyPassesChecker.check(FilterApi.eq(dCol, 6.0d), blockWithStats(singletonDoubleStats, 100L, typeDefinedDouble)));
        assertTrue(
            TriviallyPassesChecker.check(FilterApi.in(dCol, Set.of(6.0d)), blockWithStats(singletonDoubleStats, 100L, typeDefinedDouble))
        );

        // Non-NaN infinite bounds with nan_count == 0 are allowed.
        DoubleStatistics infiniteBounds = new DoubleStatistics();
        infiniteBounds.setMinMax(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY);
        infiniteBounds.setNumNulls(0L);
        assertTrue(
            TriviallyPassesChecker.check(
                FilterApi.gtEq(dCol, Double.NEGATIVE_INFINITY),
                blockWithStats(infiniteBounds, 100L, typeDefinedDouble)
            )
        );

        // Absent or positive nan_count under TYPE_ORDER must decline value comparisons (while IS NOT NULL stays true).
        DoubleStatistics typeOrderPositiveNan = new DoubleStatistics();
        typeOrderPositiveNan.setMinMax(6.0d, 7.0d);
        typeOrderPositiveNan.setNumNulls(0L);
        typeOrderPositiveNan.incrementNanCount(1L);
        BlockMetaData typeOrderPositiveNanBlock = blockWithStats(typeOrderPositiveNan, 100L, typeDefinedDouble);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(dCol, 5.0d), typeOrderPositiveNanBlock));
        assertFalse(TriviallyPassesChecker.check(FilterApi.not(FilterApi.lt(dCol, 5.0d)), typeOrderPositiveNanBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(dCol, null), typeOrderPositiveNanBlock));

        DoubleStatistics typeOrderUnsetNan = new DoubleStatistics();
        typeOrderUnsetNan.setMinMax(6.0d, 7.0d);
        typeOrderUnsetNan.setNumNulls(0L);
        typeOrderUnsetNan.unsetNanCount();
        BlockMetaData typeOrderUnsetNanBlock = blockWithStats(typeOrderUnsetNan, 100L, typeDefinedDouble);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(dCol, 5.0d), typeOrderUnsetNanBlock));
        assertFalse(TriviallyPassesChecker.check(FilterApi.eq(dCol, 6.0d), typeOrderUnsetNanBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(dCol, null), typeOrderUnsetNanBlock));

        // IEEE_754_TOTAL_ORDER follows the exact same nan_count == 0 and non-NaN bounds rule.
        PrimitiveType totalOrderDouble = Types.required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.ieee754TotalOrder())
            .named(COL);
        BlockMetaData totalOrderFinite = blockWithStats(doubleStats, 100L, totalOrderDouble);
        assertTrue(TriviallyPassesChecker.check(FilterApi.gt(dCol, 5.0d), totalOrderFinite));
        assertTrue(TriviallyPassesChecker.check(FilterApi.ltEq(dCol, 7.0d), totalOrderFinite));
        assertTrue(TriviallyPassesChecker.check(FilterApi.not(FilterApi.lt(dCol, 5.0d)), totalOrderFinite));
        assertTrue(TriviallyPassesChecker.check(FilterApi.eq(dCol, 6.0d), blockWithStats(singletonDoubleStats, 100L, totalOrderDouble)));
        assertTrue(
            TriviallyPassesChecker.check(FilterApi.in(dCol, Set.of(6.0d)), blockWithStats(singletonDoubleStats, 100L, totalOrderDouble))
        );
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(dCol, 0.0d), totalOrderFinite));
        assertFalse(TriviallyPassesChecker.check(FilterApi.lt(dCol, Double.NaN), totalOrderFinite));

        DoubleStatistics positiveNanCount = new DoubleStatistics();
        positiveNanCount.setMinMax(6.0d, 7.0d);
        positiveNanCount.setNumNulls(0L);
        positiveNanCount.incrementNanCount(1L);
        BlockMetaData totalOrderWithNanCount = blockWithStats(positiveNanCount, 100L, totalOrderDouble);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(dCol, 5.0d), totalOrderWithNanCount));
        assertFalse(TriviallyPassesChecker.check(FilterApi.not(FilterApi.lt(dCol, 5.0d)), totalOrderWithNanCount));

        DoubleStatistics unsetNanCount = new DoubleStatistics();
        unsetNanCount.setMinMax(6.0d, 7.0d);
        unsetNanCount.setNumNulls(0L);
        unsetNanCount.unsetNanCount();
        BlockMetaData totalOrderUnsetNanCount = blockWithStats(unsetNanCount, 100L, totalOrderDouble);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(dCol, 5.0d), totalOrderUnsetNanCount));

        DoubleStatistics nanMaxStats = new DoubleStatistics();
        nanMaxStats.setMinMax(6.0d, Double.NaN);
        nanMaxStats.setNumNulls(0L);
        BlockMetaData totalOrderWithNan = blockWithStats(nanMaxStats, 100L, totalOrderDouble);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(dCol, 5.0d), totalOrderWithNan));
        assertFalse(TriviallyPassesChecker.check(FilterApi.not(FilterApi.lt(dCol, 5.0d)), totalOrderWithNan));

        FloatStatistics floatStats = new FloatStatistics();
        floatStats.setMinMax(6.0f, 6.0f);
        floatStats.setNumNulls(0L);
        PrimitiveType typeDefinedFloat = Types.required(PrimitiveType.PrimitiveTypeName.FLOAT)
            .columnOrder(ColumnOrder.typeDefined())
            .named(COL);
        BlockMetaData floatBlock = blockWithStats(floatStats, 100L, typeDefinedFloat);
        Operators.FloatColumn fCol = FilterApi.floatColumn(COL);
        assertTrue(TriviallyPassesChecker.check(FilterApi.gt(fCol, 5.0f), floatBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.eq(fCol, 6.0f), floatBlock));
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(fCol, null), floatBlock));

        FloatStatistics floatUnsetNan = new FloatStatistics();
        floatUnsetNan.setMinMax(6.0f, 6.0f);
        floatUnsetNan.setNumNulls(0L);
        floatUnsetNan.unsetNanCount();
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(fCol, 5.0f), blockWithStats(floatUnsetNan, 100L, typeDefinedFloat)));
    }

    public void testTemporalBoundsColumnsCheck() {
        long baseMicros = 1_704_067_200_000_000L;
        PrimitiveType tsType = Types.required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named(COL);
        Operators.LongColumn tsCol = FilterApi.longColumn(COL);
        Set<ColumnPath> temporalBounded = Set.of(ColumnPath.get(COL));

        LongStatistics inRangeStats = new LongStatistics();
        inRangeStats.setMinMax(baseMicros, baseMicros + 100L);
        inRangeStats.setNumNulls(0L);
        BlockMetaData inRangeBlock = blockWithStats(inRangeStats, 100L, tsType);
        assertTrue(TriviallyPassesChecker.check(FilterApi.gtEq(tsCol, baseMicros), inRangeBlock, temporalBounded));
        assertTrue(TriviallyPassesChecker.check(FilterApi.not(FilterApi.lt(tsCol, baseMicros)), inRangeBlock, temporalBounded));
        assertFalse(TriviallyPassesChecker.check(FilterApi.notEq(tsCol, null), inRangeBlock, temporalBounded));

        LongStatistics overflowMaxStats = new LongStatistics();
        overflowMaxStats.setMinMax(baseMicros, Long.MAX_VALUE);
        overflowMaxStats.setNumNulls(0L);
        BlockMetaData overflowBlock = blockWithStats(overflowMaxStats, 100L, tsType);
        assertFalse(TriviallyPassesChecker.check(FilterApi.gtEq(tsCol, baseMicros), overflowBlock, temporalBounded));
        assertFalse(TriviallyPassesChecker.check(FilterApi.not(FilterApi.lt(tsCol, baseMicros)), overflowBlock, temporalBounded));
    }

    // ----- Stats absent / missing column -----

    public void testReturnsFalseWhenStatsAreEmpty() {
        IntStatistics stats = new IntStatistics();
        // do not set min/max → empty
        BlockMetaData block = blockWithStats(stats, 100L);
        assertFalse(TriviallyPassesChecker.check(FilterApi.eq(FilterApi.intColumn(COL), 5), block));
    }

    public void testReturnsFalseWhenColumnMissingFromBlock() {
        BlockMetaData block = blockWithIntStats(5, 5, 0L, 100L);
        FilterPredicate predOnOtherCol = FilterApi.eq(FilterApi.intColumn("other"), 5);
        assertFalse(TriviallyPassesChecker.check(predOnOtherCol, block));
    }

    public void testNullsArguments() {
        BlockMetaData block = blockWithIntStats(5, 5, 0L, 100L);
        assertFalse(TriviallyPassesChecker.check(null, block));
        assertFalse(TriviallyPassesChecker.check(FilterApi.eq(FilterApi.intColumn(COL), 5), null));
    }

    // ----- Long type smoke test -----

    public void testLongComparisonTriviallyPasses() {
        LongStatistics stats = new LongStatistics();
        stats.setMinMax(100L, 200L);
        stats.setNumNulls(0L);
        PrimitiveType type = Types.required(PrimitiveType.PrimitiveTypeName.INT64).named(COL);
        ColumnChunkMetaData ccm = ColumnChunkMetaData.get(
            ColumnPath.get(COL),
            type,
            CompressionCodecName.UNCOMPRESSED,
            null,
            EnumSet.of(Encoding.PLAIN),
            stats,
            0L,
            0L,
            500L,
            0L,
            0L
        );
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(500L);
        block.addColumn(ccm);
        assertTrue(TriviallyPassesChecker.check(FilterApi.gtEq(FilterApi.longColumn(COL), 50L), block));
        assertFalse(TriviallyPassesChecker.check(FilterApi.gtEq(FilterApi.longColumn(COL), 150L), block));
    }

    // ----- floating point: min/max omit NaN -----

    public void testFloat16MayOmitNaN() {
        PrimitiveType float16 = Types.required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(2)
            .as(LogicalTypeAnnotation.float16Type())
            .named(COL);
        ColumnChunkMetaData chunk = ColumnChunkMetaData.get(
            ColumnPath.get(COL),
            float16,
            CompressionCodecName.UNCOMPRESSED,
            null,
            EnumSet.of(Encoding.PLAIN),
            Statistics.createStats(float16),
            0L,
            0L,
            1L,
            0L,
            0L
        );
        assertTrue(NonNullableMinMax.mayOmitNaN(chunk));
    }

    public void testFloat16ComparisonDoesNotTriviallyPassBecauseMinMaxOmitNaN() {
        PrimitiveType float16 = Types.required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
            .length(2)
            .as(LogicalTypeAnnotation.float16Type())
            .named(COL);
        Statistics<?> stats = Statistics.createStats(float16);
        stats.updateStats(Binary.fromConstantByteArray(new byte[] { 0x00, 0x45 }));
        stats.setNumNulls(0L);
        ColumnChunkMetaData chunk = ColumnChunkMetaData.get(
            ColumnPath.get(COL),
            float16,
            CompressionCodecName.UNCOMPRESSED,
            null,
            EnumSet.of(Encoding.PLAIN),
            stats,
            0L,
            0L,
            100L,
            0L,
            0L
        );
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(100L);
        block.addColumn(chunk);
        Binary below = Binary.fromConstantByteArray(new byte[] { 0x00, 0x3C });
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(FilterApi.binaryColumn(COL), below), block));
        assertFalse(
            TriviallyPassesChecker.check(
                FilterApi.eq(FilterApi.binaryColumn(COL), Binary.fromConstantByteArray(new byte[] { 0x00, 0x45 })),
                block
            )
        );
    }

    /** A real footer: parquet-mr omits NaN from min/max, which is why the checker must not trust them on floats. */
    public void testRealFooterOmitsNaNSoGreaterThanDoesNotTriviallyPass() throws IOException {
        Path file = createTempDir().resolve("nan.parquet");
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.DOUBLE).named(COL).named("nan_test");
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            writer.write(factory.newGroup().append(COL, 5.0));
            writer.write(factory.newGroup().append(COL, 9.0));
            writer.write(factory.newGroup().append(COL, Double.NaN));
        }
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new LocalInputFile(file),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            BlockMetaData block = reader.getFooter().getBlocks().getFirst();
            DoubleStatistics stats = (DoubleStatistics) block.getColumns().getFirst().getStatistics();
            assertEquals(5.0, stats.getMin(), 0.0);
            assertEquals(9.0, stats.getMax(), 0.0);
            assertFalse(TriviallyPassesChecker.check(FilterApi.gt(FilterApi.doubleColumn(COL), 4.0), block));
        }
    }

    // ----- helpers -----

    public void testNonNegativeLongColumnsCheck() {
        LongStatistics nonNegativeStats = new LongStatistics();
        nonNegativeStats.setMinMax(0L, 10L);
        nonNegativeStats.setNumNulls(0L);
        BlockMetaData nonNegativeBlock = blockWithStats(nonNegativeStats, 100L);

        LongStatistics negativeMinStats = new LongStatistics();
        negativeMinStats.setMinMax(-1L, 10L);
        negativeMinStats.setNumNulls(0L);
        BlockMetaData negativeMinBlock = blockWithStats(negativeMinStats, 100L);

        LongStatistics allNullStats = new LongStatistics();
        allNullStats.setNumNulls(100L);
        BlockMetaData allNullBlock = blockWithStats(allNullStats, 100L);

        Operators.LongColumn col = FilterApi.longColumn(COL);
        Set<ColumnPath> nonNegativeCols = Set.of(ColumnPath.get(COL));

        assertTrue(TriviallyPassesChecker.check(FilterApi.gtEq(col, 0L), nonNegativeBlock, Set.of(), nonNegativeCols));
        assertTrue(TriviallyPassesChecker.check(FilterApi.notEq(col, null), nonNegativeBlock, Set.of(), nonNegativeCols));
        assertTrue(TriviallyPassesChecker.check(FilterApi.not(FilterApi.eq(col, null)), nonNegativeBlock, Set.of(), nonNegativeCols));

        // Negative min must decline all value and IS NOT NULL checks when column requires non-negative values.
        assertFalse(TriviallyPassesChecker.check(FilterApi.gt(col, -2L), negativeMinBlock, Set.of(), nonNegativeCols));
        assertFalse(TriviallyPassesChecker.check(FilterApi.notEq(col, null), negativeMinBlock, Set.of(), nonNegativeCols));
        assertFalse(TriviallyPassesChecker.check(FilterApi.not(FilterApi.eq(col, null)), negativeMinBlock, Set.of(), nonNegativeCols));
        assertFalse(TriviallyPassesChecker.check(FilterApi.notEq(col, 11L), negativeMinBlock, Set.of(), nonNegativeCols));

        // All-null row group has no non-null values to coerce, so IS NULL stays trivially true.
        assertTrue(TriviallyPassesChecker.check(FilterApi.eq(col, null), allNullBlock, Set.of(), nonNegativeCols));
        assertTrue(TriviallyPassesChecker.check(FilterApi.not(FilterApi.notEq(col, null)), allNullBlock, Set.of(), nonNegativeCols));
    }

    private static BlockMetaData blockWithIntStats(int min, int max, long numNulls, long valueCount) {
        return blockWithIntStats(min, max, numNulls, valueCount, valueCount, null);
    }

    private static BlockMetaData blockWithIntStats(
        int min,
        int max,
        long numNulls,
        long valueCount,
        long rowCount,
        LogicalTypeAnnotation logicalType
    ) {
        IntStatistics stats = new IntStatistics();
        stats.setMinMax(min, max);
        stats.setNumNulls(numNulls);
        Types.PrimitiveBuilder<PrimitiveType> builder = Types.required(PrimitiveType.PrimitiveTypeName.INT32);
        if (logicalType != null) {
            builder = builder.as(logicalType);
        }
        ColumnChunkMetaData ccm = ColumnChunkMetaData.get(
            ColumnPath.get(COL),
            builder.named(COL),
            CompressionCodecName.UNCOMPRESSED,
            null,
            EnumSet.of(Encoding.PLAIN),
            stats,
            0L,
            0L,
            valueCount,
            0L,
            0L
        );
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(rowCount);
        block.addColumn(ccm);
        return block;
    }

    private static BlockMetaData blockWithLongStats(long min, long max, long numNulls, long valueCount, LogicalTypeAnnotation logicalType) {
        LongStatistics stats = new LongStatistics();
        stats.setMinMax(min, max);
        stats.setNumNulls(numNulls);
        Types.PrimitiveBuilder<PrimitiveType> builder = Types.required(PrimitiveType.PrimitiveTypeName.INT64);
        if (logicalType != null) {
            builder = builder.as(logicalType);
        }
        return blockWithStats(stats, valueCount, builder.named(COL));
    }

    private static BlockMetaData blockWithAllNullIntStats(long valueCount) {
        IntStatistics stats = new IntStatistics();
        // no setMinMax: column is all-null, no observed values
        stats.setNumNulls(valueCount);
        return blockWithStats(stats, valueCount);
    }

    private static BlockMetaData blockWithStats(Statistics<?> stats, long valueCount) {
        return blockWithStats(stats, valueCount, Types.required(stats.type().getPrimitiveTypeName()).named(COL));
    }

    private static BlockMetaData blockWithStats(Statistics<?> stats, long valueCount, PrimitiveType type) {
        ColumnChunkMetaData ccm = ColumnChunkMetaData.get(
            ColumnPath.get(COL),
            type,
            CompressionCodecName.UNCOMPRESSED,
            null,
            EnumSet.of(Encoding.PLAIN),
            stats,
            0L,
            0L,
            valueCount,
            0L,
            0L
        );
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(valueCount);
        block.addColumn(ccm);
        return block;
    }
}
