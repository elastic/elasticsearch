/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.DoubleStatistics;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.filter2.dictionarylevel.DictionaryFilter;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.LogicalInverseRewriter;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.util.StringUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import static org.hamcrest.Matchers.containsInAnyOrder;

/**
 * Column selection and dictionary probing. Drop decisions for the leaves that are still probed
 * are checked against parquet-mr's {@link DictionaryFilter}.
 */
public class DictionaryPruningTests extends ESTestCase {

    private static final EncodingStats PURE = new EncodingStats.Builder().addDictEncoding(Encoding.PLAIN)
        .addDataEncoding(Encoding.PLAIN_DICTIONARY)
        .build();
    private static final EncodingStats PLAIN_FALLBACK = new EncodingStats.Builder().addDictEncoding(Encoding.PLAIN)
        .addDataEncoding(Encoding.PLAIN_DICTIONARY)
        .addDataEncoding(Encoding.PLAIN)
        .build();

    public void testAndOfExactRangeEqAndInSkipsTheRange() {
        BlockMetaData block = block(longCol("bytes", 0L, 20_000_000L), intCol("action", 0, 2), intCol("interface_id", 1, 3));
        FilterPredicate pred = FilterApi.and(
            FilterApi.gtEq(FilterApi.longColumn("bytes"), 10_485_760L),
            FilterApi.and(FilterApi.eq(FilterApi.intColumn("action"), 1), FilterApi.in(FilterApi.intColumn("interface_id"), Set.of(1, 9)))
        );
        assertThat(DictionaryPruning.columns(pred, block), containsInAnyOrder("action", "interface_id"));
    }

    public void testOrOfMatchingRangeAndEqSkipsTheLevel() {
        // max is a stored value and it satisfies >= 10, so the range keeps the OR.
        BlockMetaData block = block(intCol("bytes", 0, 100), intCol("action", 0, 2));
        FilterPredicate pred = FilterApi.or(
            FilterApi.gtEq(FilterApi.intColumn("bytes"), 10),
            FilterApi.eq(FilterApi.intColumn("action"), 1)
        );
        assertTrue(DictionaryPruning.columns(pred, block).isEmpty());
    }

    public void testOrOfTwoEqualitiesProbesBoth() {
        BlockMetaData block = block(intCol("action", 0, 2), intCol("interface_id", 1, 3));
        FilterPredicate pred = FilterApi.or(
            FilterApi.eq(FilterApi.intColumn("action"), 1),
            FilterApi.eq(FilterApi.intColumn("interface_id"), 2)
        );
        assertThat(DictionaryPruning.columns(pred, block), containsInAnyOrder("action", "interface_id"));
    }

    public void testCoveringRangeAndNullEqSkipTheLevel() {
        BlockMetaData block = block(intCol("bytes", 0, 100));
        // min/max already sits inside the comparison, so the dictionary cannot drop it.
        assertTrue(DictionaryPruning.columns(FilterApi.gt(FilterApi.intColumn("bytes"), -1), block).isEmpty());
        assertTrue(DictionaryPruning.columns(FilterApi.eq(FilterApi.intColumn("bytes"), (Integer) null), block).isEmpty());
        assertTrue(
            DictionaryPruning.columns(
                FilterApi.and(FilterApi.gt(FilterApi.intColumn("bytes"), -1), FilterApi.lt(FilterApi.intColumn("bytes"), 200)),
                block
            ).isEmpty()
        );
    }

    public void testBinaryRangeProbesOverlapAndSkipsACoveringBound() {
        BinaryStatistics overlap = new BinaryStatistics();
        overlap.setMinMax(Binary.fromString("a"), Binary.fromString("z"));
        overlap.setNumNulls(0);
        BlockMetaData overlapBlock = block(chunk("name", PrimitiveType.PrimitiveTypeName.BINARY, overlap, PURE, 100L, 1L, 200L));
        assertEquals(
            Set.of("name"),
            DictionaryPruning.columns(FilterApi.gtEq(FilterApi.binaryColumn("name"), Binary.fromString("m")), overlapBlock)
        );

        BinaryStatistics cover = new BinaryStatistics();
        cover.setMinMax(Binary.fromString("m"), Binary.fromString("z"));
        cover.setNumNulls(0);
        BlockMetaData coverBlock = block(chunk("name", PrimitiveType.PrimitiveTypeName.BINARY, cover, PURE, 100L, 1L, 200L));
        assertTrue(DictionaryPruning.columns(FilterApi.gtEq(FilterApi.binaryColumn("name"), Binary.fromString("a")), coverBlock).isEmpty());
    }

    public void testAmbiguousRangeWithMissingStatsIsProbed() {
        IntStatistics stats = new IntStatistics();
        stats.setNumNulls(0);
        BlockMetaData block = block(chunk("bytes", PrimitiveType.PrimitiveTypeName.INT32, stats, PURE, 100L, 1L, 200L));
        assertEquals(Set.of("bytes"), DictionaryPruning.columns(FilterApi.gt(FilterApi.intColumn("bytes"), 10), block));
    }

    public void testPlainFallbackIsSkippedAndOversizedDictionaryIsProbed() throws IOException {
        BlockMetaData fallback = block(chunk("id", PrimitiveType.PrimitiveTypeName.INT32, intStats(0, 10), PLAIN_FALLBACK, 100L, 1L, 200L));
        assertTrue(DictionaryPruning.columns(FilterApi.eq(FilterApi.intColumn("id"), 5), fallback).isEmpty());

        long dictBytes = 128L * 1024;
        BlockMetaData huge = block(chunk("id", PrimitiveType.PrimitiveTypeName.INT32, intStats(0, 10), PURE, dictBytes, 1L, dictBytes));
        FilterPredicate eq = FilterApi.eq(FilterApi.intColumn("id"), 5);
        assertEquals(Set.of("id"), DictionaryPruning.columns(eq, huge));
        RecordingStore store = store(Map.of("id", () -> ints(0, 1)));
        assertTrue(DictionaryPruning.canDrop(eq, huge, store));
        assertEquals(List.of("id"), store.reads);
        assertEquals(Set.of("id"), DictionaryPruning.columns(FilterApi.in(FilterApi.intColumn("id"), Set.of(5)), huge));
    }

    public void testSmallDictionaryIsStillProbed() {
        BlockMetaData block = block(intCol("id", 0, 10));
        assertEquals(Set.of("id"), DictionaryPruning.columns(FilterApi.eq(FilterApi.intColumn("id"), 5), block));
    }

    public void testProbeMatchesDictionaryFilterOnEqualityAndSets() throws IOException {
        BlockMetaData block = block(intCol("id", 0, 10));
        FilterPredicate[] predicates = new FilterPredicate[] {
            FilterApi.eq(FilterApi.intColumn("id"), 2),
            FilterApi.eq(FilterApi.intColumn("id"), 9),
            FilterApi.in(FilterApi.intColumn("id"), hashSet(9, 8)),
            FilterApi.in(FilterApi.intColumn("id"), hashSet(2, 8)),
            FilterApi.notEq(FilterApi.intColumn("id"), 1),
            FilterApi.notIn(FilterApi.intColumn("id"), hashSet(1, 2, 3)),
            FilterApi.notIn(FilterApi.intColumn("id"), hashSet(1)),
            FilterApi.not(FilterApi.eq(FilterApi.intColumn("id"), 1)),
            FilterApi.not(FilterApi.eq(FilterApi.intColumn("id"), 9)) };
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", () -> ints(1, 2, 3));
        for (FilterPredicate predicate : predicates) {
            assertEquals(
                predicate.toString(),
                DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(predicate), block.getColumns(), store(pages)),
                DictionaryPruning.canDrop(predicate, block, store(pages))
            );
        }
    }

    public void testNotEqOnEmptyDictionaryDoesNotDrop() throws IOException {
        IntStatistics stats = new IntStatistics();
        stats.setNumNulls(0);
        BlockMetaData block = block(chunk("id", PrimitiveType.PrimitiveTypeName.INT32, stats, PURE, 100L, 1L, 200L));
        FilterPredicate predicate = FilterApi.notEq(FilterApi.intColumn("id"), 1);
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", () -> ints());
        assertFalse(DictionaryPruning.canDrop(predicate, block, store(pages)));
        assertFalse(DictionaryFilter.canDrop(predicate, block.getColumns(), store(pages)));
    }

    public void testInContainingNullOrNanDoesNotDrop() throws IOException {
        BlockMetaData ints = block(intCol("id", 0, 10));
        Set<Integer> withNull = new java.util.HashSet<>();
        withNull.add(1);
        withNull.add(null);
        FilterPredicate inNull = FilterApi.in(FilterApi.intColumn("id"), withNull);
        assertTrue(DictionaryPruning.columns(inNull, ints).isEmpty());
        assertFalse(DictionaryPruning.canDrop(inNull, ints, store(Map.of("id", () -> ints(1)))));

        BlockMetaData floats = block(floatCol("f", 0f, 1f));
        Set<Float> withNan = Set.of(Float.NaN, 1f);
        FilterPredicate inNan = FilterApi.in(FilterApi.floatColumn("f"), withNan);
        assertTrue(DictionaryPruning.columns(inNan, floats).isEmpty());
        assertFalse(DictionaryPruning.canDrop(inNan, floats, store(Map.of("f", () -> floats(1f)))));
    }

    public void testNotEqFloatSingletonWithNaNDoesNotDrop() throws IOException {
        org.apache.parquet.column.statistics.FloatStatistics stats = new org.apache.parquet.column.statistics.FloatStatistics();
        stats.setMinMax(1f, 1f);
        stats.setNumNulls(0);
        BlockMetaData block = block(chunk("f", PrimitiveType.PrimitiveTypeName.FLOAT, stats, PURE, 100L, 1L, 200L));
        FilterPredicate pred = FilterApi.notEq(FilterApi.floatColumn("f"), 1f);
        assertEquals(Set.of("f"), DictionaryPruning.columns(pred, block));
        Map<String, Supplier<DictionaryPage>> pages = Map.of("f", () -> floats(1f, Float.NaN));
        assertFalse(DictionaryPruning.canDrop(pred, block, store(pages)));
        assertFalse(DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(pred), block.getColumns(), store(pages)));
    }

    public void testSignedZeroMatchesHashSetEquality() throws IOException {
        // No min/max: statistics must not decide +0 versus -0. num nulls is 0 so NotEq can probe.
        org.apache.parquet.column.statistics.FloatStatistics stats = new org.apache.parquet.column.statistics.FloatStatistics();
        stats.setNumNulls(0);
        BlockMetaData block = block(chunk("f", PrimitiveType.PrimitiveTypeName.FLOAT, stats, PURE, 100L, 1L, 200L));
        Map<String, Supplier<DictionaryPage>> negativeZero = Map.of("f", () -> floats(-0.0f));
        FilterPredicate eqPos = FilterApi.eq(FilterApi.floatColumn("f"), +0.0f);
        FilterPredicate eqNeg = FilterApi.eq(FilterApi.floatColumn("f"), -0.0f);
        FilterPredicate notEqPos = FilterApi.notEq(FilterApi.floatColumn("f"), +0.0f);
        for (FilterPredicate predicate : List.of(eqPos, eqNeg, notEqPos)) {
            assertEquals(
                predicate.toString(),
                DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(predicate), block.getColumns(), store(negativeZero)),
                DictionaryPruning.canDrop(predicate, block, store(negativeZero))
            );
        }
        assertTrue("Eq(+0) is absent from a dictionary of -0", DictionaryPruning.canDrop(eqPos, block, store(negativeZero)));
        assertFalse(DictionaryPruning.canDrop(notEqPos, block, store(negativeZero)));
    }

    public void testProbeDoesNotReadAnEqualityHiddenByAnUnprunableOr() throws IOException {
        // b has a plain page, so its range cannot be proved and the OR must not GET a.
        BlockMetaData block = block(
            intCol("a", 0, 10),
            chunk("b", PrimitiveType.PrimitiveTypeName.INT32, intStats(0, 100), PLAIN_FALLBACK, 100L, 1L, 200L),
            intCol("c", 0, 10)
        );
        FilterPredicate pred = FilterApi.and(
            FilterApi.or(FilterApi.eq(FilterApi.intColumn("a"), 1), FilterApi.gt(FilterApi.intColumn("b"), 10)),
            FilterApi.eq(FilterApi.intColumn("c"), 9)
        );
        assertEquals(Set.of("c"), DictionaryPruning.columns(pred, block));
        RecordingStore absent = store(Map.of("a", () -> ints(0, 2), "b", () -> ints(0, 100), "c", () -> ints(0, 1)));
        assertTrue(DictionaryPruning.canDrop(pred, block, absent));
        assertEquals(List.of("c"), absent.reads);

        RecordingStore present = store(Map.of("a", () -> ints(0, 2), "b", () -> ints(0, 100), "c", () -> ints(9)));
        assertFalse(DictionaryPruning.canDrop(pred, block, present));
        assertEquals(List.of("c"), present.reads);
    }

    public void testNegatedUdpKeepsGroupsThatMayContainNulls() throws IOException {
        FilterPredicate pred = FilterApi.not(FilterApi.userDefined(FilterApi.intColumn("id"), RejectNullAcceptValuesUdp.class));
        IntStatistics withNulls = new IntStatistics();
        withNulls.setMinMax(1, 1);
        withNulls.setNumNulls(3);
        BlockMetaData nulls = block(chunk("id", PrimitiveType.PrimitiveTypeName.INT32, withNulls, PURE, 100L, 1L, 200L));
        assertTrue(DictionaryPruning.columns(pred, nulls).isEmpty());
        RecordingStore nullReads = store(Map.of("id", () -> ints(1)));
        assertFalse(DictionaryPruning.canDrop(pred, nulls, nullReads));
        assertEquals(List.of(), nullReads.reads);
        assertTrue(
            "parquet-mr drops the null rows that match NOT(udp)",
            DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(pred), nulls.getColumns(), store(Map.of("id", () -> ints(1))))
        );

        BlockMetaData noNulls = block(intCol("id", 1, 1));
        assertEquals(Set.of("id"), DictionaryPruning.columns(pred, noNulls));
        assertTrue(DictionaryPruning.canDrop(pred, noNulls, store(Map.of("id", () -> ints(1)))));
        assertTrue(
            DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(pred), noNulls.getColumns(), store(Map.of("id", () -> ints(1))))
        );
    }

    public void testExactRangeIsNotReadAndACoveringRangeIsNot() throws IOException {
        BlockMetaData block = block(intCol("bytes", 0, 100), intCol("action", 0, 100));
        FilterPredicate ambiguous = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("bytes"), 10),
            FilterApi.eq(FilterApi.intColumn("action"), 9)
        );
        RecordingStore probed = store(Map.of("bytes", () -> ints(0, 100), "action", () -> ints(0, 1)));
        // bytes max is stored and satisfies >= 10, so only the equality can drop the group.
        assertEquals(Set.of("action"), DictionaryPruning.columns(ambiguous, block));
        assertTrue(DictionaryPruning.canDrop(ambiguous, block, probed));
        assertEquals(List.of("action"), probed.reads);

        FilterPredicate covering = FilterApi.and(
            FilterApi.gtEq(FilterApi.intColumn("bytes"), -1),
            FilterApi.eq(FilterApi.intColumn("action"), 9)
        );
        RecordingStore skipped = store(Map.of("bytes", () -> ints(0, 100), "action", () -> ints(0, 1)));
        assertEquals(Set.of("action"), DictionaryPruning.columns(covering, block));
        assertTrue(DictionaryPruning.canDrop(covering, block, skipped));
        assertEquals(List.of("action"), skipped.reads);
    }

    public void testMissingStatsRangeDropsWhenNoDictionaryValueMatches() throws IOException {
        IntStatistics stats = new IntStatistics();
        stats.setNumNulls(0);
        BlockMetaData block = block(chunk("bytes", PrimitiveType.PrimitiveTypeName.INT32, stats, PURE, 100L, 1L, 200L));
        FilterPredicate pred = FilterApi.gt(FilterApi.intColumn("bytes"), 10);
        RecordingStore store = store(Map.of("bytes", () -> ints(0, 1)));
        assertTrue(DictionaryPruning.canDrop(pred, block, store));
        assertEquals(
            DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(pred), block.getColumns(), store(Map.of("bytes", () -> ints(0, 1)))),
            true
        );
        assertEquals(List.of("bytes"), store.reads);
    }

    public void testOrOfNotEqWithUnsetNullCountDoesNotDrop() throws IOException {
        IntStatistics actionStats = new IntStatistics();
        actionStats.setMinMax(1, 1);
        actionStats.setNumNulls(-1);
        BlockMetaData block = block(
            chunk("action", PrimitiveType.PrimitiveTypeName.INT32, actionStats, PURE, 100L, 1L, 200L),
            intCol("id", 0, 10)
        );
        FilterPredicate pred = FilterApi.or(FilterApi.notEq(FilterApi.intColumn("action"), 1), FilterApi.eq(FilterApi.intColumn("id"), 9));
        Map<String, Supplier<DictionaryPage>> pages = Map.of("action", () -> ints(1), "id", () -> ints(1, 2, 3));
        assertFalse(DictionaryPruning.canDrop(pred, block, store(pages)));
        assertFalse(DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(pred), block.getColumns(), store(pages)));
    }

    public void testOrOfPlainPageStatsMissDoesNotDrop() throws IOException {
        BlockMetaData block = block(
            chunk("bytes", PrimitiveType.PrimitiveTypeName.INT32, intStats(0, 5), PLAIN_FALLBACK, 100L, 1L, 200L),
            intCol("id", 0, 10)
        );
        FilterPredicate pred = FilterApi.or(FilterApi.eq(FilterApi.intColumn("bytes"), 100), FilterApi.eq(FilterApi.intColumn("id"), 9));
        Map<String, Supplier<DictionaryPage>> pages = Map.of("bytes", () -> ints(0, 5), "id", () -> ints(1, 2, 3));
        assertFalse(DictionaryPruning.canDrop(pred, block, store(pages)));
        assertFalse(DictionaryFilter.canDrop(pred, block.getColumns(), store(pages)));

        FilterPredicate range = FilterApi.or(FilterApi.gtEq(FilterApi.intColumn("bytes"), 100), FilterApi.eq(FilterApi.intColumn("id"), 9));
        assertFalse(DictionaryPruning.canDrop(range, block, store(pages)));
        assertFalse(DictionaryFilter.canDrop(range, block.getColumns(), store(pages)));
    }

    public void testBooleanAndInt96AreNotDropped() throws IOException {
        org.apache.parquet.column.statistics.BooleanStatistics flags = new org.apache.parquet.column.statistics.BooleanStatistics();
        flags.setMinMax(false, true);
        flags.setNumNulls(0);
        BlockMetaData bools = block(chunk("flag", PrimitiveType.PrimitiveTypeName.BOOLEAN, flags, PURE, 100L, 1L, 200L));
        FilterPredicate eq = FilterApi.eq(FilterApi.booleanColumn("flag"), true);
        assertTrue(DictionaryPruning.columns(eq, bools).isEmpty());
        RecordingStore reads = store(Map.of("flag", () -> page(new byte[] { 1 }, 1)));
        assertFalse(DictionaryPruning.canDrop(eq, bools, reads));
        assertEquals(List.of(), reads.reads);
        assertFalse(DictionaryFilter.canDrop(eq, bools.getColumns(), store(Map.of("flag", () -> page(new byte[] { 1 }, 1)))));

        BlockMetaData timestamps = block(chunk("ts", PrimitiveType.PrimitiveTypeName.INT96, intStats(0, 1), PURE, 100L, 1L, 200L));
        FilterPredicate eq96 = FilterApi.eq(
            FilterApi.binaryColumn("ts"),
            org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[12])
        );
        assertTrue(DictionaryPruning.columns(eq96, timestamps).isEmpty());
        assertFalse(DictionaryPruning.canDrop(eq96, timestamps, store(Map.of("ts", () -> page(new byte[12], 1)))));
        assertFalse(DictionaryFilter.canDrop(eq96, timestamps.getColumns(), store(Map.of("ts", () -> page(new byte[12], 1)))));
    }

    public void testOrOfUserDefinedThatKeepsNullsDoesNotDrop() throws IOException {
        BlockMetaData block = block(intCol("action", 1, 1), intCol("id", 0, 10));
        FilterPredicate pred = FilterApi.or(
            FilterApi.userDefined(FilterApi.intColumn("action"), KeepNullUdp.class),
            FilterApi.eq(FilterApi.intColumn("id"), 9)
        );
        Map<String, Supplier<DictionaryPage>> pages = Map.of("action", () -> ints(1), "id", () -> ints(1, 2, 3));
        assertFalse(DictionaryPruning.canDrop(pred, block, store(pages)));
        assertFalse(DictionaryFilter.canDrop(pred, block.getColumns(), store(pages)));
    }

    public void testOrDoesNotDropWhenOneSideMisses() throws IOException {
        BlockMetaData block = block(intCol("action", 0, 2), intCol("interface_id", 1, 3));
        FilterPredicate pred = FilterApi.or(
            FilterApi.eq(FilterApi.intColumn("action"), 9),
            FilterApi.eq(FilterApi.intColumn("interface_id"), 1)
        );
        RecordingStore store = store(Map.of("action", () -> ints(0, 1), "interface_id", () -> ints(1, 2)));
        assertFalse(DictionaryPruning.canDrop(pred, block, store));
        assertEquals(
            DictionaryFilter.canDrop(pred, block.getColumns(), store(Map.of("action", () -> ints(0, 1), "interface_id", () -> ints(1, 2)))),
            false
        );
    }

    public void testDirectLongProbeMatchesDictionaryFilter() {
        // 15 sits inside min/max, so only the dictionary can drop the group.
        BlockMetaData block = block(longCol("id", 0L, 100L));
        DictionaryPage values = longs(10L, 20L, 30L);
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", () -> values);
        FilterPredicate first = FilterApi.eq(FilterApi.longColumn("id"), 10L);
        FilterPredicate last = FilterApi.eq(FilterApi.longColumn("id"), 30L);
        FilterPredicate miss = FilterApi.eq(FilterApi.longColumn("id"), 15L);
        for (FilterPredicate predicate : List.of(first, last, miss)) {
            assertEquals(
                predicate.toString(),
                DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(predicate), block.getColumns(), store(pages)),
                dropScanning(predicate, block, store(pages), "id")
            );
        }
        assertFalse(dropScanning(first, block, store(pages), "id"));
        assertFalse(dropScanning(last, block, store(pages), "id"));
        RecordingStore missed = store(pages);
        assertTrue(dropScanning(miss, block, missed, "id"));
        assertEquals(List.of("id"), missed.reads);

        ByteBuffer trailing = ByteBuffer.allocate(Long.BYTES * 2).order(ByteOrder.LITTLE_ENDIAN);
        trailing.putLong(1L);
        trailing.putLong(15L);
        DictionaryPage oneEntry = page(trailing.array(), 1);
        FilterPredicate hidden = FilterApi.eq(FilterApi.longColumn("id"), 15L);
        assertEquals(
            DictionaryFilter.canDrop(hidden, block.getColumns(), store(Map.of("id", () -> oneEntry))),
            dropScanning(hidden, block, store(Map.of("id", () -> oneEntry)), "id")
        );

        DictionaryPage plainDictionary = page(longBytes(10L, 30L), 2, Encoding.PLAIN_DICTIONARY);
        FilterPredicate legacy = FilterApi.eq(FilterApi.longColumn("id"), 30L);
        assertFalse(dropScanning(legacy, block, store(Map.of("id", () -> plainDictionary)), "id"));

        // HashSet, not Set.of: parquet-mr calls contains(null), and Set.of throws on that.
        FilterPredicate inHit = FilterApi.in(FilterApi.longColumn("id"), hashSet(7L, 8L, 30L));
        FilterPredicate inMiss = FilterApi.in(FilterApi.longColumn("id"), hashSet(7L, 8L, 9L));
        assertFalse(dropScanning(inHit, block, store(pages), "id"));
        assertTrue(dropScanning(inMiss, block, store(pages), "id"));
        assertEquals(DictionaryFilter.canDrop(inHit, block.getColumns(), store(pages)), dropScanning(inHit, block, store(pages), "id"));
        assertEquals(DictionaryFilter.canDrop(inMiss, block.getColumns(), store(pages)), dropScanning(inMiss, block, store(pages), "id"));
    }

    public void testAndOfEqualitiesDoesNotReadPastTheFirstMiss() {
        BlockMetaData block = block(longCol("a", 0L, 100L), longCol("b", 0L, 100L));
        FilterPredicate pred = FilterApi.and(FilterApi.eq(FilterApi.longColumn("a"), 9L), FilterApi.eq(FilterApi.longColumn("b"), 9L));
        RecordingStore store = store(Map.of("a", () -> longs(1L, 2L), "b", () -> longs(9L)));
        Map<String, Integer> scans = new HashMap<>();
        DictionaryPruning.directScansForTests.set(scans);
        try {
            assertTrue(DictionaryPruning.canDrop(pred, block, store));
        } finally {
            DictionaryPruning.directScansForTests.remove();
        }
        assertEquals(List.of("a"), store.reads);
        assertEquals(Map.of("a", 1), scans);
    }

    public void testScannedLeavesFoldBeforeTheLeftoverPass() {
        // bytes has no min/max, so both ranges are left for DictionaryFilter. They come first, yet id is scanned first.
        IntStatistics stats = new IntStatistics();
        stats.setNumNulls(0);
        BlockMetaData block = block(
            chunk("bytes", PrimitiveType.PrimitiveTypeName.INT32, stats, PURE, 100L, 1L, 200L),
            longCol("id", 0L, 100L)
        );
        FilterPredicate pred = FilterApi.and(
            FilterApi.or(FilterApi.gt(FilterApi.intColumn("bytes"), 10), FilterApi.lt(FilterApi.intColumn("bytes"), 0)),
            FilterApi.eq(FilterApi.longColumn("id"), 9L)
        );
        Map<String, Supplier<DictionaryPage>> hit = Map.of("bytes", () -> ints(0, 1), "id", () -> longs(9L));
        RecordingStore folded = store(hit);
        assertTrue(DictionaryFilter.canDrop(pred, block.getColumns(), store(hit)));
        assertTrue(dropScanning(pred, block, folded, "id"));
        assertEquals(List.of("id", "bytes", "bytes"), folded.reads);

        RecordingStore missed = store(Map.of("bytes", () -> ints(0, 1), "id", () -> longs(1L)));
        assertTrue(dropScanning(pred, block, missed, "id"));
        assertEquals(List.of("id"), missed.reads);
    }

    public void testDoubleSignedZeroProbesBits() {
        // No min/max. Double.compare treats +0 and -0 as equal, so a range of -0 would skip the read.
        DoubleStatistics stats = new DoubleStatistics();
        stats.setNumNulls(0);
        BlockMetaData block = block(chunk("d", PrimitiveType.PrimitiveTypeName.DOUBLE, stats, PURE, 100L, 1L, 200L));
        Map<String, Supplier<DictionaryPage>> negativeZero = Map.of("d", () -> doubles(-0.0d));
        FilterPredicate eqPos = FilterApi.eq(FilterApi.doubleColumn("d"), +0.0d);
        FilterPredicate eqNeg = FilterApi.eq(FilterApi.doubleColumn("d"), -0.0d);
        for (FilterPredicate predicate : List.of(eqPos, eqNeg)) {
            assertEquals(
                predicate.toString(),
                DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(predicate), block.getColumns(), store(negativeZero)),
                dropScanning(predicate, block, store(negativeZero), "d")
            );
        }
        assertTrue(dropScanning(eqPos, block, store(negativeZero), "d"));
        assertFalse(dropScanning(eqNeg, block, store(negativeZero), "d"));
    }

    public void testInAboveDirectLimitUsesDictionaryFilter() {
        BlockMetaData block = block(intCol("id", 0, 100));
        Set<Integer> many = new java.util.HashSet<>();
        for (int i = 0; i < DictionaryPruning.DIRECT_IN_LIMIT + 1; i++) {
            many.add(i);
        }
        FilterPredicate in = FilterApi.in(FilterApi.intColumn("id"), many);
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", () -> ints(1));
        Map<String, Integer> scans = new HashMap<>();
        DictionaryPruning.directScansForTests.set(scans);
        try {
            assertEquals(
                DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(in), block.getColumns(), store(pages)),
                DictionaryPruning.canDrop(in, block, store(pages))
            );
        } finally {
            DictionaryPruning.directScansForTests.remove();
        }
        assertTrue(scans.isEmpty());
    }

    public void testNullDictionaryPageDoesNotDropAndAMissingColumnDoes() {
        BlockMetaData present = block(longCol("id", 0L, 100L));
        FilterPredicate eq = FilterApi.eq(FilterApi.longColumn("id"), 9L);
        RecordingStore unread = store(Map.of("id", () -> null));
        Map<String, Integer> scans = new HashMap<>();
        DictionaryPruning.directScansForTests.set(scans);
        try {
            assertFalse(DictionaryPruning.canDrop(eq, present, unread));
            assertFalse(DictionaryFilter.canDrop(eq, present.getColumns(), store(Map.of("id", () -> null))));
        } finally {
            DictionaryPruning.directScansForTests.remove();
        }
        assertEquals(List.of("id"), unread.reads);
        assertTrue(scans.isEmpty());

        BlockMetaData missing = block(longCol("other", 0L, 100L));
        RecordingStore noRead = store(Map.of());
        assertTrue(DictionaryPruning.canDrop(eq, missing, noRead));
        assertEquals(List.of(), noRead.reads);
    }

    public void testShortDictionaryPageFailsLikeDictionaryFilter() {
        BlockMetaData block = block(longCol("id", 0L, 100L));
        DictionaryPage shortPage = page(new byte[Integer.BYTES], 1);
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", () -> shortPage);
        FilterPredicate eq = FilterApi.eq(FilterApi.longColumn("id"), 1L);
        expectThrows(ParquetDecodingException.class, () -> DictionaryPruning.canDrop(eq, block, store(pages)));
        expectThrows(
            ParquetDecodingException.class,
            () -> DictionaryFilter.canDrop(LogicalInverseRewriter.rewrite(eq), block.getColumns(), store(pages))
        );
    }

    public void testNonPlainDictionaryEncodingFailsLikeDictionaryFilter() {
        BlockMetaData block = block(longCol("id", 0L, 100L));
        byte[] literal = longBytes(9L);
        DictionaryPage encoded = page(literal, 1, Encoding.RLE);
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", () -> encoded);
        FilterPredicate eq = FilterApi.eq(FilterApi.longColumn("id"), 9L);
        expectThrows(UnsupportedOperationException.class, () -> DictionaryPruning.canDrop(eq, block, store(pages)));
        expectThrows(UnsupportedOperationException.class, () -> DictionaryFilter.canDrop(eq, block.getColumns(), store(pages)));
    }

    public void testDictionaryByteReadFailureDoesNotDrop() {
        BlockMetaData block = block(longCol("id", 0L, 100L));
        FilterPredicate eq = FilterApi.eq(FilterApi.longColumn("id"), 9L);
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", DictionaryPruningTests::failingLongPage);
        assertFalse(DictionaryPruning.canDrop(eq, block, store(pages)));
        assertFalse(DictionaryFilter.canDrop(eq, block.getColumns(), store(pages)));
    }

    private static DictionaryPage failingLongPage() {
        InputStream failing = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("dictionary bytes");
            }
        };
        return new DictionaryPage(BytesInput.from(failing, Long.BYTES), Long.BYTES, 1, Encoding.PLAIN);
    }

    /** {@code true} when the group is dropped. Asserts the plain scan ran once for {@code column}. */
    private static boolean dropScanning(FilterPredicate predicate, BlockMetaData block, DictionaryPageReadStore store, String column) {
        Map<String, Integer> scans = new HashMap<>();
        DictionaryPruning.directScansForTests.set(scans);
        try {
            boolean drop = DictionaryPruning.canDrop(predicate, block, store);
            assertEquals(predicate.toString(), Map.of(column, 1), scans);
            return drop;
        } finally {
            DictionaryPruning.directScansForTests.remove();
        }
    }

    /**
     * A non-contiguous {@code IN} that covers every dictionary entry matches every row, which statistics alone cannot
     * prove. One entry outside the set, a null, a plain fallback page or a page not fetched for pruning undoes it.
     */
    public void testAllMatchWhenTheDictionaryIsCovered() throws IOException {
        FilterPredicate in = FilterApi.in(FilterApi.intColumn("id"), hashSet(1, 5, 9, 42));
        BlockMetaData block = block(intCol("id", 1, 9));
        assertFalse("statistics cannot prove it", TriviallyPassesChecker.check(in, block));
        assertTrue(allMatch(in, block, Set.of("id"), store(Map.of("id", () -> ints(1, 5, 9)))));
        assertFalse(allMatch(in, block, Set.of("id"), store(Map.of("id", () -> ints(1, 5, 7, 9)))));

        IntStatistics withNulls = intStats(1, 9);
        withNulls.setNumNulls(3);
        BlockMetaData nullable = block(chunk("id", PrimitiveType.PrimitiveTypeName.INT32, withNulls, PURE, 100L, 1L, 200L));
        assertFalse(allMatch(in, nullable, Set.of("id"), store(Map.of("id", () -> ints(1, 5, 9)))));
        // DictionaryFilter ignores nulls when it drops the negated Eq, so only the null guard stops this one.
        FilterPredicate notThree = FilterApi.notEq(FilterApi.intColumn("id"), 3);
        assertTrue(allMatch(notThree, block, Set.of("id"), store(Map.of("id", () -> ints(1, 5, 9)))));
        assertFalse(allMatch(notThree, nullable, Set.of("id"), store(Map.of("id", () -> ints(1, 5, 9)))));

        BlockMetaData fallback = block(chunk("id", PrimitiveType.PrimitiveTypeName.INT32, intStats(1, 9), PLAIN_FALLBACK, 100L, 1L, 200L));
        assertFalse(allMatch(in, fallback, Set.of("id"), store(Map.of("id", () -> ints(1, 5, 9)))));

        RecordingStore unfetched = store(Map.of("id", () -> ints(1, 5, 9)));
        assertFalse(allMatch(in, block, Set.of(), unfetched));
        assertEquals("a page not fetched for pruning is not read", List.of(), unfetched.reads);
    }

    /** A conjunct statistics prove needs no dictionary; an absent column, floating point or a guarded column never proves. */
    public void testAllMatchMixesStatisticsAndDictionaryProofs() throws IOException {
        FilterPredicate in = FilterApi.in(FilterApi.intColumn("id"), hashSet(1, 5, 9, 42));
        BlockMetaData block = block(intCol("id", 1, 9), intCol("x", 10, 20));
        Map<String, Supplier<DictionaryPage>> pages = Map.of("id", () -> ints(1, 5, 9));
        FilterPredicate withStatsConjunct = FilterApi.and(in, FilterApi.gt(FilterApi.intColumn("x"), 5));
        assertTrue(allMatch(withStatsConjunct, block, Set.of("id"), store(pages)));
        FilterPredicate withUndecidedConjunct = FilterApi.and(in, FilterApi.gt(FilterApi.intColumn("x"), 15));
        assertFalse(allMatch(withUndecidedConjunct, block, Set.of("id"), store(pages)));

        // DictionaryFilter answers "cannot match" for an absent column, which would make this NotEq all-match.
        assertFalse(allMatch(FilterApi.notEq(FilterApi.intColumn("absent"), 3), block, Set.of("absent"), store(pages)));

        BlockMetaData floats = block(floatCol("f", 0f, 1f));
        FilterPredicate notZero = FilterApi.notEq(FilterApi.floatColumn("f"), 0f);
        assertFalse(allMatch(notZero, floats, Set.of("f"), store(Map.of("f", () -> floats(-0f, 1f)))));

        DictionaryPruning.DictionaryAllMatch guarded = new DictionaryPruning.DictionaryAllMatch(
            new boolean[1],
            Set.of(ColumnPath.get("id")),
            Set.of()
        );
        assertFalse(DictionaryPruning.allMatch(in, block, Set.of("id"), guarded, store(pages)));

        DictionaryPruning.allMatchDisabledForTests.set(true);
        try {
            assertFalse(allMatch(in, block, Set.of("id"), store(pages)));
        } finally {
            DictionaryPruning.allMatchDisabledForTests.remove();
        }
    }

    /**
     * Strings, where statistics never prove a multi-value {@code IN} and truncated bounds leave a prefix range
     * undecided: the shapes {@code k IN ("a", "c", "e", "z")}, {@code k == "a"} and {@code STARTS_WITH(k, "ab")}.
     */
    public void testAllMatchOnStringDictionaries() throws IOException {
        BinaryStatistics noBounds = new BinaryStatistics();
        noBounds.setNumNulls(0);
        BlockMetaData block = block(chunk("k", PrimitiveType.PrimitiveTypeName.BINARY, noBounds, PURE, 100L, 1L, 200L));
        Operators.BinaryColumn k = FilterApi.binaryColumn("k");
        FilterPredicate in = FilterApi.in(
            k,
            // A mutable set: DictionaryFilter asks it about null.
            new HashSet<>(List.of(Binary.fromString("a"), Binary.fromString("c"), Binary.fromString("e"), Binary.fromString("z")))
        );
        assertTrue(allMatch(in, block, Set.of("k"), store(Map.of("k", () -> strings("a", "c", "e")))));
        assertFalse(allMatch(in, block, Set.of("k"), store(Map.of("k", () -> strings("a", "b", "e")))));

        FilterPredicate eq = FilterApi.eq(k, Binary.fromString("a"));
        assertTrue(allMatch(eq, block, Set.of("k"), store(Map.of("k", () -> strings("a")))));
        assertFalse(allMatch(eq, block, Set.of("k"), store(Map.of("k", () -> strings("a", "b")))));

        FilterPredicate prefix = FilterApi.and(FilterApi.gtEq(k, Binary.fromString("ab")), FilterApi.lt(k, Binary.fromString("ac")));
        assertTrue(allMatch(prefix, block, Set.of("k"), store(Map.of("k", () -> strings("aba", "abz")))));
        assertFalse(allMatch(prefix, block, Set.of("k"), store(Map.of("k", () -> strings("aba", "acz")))));
    }

    private static boolean allMatch(FilterPredicate predicate, BlockMetaData block, Set<String> fetched, DictionaryPageReadStore store) {
        DictionaryPruning.DictionaryAllMatch sink = new DictionaryPruning.DictionaryAllMatch(new boolean[1], Set.of(), Set.of());
        return DictionaryPruning.allMatch(predicate, block, fetched, sink, store);
    }

    private static BlockMetaData block(ColumnChunkMetaData... columns) {
        BlockMetaData block = new BlockMetaData();
        block.setRowCount(100);
        for (ColumnChunkMetaData column : columns) {
            block.addColumn(column);
        }
        return block;
    }

    private static ColumnChunkMetaData intCol(String name, int min, int max) {
        return chunk(name, PrimitiveType.PrimitiveTypeName.INT32, intStats(min, max), PURE, 100L, 1L, 200L);
    }

    private static ColumnChunkMetaData longCol(String name, long min, long max) {
        LongStatistics stats = new LongStatistics();
        stats.setMinMax(min, max);
        stats.setNumNulls(0);
        return chunk(name, PrimitiveType.PrimitiveTypeName.INT64, stats, PURE, 100L, 1L, 200L);
    }

    private static ColumnChunkMetaData floatCol(String name, float min, float max) {
        org.apache.parquet.column.statistics.FloatStatistics stats = new org.apache.parquet.column.statistics.FloatStatistics();
        stats.setMinMax(min, max);
        stats.setNumNulls(0);
        return chunk(name, PrimitiveType.PrimitiveTypeName.FLOAT, stats, PURE, 100L, 1L, 200L);
    }

    private static IntStatistics intStats(int min, int max) {
        IntStatistics stats = new IntStatistics();
        stats.setMinMax(min, max);
        stats.setNumNulls(0);
        return stats;
    }

    private static ColumnChunkMetaData chunk(
        String name,
        PrimitiveType.PrimitiveTypeName typeName,
        org.apache.parquet.column.statistics.Statistics<?> stats,
        EncodingStats encodingStats,
        long firstDataPage,
        long dictionaryOffset,
        long totalSize
    ) {
        PrimitiveType type = Types.required(typeName).named(name);
        return ColumnChunkMetaData.get(
            ColumnPath.get(name),
            type,
            CompressionCodecName.UNCOMPRESSED,
            encodingStats,
            EnumSet.of(Encoding.PLAIN, Encoding.PLAIN_DICTIONARY),
            stats,
            firstDataPage,
            dictionaryOffset,
            100L,
            totalSize,
            totalSize
        );
    }

    private static Set<Integer> hashSet(int... values) {
        Set<Integer> set = new java.util.HashSet<>();
        for (int value : values) {
            set.add(value);
        }
        return set;
    }

    private static Set<Long> hashSet(long... values) {
        Set<Long> set = new java.util.HashSet<>();
        for (long value : values) {
            set.add(value);
        }
        return set;
    }

    private static DictionaryPage longs(long... values) {
        return page(longBytes(values), values.length);
    }

    private static byte[] longBytes(long... values) {
        ByteBuffer buf = ByteBuffer.allocate(values.length * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (long value : values) {
            buf.putLong(value);
        }
        return buf.array();
    }

    private static DictionaryPage doubles(double... values) {
        ByteBuffer buf = ByteBuffer.allocate(values.length * Double.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (double value : values) {
            buf.putDouble(value);
        }
        return page(buf.array(), values.length);
    }

    private static DictionaryPage ints(int... values) {
        ByteBuffer buf = ByteBuffer.allocate(values.length * Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (int value : values) {
            buf.putInt(value);
        }
        return page(buf.array(), values.length);
    }

    private static DictionaryPage floats(float... values) {
        ByteBuffer buf = ByteBuffer.allocate(values.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (float value : values) {
            buf.putFloat(value);
        }
        return page(buf.array(), values.length);
    }

    private static DictionaryPage strings(String... values) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (String value : values) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            out.writeBytes(ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.LITTLE_ENDIAN).putInt(bytes.length).array());
            out.writeBytes(bytes);
        }
        return page(out.toByteArray(), values.length);
    }

    private static DictionaryPage page(byte[] raw, int count) {
        return page(raw, count, Encoding.PLAIN);
    }

    private static DictionaryPage page(byte[] raw, int count, Encoding encoding) {
        return new DictionaryPage(BytesInput.from(raw), raw.length, count, encoding);
    }

    public void testIpIntervalSetPredicateDictionaryPruning() throws IOException {
        ColumnChunkMetaData noNulls = binaryChunk("src_ip", 0L);
        ColumnChunkMetaData withNulls = binaryChunk("src_ip", 2L);
        BlockMetaData noNullBlock = block(noNulls);
        BlockMetaData withNullBlock = block(withNulls);

        byte[] target = IpIntervalSetPredicate.extractIpBytes(StringUtils.parseIP("::1"));
        byte[] excluded2 = IpIntervalSetPredicate.extractIpBytes(StringUtils.parseIP("10.0.0.1"));
        FilterPredicate eq = FilterApi.userDefined(FilterApi.binaryColumn("src_ip"), IpIntervalSetPredicate.points(target));
        FilterPredicate notIn = FilterApi.not(
            FilterApi.userDefined(FilterApi.binaryColumn("src_ip"), IpIntervalSetPredicate.points(new byte[][] { target, excluded2 }))
        );

        assertEquals(Set.of("src_ip"), DictionaryPruning.columns(eq, noNullBlock));
        assertEquals(Set.of("src_ip"), DictionaryPruning.columns(notIn, noNullBlock));
        // Inverted UDP with acceptsNullValue == false must NOT read dictionary when chunk may contain nulls
        assertEquals(Set.of(), DictionaryPruning.columns(notIn, withNullBlock));

        // Positive UDP drops when dictionary lacks target, keeps when non-canonical alias ("0:0::1") matches
        assertTrue(DictionaryPruning.canDrop(eq, noNullBlock, store(Map.of("src_ip", () -> binaries("10.0.0.1", "192.168.1.1")))));
        assertFalse(DictionaryPruning.canDrop(eq, noNullBlock, store(Map.of("src_ip", () -> binaries("0:0::1", "10.0.0.1")))));

        // Inverted NOT IN drops null-free chunk whose dictionary is a subset of excluded set (including aliases)
        assertTrue(DictionaryPruning.canDrop(notIn, noNullBlock, store(Map.of("src_ip", () -> binaries("0:0::1", "::ffff:10.0.0.1")))));
        // Must NOT drop when chunk has nulls
        assertFalse(DictionaryPruning.canDrop(notIn, withNullBlock, store(Map.of("src_ip", () -> binaries("0:0::1", "::ffff:10.0.0.1")))));
        // Must NOT drop when dictionary has an unparseable value alongside matching ones
        assertFalse(DictionaryPruning.canDrop(notIn, noNullBlock, store(Map.of("src_ip", () -> binaries("0:0::1", "AWS Internal")))));
    }

    private static ColumnChunkMetaData binaryChunk(String name, long numNulls) {
        BinaryStatistics stats = new BinaryStatistics();
        stats.setNumNulls(numNulls);
        return chunk(name, PrimitiveType.PrimitiveTypeName.BINARY, stats, PURE, 100L, 1L, 200L);
    }

    private static DictionaryPage binaries(String... values) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (String value : values) {
            byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
            ByteBuffer len = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(utf8.length);
            out.writeBytes(len.array());
            out.writeBytes(utf8);
        }
        return page(out.toByteArray(), values.length);
    }

    private static RecordingStore store(Map<String, Supplier<DictionaryPage>> pages) {
        return new RecordingStore(pages);
    }

    /** Rejects nulls and keeps every other value. {@code NOT} of this is true for null rows. */
    public static final class RejectNullAcceptValuesUdp extends UserDefinedPredicate<Integer> {
        @Override
        public boolean keep(Integer value) {
            return value != null;
        }

        @Override
        public boolean canDrop(org.apache.parquet.filter2.predicate.Statistics<Integer> statistics) {
            return false;
        }

        @Override
        public boolean inverseCanDrop(org.apache.parquet.filter2.predicate.Statistics<Integer> statistics) {
            return false;
        }
    }

    public static final class KeepNullUdp extends UserDefinedPredicate<Integer> {
        @Override
        public boolean keep(Integer value) {
            return value == null;
        }

        @Override
        public boolean canDrop(org.apache.parquet.filter2.predicate.Statistics<Integer> statistics) {
            return true;
        }

        @Override
        public boolean inverseCanDrop(org.apache.parquet.filter2.predicate.Statistics<Integer> statistics) {
            return false;
        }
    }

    private static final class RecordingStore implements DictionaryPageReadStore {
        private final Map<String, Supplier<DictionaryPage>> pages;
        private final List<String> reads = new java.util.ArrayList<>();

        RecordingStore(Map<String, Supplier<DictionaryPage>> pages) {
            this.pages = new HashMap<>(pages);
        }

        @Override
        public DictionaryPage readDictionaryPage(ColumnDescriptor descriptor) {
            String path = String.join(".", descriptor.getPath());
            reads.add(path);
            Supplier<DictionaryPage> page = pages.get(path);
            return page == null ? null : page.get();
        }
    }
}
