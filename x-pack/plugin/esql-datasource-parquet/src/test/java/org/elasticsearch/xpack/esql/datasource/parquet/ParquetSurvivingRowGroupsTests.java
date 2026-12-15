/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.compat.RowGroupFilter;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Statistics;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * {@code ParquetFormatReader#createOptimizedIterator} runs the footer STATISTICS level once at
 * open, to decide which dictionary and bloom pages to pre-warm. {@code computeSurvivingRowGroups}
 * must reuse that result instead of evaluating min/max a second time, without changing which
 * row groups the dictionary and bloom levels drop.
 */
public class ParquetSurvivingRowGroupsTests extends ESTestCase {

    private static final int ROWS_PER_GROUP = 1024;
    private static final int VALUE_RANGES = 4;
    private static final long RANGE_STRIDE = 10_000L;
    private static final MessageType SCHEMA = Types.buildMessage()
        .required(PrimitiveType.PrimitiveTypeName.INT64)
        .named("id")
        .named("surviving_row_groups_test");

    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);
    private final CircuitBreaker breaker = new NoopCircuitBreaker("test");
    private PlainCompressionCodecFactory codecFactory;

    @Before
    public void initCodec() {
        codecFactory = new PlainCompressionCodecFactory();
    }

    @After
    public void releaseCodec() throws Exception {
        codecFactory.release();
    }

    /**
     * A user-defined predicate counts how often a row group's min/max is evaluated. The seeded pass
     * must not evaluate any; the unseeded pass evaluates every row group once.
     */
    public void testSeededPassDoesNotEvaluateStatisticsAgain() throws IOException {
        byte[] file = writeFile(false);
        CountingThreshold.EVALUATIONS.set(0);
        FilterPredicate predicate = FilterApi.userDefined(FilterApi.longColumn("id"), CountingThreshold.class);
        FilterCompat.Filter filter = FilterCompat.get(predicate);

        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            assertTrue("fixture must have several row groups", blocks.size() >= 3);

            boolean[] statsSurvivors = statisticsSurvivors(reader, blocks, filter);
            assertEquals("the statistics pass evaluates each row group once", blocks.size(), CountingThreshold.EVALUATIONS.getAndSet(0));
            assertTrue("fixture must drop at least one row group by statistics", countTrue(statsSurvivors) < blocks.size());
            assertTrue("fixture must keep at least one row group by statistics", countTrue(statsSurvivors) > 0);

            boolean[] seeded = surviving(reader, blocks, filter, predicate, Set.of("id"), statsSurvivors);
            assertEquals("seeded pass must not evaluate row-group statistics", 0, CountingThreshold.EVALUATIONS.getAndSet(0));

            boolean[] unseeded = surviving(reader, blocks, filter, predicate, Set.of("id"), null);
            assertEquals("unseeded pass evaluates each row group once", blocks.size(), CountingThreshold.EVALUATIONS.get());

            assertArrayEquals(unseeded, seeded);
            assertArrayEquals(statsSurvivors, seeded);
        }
    }

    /**
     * Seeding must give the same survivors as running STATISTICS again, for predicates that drop
     * nothing, everything, a range and a single group.
     */
    public void testSeededSurvivorsMatchUnseeded() throws IOException {
        byte[] file = writeFile(false);
        List<FilterPredicate> predicates = List.of(
            FilterApi.gtEq(FilterApi.longColumn("id"), 0L),
            FilterApi.gt(FilterApi.longColumn("id"), 100L * RANGE_STRIDE),
            FilterApi.and(
                FilterApi.gtEq(FilterApi.longColumn("id"), RANGE_STRIDE),
                FilterApi.lt(FilterApi.longColumn("id"), 3 * RANGE_STRIDE)
            ),
            FilterApi.eq(FilterApi.longColumn("id"), 2 * RANGE_STRIDE + 2)
        );
        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            for (FilterPredicate predicate : predicates) {
                FilterCompat.Filter filter = FilterCompat.get(predicate);
                boolean[] statsSurvivors = statisticsSurvivors(reader, blocks, filter);
                assertArrayEquals(
                    predicate.toString(),
                    surviving(reader, blocks, filter, predicate, Set.of("id"), null),
                    surviving(reader, blocks, filter, predicate, Set.of("id"), statsSurvivors)
                );
            }
        }
    }

    /**
     * An equality value inside a row group's min/max but absent from the file survives STATISTICS;
     * only the bloom filter drops it. The seeded pass must still run BLOOMFILTER on the survivors.
     */
    public void testSeededPassStillAppliesBloomFilter() throws IOException {
        byte[] file = writeFile(true);
        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            Set<String> predicateColumns = Set.of("id");
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed = PreloadedRowGroupMetadata.preload(
                reader,
                new InMemoryStorageObject(file),
                predicateColumns,
                breaker
            ).preWarmedChunks();
            for (BlockMetaData block : blocks) {
                assertTrue(
                    "fixture must have a pre-warmable bloom filter in every row group",
                    block.getColumns().get(0).getBloomFilterOffset() > 0
                        && ParquetFormatReader.bloomFilterLevelApplies(block, predicateColumns, preWarmed)
                );
            }

            long absentInsideRangeTwo = 2 * RANGE_STRIDE + 1;
            FilterPredicate absent = FilterApi.eq(FilterApi.longColumn("id"), absentInsideRangeTwo);
            long presentInRangeTwo = 2 * RANGE_STRIDE + 2;
            FilterPredicate present = FilterApi.eq(FilterApi.longColumn("id"), presentInRangeTwo);

            for (FilterPredicate predicate : List.of(absent, present)) {
                FilterCompat.Filter filter = FilterCompat.get(predicate);
                boolean[] statsSurvivors = statisticsSurvivors(reader, blocks, filter);
                boolean[] unseeded = survivingWithPreWarm(reader, blocks, filter, predicate, predicateColumns, preWarmed, null);
                boolean[] seeded = survivingWithPreWarm(reader, blocks, filter, predicate, predicateColumns, preWarmed, statsSurvivors);
                assertArrayEquals(predicate.toString(), unseeded, seeded);
                if (predicate == absent) {
                    assertTrue("statistics must keep the group holding the absent value", countTrue(statsSurvivors) > 0);
                    assertEquals("the bloom filter must drop every statistics survivor", 0, countTrue(seeded));
                } else {
                    assertEquals("a present value keeps exactly its row group", countTrue(statsSurvivors), countTrue(seeded));
                }
            }
        }
    }

    /**
     * A row group that survives STATISTICS but whose bloom pages were not pre-warmed must stay a
     * survivor: BLOOMFILTER is not applied to it, exactly as in the unseeded pass.
     */
    public void testSeededPassKeepsStatisticsSurvivorsWhenBloomIsNotPreWarmed() throws IOException {
        byte[] file = writeFile(true);
        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            Set<String> predicateColumns = Set.of("id");
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> nothingPreWarmed = new TreeMap<>();
            for (BlockMetaData block : blocks) {
                assertFalse(
                    "bloom level must not apply without pre-warmed pages",
                    ParquetFormatReader.bloomFilterLevelApplies(block, predicateColumns, nothingPreWarmed)
                );
            }

            FilterPredicate absent = FilterApi.eq(FilterApi.longColumn("id"), 2 * RANGE_STRIDE + 1);
            FilterCompat.Filter filter = FilterCompat.get(absent);
            boolean[] statsSurvivors = statisticsSurvivors(reader, blocks, filter);
            assertTrue("statistics must keep the group holding the absent value", countTrue(statsSurvivors) > 0);

            boolean[] unseeded = survivingWithPreWarm(reader, blocks, filter, absent, predicateColumns, nothingPreWarmed, null);
            boolean[] seeded = survivingWithPreWarm(reader, blocks, filter, absent, predicateColumns, nothingPreWarmed, statsSurvivors);
            assertArrayEquals(unseeded, seeded);
            assertArrayEquals("without bloom the statistics survivors are the survivors", statsSurvivors, seeded);
        }
    }

    /**
     * Bloom pages pre-warmed for only some statistics survivors: those get BLOOMFILTER and are
     * dropped, the others stay survivors. The seeded pass must split them like the unseeded pass.
     */
    public void testSeededPassSplitsSurvivorsByBloomPreWarm() throws IOException {
        byte[] file = writeFile(true);
        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            Set<String> predicateColumns = Set.of("id");
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed = new TreeMap<>(
                PreloadedRowGroupMetadata.preload(reader, new InMemoryStorageObject(file), predicateColumns, breaker).preWarmedChunks()
            );

            FilterPredicate absentInEveryRange = FilterApi.in(
                FilterApi.longColumn("id"),
                new HashSet<>(List.of(1L, RANGE_STRIDE + 1, 2 * RANGE_STRIDE + 1, 3 * RANGE_STRIDE + 1))
            );
            FilterCompat.Filter filter = FilterCompat.get(absentInEveryRange);
            boolean[] statsSurvivors = statisticsSurvivors(reader, blocks, filter);
            int notPreWarmed = 0;
            int survivorOrdinal = 0;
            for (int i = 0; i < blocks.size(); i++) {
                if (statsSurvivors[i] && survivorOrdinal++ % 2 == 1) {
                    preWarmed.remove(preWarmed.floorKey(blocks.get(i).getColumns().get(0).getBloomFilterOffset()));
                    notPreWarmed++;
                }
            }
            assertTrue("fixture must leave some survivors without pre-warmed bloom pages", notPreWarmed > 0);
            assertTrue("fixture must leave some survivors with pre-warmed bloom pages", notPreWarmed < countTrue(statsSurvivors));

            boolean[] unseeded = survivingWithPreWarm(reader, blocks, filter, absentInEveryRange, predicateColumns, preWarmed, null);
            boolean[] seeded = survivingWithPreWarm(
                reader,
                blocks,
                filter,
                absentInEveryRange,
                predicateColumns,
                preWarmed,
                statsSurvivors
            );
            assertArrayEquals(unseeded, seeded);
            assertEquals("only survivors without pre-warmed bloom pages remain", notPreWarmed, countTrue(seeded));
        }
    }

    /**
     * The bloom-skip counter counts groups whose bloom level did not run: groups statistics already
     * rejected and survivors whose bloom level was gated off. It never counts a group the bloom
     * level ran on, including one it dropped. The dictionary counter counts every group its probe
     * did not run on, including groups an earlier level already rejected.
     */
    public void testBloomFilterSkippedCounter() throws IOException {
        byte[] file = writeFile(true);
        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            Set<String> predicateColumns = Set.of("id");
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed = PreloadedRowGroupMetadata.preload(
                reader,
                new InMemoryStorageObject(file),
                predicateColumns,
                breaker
            ).preWarmedChunks();
            FilterPredicate absent = FilterApi.eq(FilterApi.longColumn("id"), 2 * RANGE_STRIDE + 1);
            FilterCompat.Filter filter = FilterCompat.get(absent);
            boolean[] statsSurvivors = statisticsSurvivors(reader, blocks, filter);
            assertTrue("statistics must keep the group holding the absent value", countTrue(statsSurvivors) > 0);

            ParquetReaderCounters preWarmedCounters = new ParquetReaderCounters();
            survivingWithCounters(reader, blocks, filter, absent, predicateColumns, preWarmed, statsSurvivors, preWarmedCounters);
            assertEquals(
                "only statistics drops skip the bloom level when every bloom page is pre-warmed",
                (long) (blocks.size() - countTrue(statsSurvivors)),
                preWarmedCounters.snapshot().rowGroupsBloomFilterSkipped()
            );
            assertEquals(
                "statistics and bloom rejected every group, so the dictionary probe ran on none",
                (long) blocks.size(),
                preWarmedCounters.snapshot().rowGroupsDictionaryFilterSkipped()
            );

            ParquetReaderCounters seededCounters = new ParquetReaderCounters();
            survivingWithCounters(reader, blocks, filter, absent, predicateColumns, new TreeMap<>(), statsSurvivors, seededCounters);
            assertEquals((long) blocks.size(), seededCounters.snapshot().rowGroupsBloomFilterSkipped());
            assertEquals(
                "statistics drops and gated survivors without a dictionary column to probe are all dictionary skips",
                (long) blocks.size(),
                seededCounters.snapshot().rowGroupsDictionaryFilterSkipped()
            );

            ParquetReaderCounters unseededCounters = new ParquetReaderCounters();
            survivingWithCounters(reader, blocks, filter, absent, predicateColumns, new TreeMap<>(), null, unseededCounters);
            assertEquals((long) blocks.size(), unseededCounters.snapshot().rowGroupsBloomFilterSkipped());

            ParquetReaderCounters unseededPreWarmedCounters = new ParquetReaderCounters();
            survivingWithCounters(reader, blocks, filter, absent, predicateColumns, preWarmed, null, unseededPreWarmedCounters);
            assertEquals(
                "without a per-group statistics result, a statistics drop in a bucket where bloom is allowed is not counted",
                0L,
                unseededPreWarmedCounters.snapshot().rowGroupsBloomFilterSkipped()
            );
        }
    }

    /**
     * Without a {@code FilterPredicate} parquet-mr filters each gate bucket in one call. The skip
     * counters count every group of a gated bucket, including groups statistics drops.
     */
    public void testSkippedCountersWithoutPredicateCountStatisticsDrops() throws IOException {
        byte[] file = writeFile(true);
        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            Set<String> predicateColumns = Set.of("id");
            FilterPredicate present = FilterApi.eq(FilterApi.longColumn("id"), 2 * RANGE_STRIDE + 2);
            FilterCompat.Filter filter = FilterCompat.get(present);
            boolean[] statsSurvivors = statisticsSurvivors(reader, blocks, filter);
            assertEquals("statistics must keep exactly the group holding the value", 1, countTrue(statsSurvivors));

            ParquetReaderCounters counters = new ParquetReaderCounters();
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> nothingPreWarmed = new TreeMap<>();
            ParquetFormatReader.computeSurvivingRowGroups(
                reader,
                blocks,
                filter,
                null,
                predicateColumns,
                null,
                null,
                nothingPreWarmed,
                "memory://surviving-row-groups-test.parquet",
                counters
            );

            int survivor = indexOfTrue(statsSurvivors);
            assertTrue(
                "fixture has no dictionary page to read, so the dictionary gate stays open",
                ParquetFormatReader.dictionaryFilterLevelApplies(blocks.get(survivor), predicateColumns, nothingPreWarmed)
            );
            var snap = counters.snapshot();
            assertEquals((long) blocks.size(), snap.rowGroupsBloomFilterSkipped());
            assertEquals(0L, snap.rowGroupsDictionaryFilterSkipped());
        }
    }

    /**
     * The legacy {@code FilterPredicateCompat} path has no pre-warm, so the bloom level is never
     * gated off and no group is counted as a bloom skip.
     */
    public void testBloomFilterSkippedStaysZeroOnLegacyPath() throws IOException {
        byte[] file = writeFile(true);
        try (ParquetFileReader reader = open(file)) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            FilterPredicate absent = FilterApi.eq(FilterApi.longColumn("id"), 2 * RANGE_STRIDE + 1);
            ParquetReaderCounters counters = new ParquetReaderCounters();
            ParquetFormatReader.computeSurvivingRowGroups(
                reader,
                blocks,
                FilterCompat.get(absent),
                absent,
                null,
                null,
                null,
                new TreeMap<>(),
                "memory://surviving-row-groups-test.parquet",
                counters
            );
            assertEquals(0L, counters.snapshot().rowGroupsBloomFilterSkipped());
        }
    }

    private static int indexOfTrue(boolean[] flags) {
        for (int i = 0; i < flags.length; i++) {
            if (flags[i]) {
                return i;
            }
        }
        throw new AssertionError("no true flag");
    }

    private static boolean[] statisticsSurvivors(ParquetFileReader reader, List<BlockMetaData> blocks, FilterCompat.Filter filter) {
        List<BlockMetaData> kept = RowGroupFilter.filterRowGroups(List.of(RowGroupFilter.FilterLevel.STATISTICS), filter, blocks, reader);
        boolean[] flags = new boolean[blocks.size()];
        int keptIdx = 0;
        for (int i = 0; i < blocks.size() && keptIdx < kept.size(); i++) {
            if (kept.get(keptIdx) == blocks.get(i)) {
                flags[i] = true;
                keptIdx++;
            }
        }
        return flags;
    }

    private static boolean[] surviving(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        FilterCompat.Filter filter,
        FilterPredicate predicate,
        Set<String> predicateColumns,
        boolean[] statsSurvivors
    ) {
        return survivingWithPreWarm(reader, blocks, filter, predicate, predicateColumns, new TreeMap<>(), statsSurvivors);
    }

    private static boolean[] survivingWithPreWarm(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        FilterCompat.Filter filter,
        FilterPredicate predicate,
        Set<String> predicateColumns,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed,
        boolean[] statsSurvivors
    ) {
        return survivingWithCounters(reader, blocks, filter, predicate, predicateColumns, preWarmed, statsSurvivors, null);
    }

    private static boolean[] survivingWithCounters(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        FilterCompat.Filter filter,
        FilterPredicate predicate,
        Set<String> predicateColumns,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmed,
        boolean[] statsSurvivors,
        ParquetReaderCounters counters
    ) {
        // Dictionary probing is out of scope here: an empty column set per row group skips it in both passes.
        List<Set<String>> noDictionaryColumns = Collections.nCopies(blocks.size(), Set.of());
        return ParquetFormatReader.computeSurvivingRowGroups(
            reader,
            blocks,
            filter,
            predicate,
            predicateColumns,
            statsSurvivors,
            noDictionaryColumns,
            preWarmed,
            "memory://surviving-row-groups-test.parquet",
            counters
        );
    }

    private static int countTrue(boolean[] flags) {
        int count = 0;
        for (boolean flag : flags) {
            if (flag) {
                count++;
            }
        }
        return count;
    }

    private ParquetFileReader open(byte[] file) throws IOException {
        return ParquetFileReader.open(
            new ParquetStorageObjectAdapter(new InMemoryStorageObject(file), footerByteCache, breaker),
            PlainParquetReadOptions.builder(codecFactory).build()
        );
    }

    /**
     * Values rise across the whole file: value range {@code g} holds the even values
     * {@code g * RANGE_STRIDE + 2 * i}. The writer cuts many small row groups, so row-group min/max
     * ranges are disjoint, and every odd value inside a value range is absent.
     */
    private byte[] writeFile(boolean withBloomFilter) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(SCHEMA);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(outputFile(out))
            .withConf(new PlainParquetConfiguration())
            .withCodecFactory(codecFactory)
            .withType(SCHEMA)
            // A tiny group size starts a new row group at each periodic size check.
            .withRowGroupSize(1L)
            .withPageSize(64)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED);
        if (withBloomFilter) {
            builder.withBloomFilterEnabled("id", true).withBloomFilterNDV("id", ROWS_PER_GROUP);
        }
        try (ParquetWriter<Group> writer = builder.build()) {
            for (int g = 0; g < VALUE_RANGES; g++) {
                for (int i = 0; i < ROWS_PER_GROUP; i++) {
                    writer.write(factory.newGroup().append("id", g * RANGE_STRIDE + 2L * i));
                }
            }
        }
        return out.toByteArray();
    }

    /** Drops row groups whose max is below {@code 2 * RANGE_STRIDE}, and counts how often it is asked. */
    public static final class CountingThreshold extends UserDefinedPredicate<Long> {
        static final AtomicInteger EVALUATIONS = new AtomicInteger();
        private static final long THRESHOLD = 2 * RANGE_STRIDE;

        @Override
        public boolean keep(Long value) {
            return value >= THRESHOLD;
        }

        @Override
        public boolean canDrop(Statistics<Long> statistics) {
            EVALUATIONS.incrementAndGet();
            return statistics.getMax() < THRESHOLD;
        }

        @Override
        public boolean inverseCanDrop(Statistics<Long> statistics) {
            return statistics.getMin() >= THRESHOLD;
        }
    }

    private static OutputFile outputFile(ByteArrayOutputStream out) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return stream(out);
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return stream(out);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }
        };
    }

    private static PositionOutputStream stream(ByteArrayOutputStream out) {
        return new PositionOutputStream() {
            private long pos = 0;

            @Override
            public long getPos() {
                return pos;
            }

            @Override
            public void write(int b) {
                out.write(b);
                pos++;
            }

            @Override
            public void write(byte[] b, int off, int len) {
                out.write(b, off, len);
                pos += len;
            }
        };
    }

    private static final class InMemoryStorageObject extends AbstractTestStorageObject {
        private final byte[] data;

        InMemoryStorageObject(byte[] data) {
            this.data = data;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("memory://surviving-row-groups-test.parquet");
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(data, (int) position, (int) length);
        }
    }
}
