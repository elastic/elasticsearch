/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.PageLocation;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService.G1OverLimitStrategy;
import org.elasticsearch.monitor.jvm.JvmInfo;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Unfiltered LIMIT must stop later Parquet row groups, release heap I/O when the budget is
 * exhausted, and (when OffsetIndex exists) fetch only prefix pages of the first covering groups.
 * A filtered LIMIT stops later groups only once statistics-proven all-match groups cover it.
 * A narrow projection must likewise not fetch the wide columns between the projected ones.
 */
public class ParquetLimitIoClipTests extends ESTestCase {

    /**
     * Footer byte cache handed to every adapter this test constructs. In production the owning
     * format reader supplies its instance; a fresh per-test-class cache gives the same sharing
     * within a test and automatic isolation between tests.
     */
    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);

    /**
     * Footer byte cache budget that admits no entry, for a test that observes the scan's own GETs on a file
     * that fits the footer prefetch: with the default cache the footer parse stores such a file whole and the
     * scan reads nothing.
     */
    private static final Settings NO_FOOTER_BYTE_CACHE = Settings.builder()
        .put(ExternalSourceCacheSettings.FOOTER_CACHE_SIZE.getKey(), "1b")
        .build();

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    public void testRangeReadContextDefaultsToNoLimit() {
        RangeReadContext ctx = new RangeReadContext(List.of("id"), 10, 0, 100, List.of(), ErrorPolicy.STRICT);
        assertThat(ctx.rowLimit(), equalTo(FormatReader.NO_LIMIT));
    }

    public void testComputeIndexColumnPathsUnfilteredLimitAddsOffsetIndexOnly() {
        MessageType schema = threeColumnSchema();
        ParquetFormatReader.IndexColumnPaths unlimited = ParquetFormatReader.computeIndexColumnPaths(
            false,
            Set.of(),
            false,
            null,
            null,
            schema,
            FormatReader.NO_LIMIT
        );
        assertTrue(unlimited.columnIndexPaths().isEmpty());
        assertTrue(unlimited.offsetIndexPaths().isEmpty());

        ParquetFormatReader.IndexColumnPaths limited = ParquetFormatReader.computeIndexColumnPaths(
            false,
            Set.of(),
            false,
            null,
            null,
            schema,
            1
        );
        assertTrue("LIMIT must not fetch ColumnIndex", limited.columnIndexPaths().isEmpty());
        assertEquals(Set.of("a", "b", "c"), limited.offsetIndexPaths());
    }

    public void testUnfilteredLimitHelperMatchesIteratorAndReader() {
        assertTrue(ParquetFormatReader.unfilteredLimit(1, false, false, false, false, false));
        assertFalse(ParquetFormatReader.unfilteredLimit(FormatReader.NO_LIMIT, false, false, false, false, false));
        assertFalse(ParquetFormatReader.unfilteredLimit(1, true, false, false, false, false));
        assertFalse(ParquetFormatReader.unfilteredLimit(1, false, true, false, false, false));
        assertFalse(ParquetFormatReader.unfilteredLimit(1, false, false, true, false, false));
        assertFalse(ParquetFormatReader.unfilteredLimit(1, false, false, false, true, false));
        // Row dropping (error_mode: skip_row) disqualifies it for the same reason the filtered arms do: the clip
        // sizes its window in source rows, and a dropped row makes a batch emit fewer than it decoded.
        assertFalse(ParquetFormatReader.unfilteredLimit(1, false, false, false, false, true));
    }

    public void testReadRangeHonorsRowLimit() throws Exception {
        byte[] parquetData = createMultiRowGroupFile(2000, 2048);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (
            CloseableIterator<Page> iter = reader.readRange(
                storage,
                new RangeReadContext(List.of("id"), 64, 0, parquetData.length, List.of(), ErrorPolicy.STRICT, null, 1)
            )
        ) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertThat(page.getPositionCount(), equalTo(1));
            page.releaseBlocks();
            assertFalse(iter.hasNext());
        }
    }

    public void testLimitDoesNotPrefetchLaterRowGroups() throws Exception {
        byte[] parquetData = createMultiRowGroupFile(4000, 2048);
        List<BlockMetaData> blocks = rowGroupsOf(parquetData);
        int k = ParquetFormatReader.coveringRowGroupLimit(blocks, 1);
        assertThat(blocks.size(), greaterThan(k));

        RecordingStorageObject limited = new RecordingStorageObject(parquetData);
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory).read(
                limited,
                FormatReadContext.builder().projectedColumns(List.of("id")).batchSize(256).rowLimit(1).build()
            )
        ) {
            assertTrue(iter.hasNext());
            iter.next().releaseBlocks();
            assertFalse(iter.hasNext());
        }
        assertNoGetsOverlapRowGroupsFrom(limited, blocks, k, parquetData);
    }

    public void testLimitReleasesPrefetchBuffersBeforeClose() throws Exception {
        byte[] parquetData = createMultiRowGroupFile(3000, 2048);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        CloseableIterator<Page> iter = reader.read(
            storage,
            FormatReadContext.builder().projectedColumns(List.of("id")).batchSize(64).rowLimit(1).build()
        );
        try {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            page.releaseBlocks();
            assertFalse(iter.hasNext());
            assertThat("prefetch buffers must drop when LIMIT is exhausted, before close()", storage.liveAsyncBytes.get(), equalTo(0));
        } finally {
            iter.close();
        }
        assertThat(storage.liveAsyncBytes.get(), equalTo(0));
    }

    public void testLimitFirstRowMatchesFullScan() throws Exception {
        byte[] parquetData = createTallFile(80, 32, true);
        long fullFirst;
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory).read(
                new RecordingStorageObject(parquetData),
                FormatReadContext.of(List.of("id", "payload"), 64)
            )
        ) {
            Page page = iter.next();
            fullFirst = ((LongBlock) page.getBlock(0)).getLong(0);
            page.releaseBlocks();
        }
        long limitFirst;
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory).read(
                new RecordingStorageObject(parquetData),
                FormatReadContext.builder().projectedColumns(List.of("id", "payload")).batchSize(64).rowLimit(1).build()
            )
        ) {
            Page page = iter.next();
            limitFirst = ((LongBlock) page.getBlock(0)).getLong(0);
            page.releaseBlocks();
        }
        assertThat(limitFirst, equalTo(fullFirst));
    }

    public void testOffsetIndexLimitClipsFirstWindowAndUnlimitedFetchesNoPageIndex() throws Exception {
        // Payload must exceed DEFAULT_WINDOW_SIZE. Files that fit in the window are filled with one
        // GET of [0, length), which overlaps OffsetIndex and would make both unlimited and LIMIT 1
        // look like they fetched page-index bytes. Cold sync footer loading also reads a single
        // FOOTER_TAIL_PREFETCH_BYTES suffix [length - FOOTER_TAIL_PREFETCH_BYTES, length), which
        // overlaps OffsetIndex adjacent to the footer, so indexGetCount excludes that EOF tail GET.
        byte[] parquetData = createTallFile(800, 8192, true);
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        IndexLayout layout = indexLayout(parquetData);
        assertThat("parquet-mr default writer must emit OffsetIndex for this clip to apply", layout.offsetIndex.length, greaterThan(0));
        long firstGroupSpan = firstRowGroupSpan(parquetData);
        assertThat(firstGroupSpan, greaterThan(16 * 1024L));

        // Use NO_FOOTER_BYTE_CACHE so the cold footer tail read cannot satisfy a regressive
        // OffsetIndex preload from FooterByteCache without a storage GET.
        RecordingStorageObject unlimited = new RecordingStorageObject(parquetData);
        int unlimitedRows = 0;
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(NO_FOOTER_BYTE_CACHE, blockFactory).read(
                unlimited,
                FormatReadContext.of(List.of("id", "payload"), 256)
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                unlimitedRows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertThat(unlimitedRows, equalTo(800));
        assertThat(
            "cold sync footer load must issue exactly 1 EOF tail GET",
            footerTailGetCount(unlimited, parquetData.length),
            equalTo(1L)
        );
        assertThat("unlimited scan must not fetch page-index bytes", indexGetCount(unlimited, layout, parquetData.length), equalTo(0L));

        // Use NO_FOOTER_BYTE_CACHE so the cold footer tail read does not also serve OffsetIndex
        // from FooterByteCache, letting us observe the LIMIT 1 OffsetIndex fetch directly.
        RecordingStorageObject limited = new RecordingStorageObject(parquetData);
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(NO_FOOTER_BYTE_CACHE, blockFactory).read(
                limited,
                FormatReadContext.builder().projectedColumns(List.of("id", "payload")).batchSize(32).rowLimit(1).build()
            )
        ) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertThat(page.getPositionCount(), equalTo(1));
            page.releaseBlocks();
            assertFalse(iter.hasNext());
        }
        long indexGets = indexGetCount(limited, layout, parquetData.length);
        assertThat("LIMIT 1 should fetch OffsetIndex for the first covering group", indexGets, greaterThan(0L));
        long dataBytes = dataGetBytes(limited, parquetData, layout);
        assertThat(dataBytes, greaterThan(0L));
        long prefixPages = prefixPageBytes(parquetData, 1);
        assertThat(
            "LIMIT 1 data GETs must stay within prefix pages plus one coalesce gap, not the full first group",
            dataBytes,
            lessThanOrEqualTo(prefixPages + CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP)
        );
        assertThat(firstGroupSpan, greaterThan(CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP));
    }

    /**
     * Positive pin for the cached footer tail: with {@link FooterByteCache} enabled, cold sync
     * footer loading caches the 64 KiB EOF tail and serves the LIMIT 1 {@code OffsetIndex} read
     * from memory with zero extra index GETs.
     */
    public void testCachedFooterTailServesLimitOffsetIndexWithoutExtraGet() throws Exception {
        byte[] parquetData = createTallFile(800, 8192, true);
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        IndexLayout layout = indexLayout(parquetData);
        assertThat(layout.offsetIndex.length, greaterThan(0));

        RecordingStorageObject limited = new RecordingStorageObject(parquetData);
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory).read(
                limited,
                FormatReadContext.builder().projectedColumns(List.of("id", "payload")).batchSize(32).rowLimit(1).build()
            )
        ) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertThat(page.getPositionCount(), equalTo(1));
            page.releaseBlocks();
            assertFalse(iter.hasNext());
        }
        assertThat("cold sync footer load must issue 1 EOF tail GET", footerTailGetCount(limited, parquetData.length), equalTo(1L));
        assertThat(
            "cached 64 KiB footer tail must serve LIMIT 1 OffsetIndex with no extra GET",
            indexGetCount(limited, layout, parquetData.length),
            equalTo(0L)
        );
        long dataBytes = dataGetBytes(limited, parquetData, layout);
        assertThat(dataBytes, greaterThan(0L));
        assertThat(dataBytes, lessThanOrEqualTo(prefixPageBytes(parquetData, 1) + CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP));
    }

    public void testLimitWithoutOffsetIndexStillCorrect() throws Exception {
        byte[] parquetData = createTallFile(4000, 32, false);
        List<BlockMetaData> blocks = rowGroupsOf(parquetData);
        int k = ParquetFormatReader.coveringRowGroupLimit(blocks, 1);
        assertThat(blocks.size(), greaterThan(k));

        RecordingStorageObject limited = new RecordingStorageObject(parquetData);
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory).read(
                limited,
                FormatReadContext.builder().projectedColumns(List.of("id", "payload")).batchSize(32).rowLimit(1).build()
            )
        ) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertThat(page.getPositionCount(), equalTo(1));
            page.releaseBlocks();
            assertFalse(iter.hasNext());
        }
        assertNoGetsOverlapRowGroupsFrom(limited, blocks, k, parquetData);
    }

    public void testCoveringRowGroupLimitAndPreloadCapsOffsetIndexToFirstK() throws Exception {
        byte[] parquetData = createMultiRowGroupFile(4000, 2048);
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        RecordingStorageObject storage = new RecordingStorageObject(parquetData);
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(storage, footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            List<BlockMetaData> blocks = reader.getRowGroups();
            assertThat(blocks.size(), greaterThan(1));
            assertThat(
                "test file must carry OffsetIndex so the cap is observable",
                blocks.get(0).getColumns().get(0).getOffsetIndexReference() != null
                    && blocks.get(0).getColumns().get(0).getOffsetIndexReference().getLength() > 0,
                equalTo(true)
            );
            assertThat(ParquetFormatReader.coveringRowGroupLimit(blocks, FormatReader.NO_LIMIT), equalTo(blocks.size()));
            assertThat(ParquetFormatReader.coveringRowGroupLimit(blocks, 1), equalTo(1));

            Set<String> allPaths = Set.of("id");
            int k = ParquetFormatReader.coveringRowGroupLimit(blocks, 1);
            storage.gets.clear();
            try (
                PreloadedRowGroupMetadata metadata = PreloadedRowGroupMetadata.preload(
                    reader,
                    storage,
                    Set.of(),
                    Set.of(),
                    allPaths,
                    k,
                    blockFactory.breaker()
                )
            ) {
                assertNotNull(metadata.getOffsetIndex(0, "id"));
                if (blocks.size() > k) {
                    assertNull("OffsetIndex past K must not be preloaded", metadata.getOffsetIndex(k, "id"));
                }
            }
            long laterOiGets = 0;
            for (int rg = k; rg < blocks.size(); rg++) {
                for (ColumnChunkMetaData col : blocks.get(rg).getColumns()) {
                    var oi = col.getOffsetIndexReference();
                    if (oi == null || oi.getLength() <= 0) {
                        continue;
                    }
                    long start = oi.getOffset();
                    long end = start + oi.getLength();
                    for (long[] get : storage.gets) {
                        if (get[0] < end && get[0] + get[1] > start) {
                            laterOiGets++;
                        }
                    }
                }
            }
            assertThat("preload must not GET OffsetIndex for rgIdx >= K", laterOiGets, equalTo(0L));
        }
    }

    public void testLimitSpanningTwoRowGroupsDoesNotFetchLaterGroups() throws Exception {
        byte[] parquetData = createMultiRowGroupFile(4000, 2048);
        List<BlockMetaData> blocks = rowGroupsOf(parquetData);
        assertThat(blocks.size(), greaterThan(2));
        int limit = (int) (blocks.get(0).getRowCount() + blocks.get(1).getRowCount() / 2);
        int k = ParquetFormatReader.coveringRowGroupLimit(blocks, limit);
        assertThat(k, greaterThan(1));
        assertThat(blocks.size(), greaterThan(k));

        RecordingStorageObject limited = new RecordingStorageObject(parquetData);
        int rows = 0;
        try (
            CloseableIterator<Page> iter = new ParquetFormatReader(blockFactory).read(
                limited,
                FormatReadContext.builder().projectedColumns(List.of("id")).batchSize(64).rowLimit(limit).build()
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertThat(rows, equalTo(limit));
        assertNoGetsOverlapRowGroupsFrom(limited, blocks, k, parquetData);
    }

    public void testFilteredLimitStillPrefetchesLaterRowGroups() throws Exception {
        byte[] parquetData = createMultiRowGroupFile(4000, 2048);
        List<BlockMetaData> blocks = rowGroupsOf(parquetData);
        int k = ParquetFormatReader.coveringRowGroupLimit(blocks, 1);
        assertThat(blocks.size(), greaterThan(k));

        RecordingStorageObject filtered = new RecordingStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(NO_FOOTER_BYTE_CACHE, blockFactory).withPushedFilter(
            FilterCompat.get(FilterApi.gtEq(FilterApi.longColumn("id"), 0L))
        );
        try (
            CloseableIterator<Page> iter = reader.read(
                filtered,
                FormatReadContext.builder().projectedColumns(List.of("id")).batchSize(64).rowLimit(1).build()
            )
        ) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertThat(page.getPositionCount(), equalTo(1));
            page.releaseBlocks();
            assertFalse(iter.hasNext());
        }
        assertTrue(
            "filtered LIMIT must not treat source row counts as survivors; later groups stay eligible",
            getsOverlapRowGroupsFrom(filtered, blocks, k, parquetData)
        );
    }

    /**
     * {@code WHERE STARTS_WITH(k, "prefix") | LIMIT 5} where statistics prove the first group all-match: its rows
     * fill the limit, so look-ahead must not fetch any later group, whether the deeper queue is filled before the
     * first group opens or when it opens. Footer and index GETs are not row-group data and are not counted.
     */
    public void testAllMatchGroupsCoveringFilteredLimitStopLookAhead() throws Exception {
        byte[] data = allMatchFile(i -> "prefix_" + i);
        List<BlockMetaData> blocks = rowGroupsOf(data);
        for (List<Integer> queuedBeforeOpen : Arrays.asList(List.of(0), null)) {
            RecordingStorageObject storage = new RecordingStorageObject(data);
            AtomicReference<OptimizedParquetColumnIterator> iter = new AtomicReference<>();
            assertEquals(ids(0, 5), readAllMatch(data, storage, ErrorPolicy.STRICT, 5, queuedBeforeOpen, iter));
            assertNoGetsOverlapRowGroupsFrom(storage, blocks, 1, data);
            assertEquals("only the first group is opened", 1, iter.get().rowGroupsWithTrivialFilter());
        }
    }

    /** All-match rows short of the limit do not stop look-ahead: the next group is read, the ones after it are not. */
    public void testAllMatchShortfallReadsOnlyTheGroupsItNeeds() throws Exception {
        byte[] data = allMatchFile(i -> "prefix_" + i);
        List<BlockMetaData> blocks = rowGroupsOf(data);
        RecordingStorageObject storage = new RecordingStorageObject(data);
        assertEquals(
            ids(0, ALL_MATCH_GROUP_ROWS + 4),
            readAllMatch(data, storage, ErrorPolicy.STRICT, ALL_MATCH_GROUP_ROWS + 4, List.of(0, 1), null)
        );
        assertTrue(getsOverlapRowGroupsFrom(storage, blocks, 1, data));
        assertNoGetsOverlapRowGroupsFrom(storage, blocks, 2, data);
    }

    /**
     * A group the statistics cannot decide is not counted, even when it does fill the limit: the all-match group
     * after it is fetched, and that one stops look-ahead.
     */
    public void testUndecidedGroupIsNotCounted() throws Exception {
        byte[] data = allMatchFile(i -> i == 3 ? "other_" + i : "prefix_" + i);
        List<BlockMetaData> blocks = rowGroupsOf(data);
        for (List<Integer> queuedBeforeOpen : Arrays.asList(List.of(0, 1), null)) {
            RecordingStorageObject storage = new RecordingStorageObject(data);
            assertEquals(List.of(0L, 1L, 2L, 4L, 5L), readAllMatch(data, storage, ErrorPolicy.STRICT, 5, queuedBeforeOpen, null));
            assertTrue(getsOverlapRowGroupsFrom(storage, blocks, 1, data));
            assertNoGetsOverlapRowGroupsFrom(storage, blocks, 2, data);
        }
    }

    /** A first group that survives statistics but holds no match adds nothing; the all-match group after it covers the limit. */
    public void testZeroMatchGroupIsNotCounted() throws Exception {
        int rows = ALL_MATCH_GROUP_ROWS;
        byte[] data = allMatchFile(i -> i >= rows ? "prefix_" + i : (i % 2 == 0 ? "a_" : "z_") + i);
        List<BlockMetaData> blocks = rowGroupsOf(data);
        RecordingStorageObject storage = new RecordingStorageObject(data);
        assertEquals(ids(rows, rows + 5), readAllMatch(data, storage, ErrorPolicy.STRICT, 5, List.of(0, 1), null));
        assertNoGetsOverlapRowGroupsFrom(storage, blocks, 2, data);
    }

    /** Under {@code skip_row} a decoded row may still be dropped, so all-match rows are not counted and look-ahead goes on. */
    public void testSkipRowDisablesAllMatchCredit() throws Exception {
        byte[] data = allMatchFile(i -> "prefix_" + i);
        List<BlockMetaData> blocks = rowGroupsOf(data);
        RecordingStorageObject storage = new RecordingStorageObject(data);
        assertEquals(ids(0, 5), readAllMatch(data, storage, ErrorPolicy.LENIENT, 5, List.of(0, 1, 2), null));
        assertTrue(getsOverlapRowGroupsFrom(storage, blocks, 1, data));
    }

    private static final int ALL_MATCH_GROUP_ROWS = 16;

    private static List<Long> ids(long from, long to) {
        List<Long> ids = new ArrayList<>();
        for (long i = from; i < to; i++) {
            ids.add(i);
        }
        return ids;
    }

    /**
     * Reads {@code id} under {@link #startsWithPrefixFilter()} with a look-ahead depth of 3, which the tiny fixture
     * would not get on its own. A non-null {@code queuedBeforeOpen} fills that deeper queue before the first group
     * opens and names the groups it must then hold.
     */
    private List<Long> readAllMatch(
        byte[] data,
        RecordingStorageObject storage,
        ErrorPolicy errorPolicy,
        int rowLimit,
        @Nullable List<Integer> queuedBeforeOpen,
        AtomicReference<OptimizedParquetColumnIterator> iterOut
    ) throws Exception {
        ParquetFormatReader reader = new ParquetFormatReader(NO_FOOTER_BYTE_CACHE, blockFactory).withPushedFilter(startsWithPrefixFilter())
            .withIoWatermark(new ParquetIoWatermark(64L * 1024 * 1024));
        List<Long> ids = new ArrayList<>();
        try (
            CloseableIterator<Page> iter = reader.read(
                storage,
                FormatReadContext.builder()
                    .projectedColumns(List.of("id", "payload"))
                    .batchSize(4)
                    .rowLimit(rowLimit)
                    .errorPolicy(errorPolicy)
                    .build()
            )
        ) {
            OptimizedParquetColumnIterator opci = (OptimizedParquetColumnIterator) iter;
            if (iterOut != null) {
                iterOut.set(opci);
            }
            opci.setPrefetchDepth(3);
            if (queuedBeforeOpen != null) {
                opci.refillPrefetchQueue();
                assertEquals(queuedBeforeOpen, opci.pendingPrefetchOrdinals());
            }
            while (iter.hasNext()) {
                Page page = iter.next();
                LongBlock idBlock = page.getBlock(0);
                for (int r = 0; r < page.getPositionCount(); r++) {
                    ids.add(idBlock.getLong(r));
                }
                page.releaseBlocks();
            }
        }
        assertEquals(0, storage.liveAsyncBytes.get());
        return ids;
    }

    /** Four groups of {@link #ALL_MATCH_GROUP_ROWS} rows: {@code id}, {@code k} from {@code keyOf}, and a wide {@code payload}. */
    private static byte[] allMatchFile(IntFunction<String> keyOf) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("k")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("all_match");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        String wide = "x".repeat(2048);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(1)
                .withRowGroupRowCountLimit(ALL_MATCH_GROUP_ROWS)
                .withPageSize(4096)
                .build()
        ) {
            for (int i = 0; i < 4 * ALL_MATCH_GROUP_ROWS; i++) {
                writer.write(factory.newGroup().append("id", (long) i).append("k", keyOf.apply(i)).append("payload", wide + i));
            }
        }
        return out.toByteArray();
    }

    public void testWhereLimitStopsPredicateDecodeInFatFirstGroup() throws Exception {
        byte[] parquetData = createTallFile(2000, 4096, true);
        List<BlockMetaData> blocks = rowGroupsOf(parquetData);
        assertThat(blocks.get(0).getRowCount(), greaterThan(100L));

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        // Not stats-trivial: group max is 1999, so TriviallyPassesChecker cannot skip Phase-1.
        Expression filter = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 1990L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        RecordingStorageObject storage = new RecordingStorageObject(parquetData);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        int rows = 0;
        CloseableIterator<Page> iter = reader.read(
            storage,
            FormatReadContext.builder().projectedColumns(List.of("id", "payload")).batchSize(16).rowLimit(5).build()
        );
        try {
            while (iter.hasNext()) {
                Page page = iter.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            assertThat(rows, equalTo(5));
            assertFalse(iter.hasNext());
            assertThat(storage.liveAsyncBytes.get(), equalTo(0));
        } finally {
            iter.close();
        }
        IndexLayout layout = indexLayout(parquetData);
        long dataBytes = dataGetBytes(storage, parquetData, layout);
        long firstGroupSpan = firstRowGroupSpan(parquetData);
        assertThat(firstGroupSpan, greaterThan(CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP));
        assertThat(
            "Phase-1 LIMIT stop must not fetch the unread tail of the fat first group",
            dataBytes,
            lessThanOrEqualTo(prefixPageBytes(parquetData, 5) + CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP)
        );
    }

    public void testFilteredLimitTwoPhaseClipsPhase2PayloadPages() throws Exception {
        // Non-prefix matches in [0, 30), [100, 160), [200, 250) on 300 rows, LIMIT 60:
        // keeps [0, 30) and [100, 130), requiring page 1 (firstRow=100) while skipping page 2 (firstRow=200).
        String pad = "x".repeat(15_000);
        IntPredicate matches = r -> r < 30 || (r >= 100 && r < 160) || (r >= 200 && r < 250);
        byte[] parquetData = createFilteredLimitFile(300, 100, matches, r -> pad, false);
        List<String> expected = new ArrayList<>(60);
        for (int r = 0; r < 30; r++) {
            expected.add(r + "|" + r + "_" + pad);
        }
        for (int r = 100; r < 130; r++) {
            expected.add(r + "|" + r + "_" + pad);
        }
        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, 300, 60, null, null, null);
        assertEquals(expected, oracle);

        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        List<String> actual = readFiltered(parquetData, true, cols, 300, 60, null, storage, null);
        assertEquals(expected, actual);
        assertPayloadPageFiltering(storage, parquetData, 0, new long[] { 0L, 100L }, 200L);
    }

    public void testFilteredLimitTwoPhaseClipsMultiBatchPhase1() throws Exception {
        assertPayloadFilteredClip(createFilteredLimitFile(1, 500, 150, false), 64, 100);
    }

    public void testFilteredLimitTwoPhaseAllRowsSurviveClip() throws Exception {
        assertPayloadFilteredClip(createFilteredLimitFile(1, 500, 150, false), 120, 100);
    }

    public void testFilteredLimitTwoPhaseAbsentOffsetIndexFullPayloadGet() throws Exception {
        byte[] parquetData = stripOffsetIndex(createFilteredLimitFile(1, 500, 150, false));
        assertThat(indexLayout(parquetData).offsetIndex.length, equalTo(0));
        ParquetIoWatermark watermark = new ParquetIoWatermark(16L * 1024 * 1024);
        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, 200, 100, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        List<String> actual = readFiltered(parquetData, true, cols, 200, 100, watermark, storage, null);
        assertEquals(100, actual.size());
        assertEquals(oracle, actual);
        assertEquals(0L, watermark.used());
        assertFullChunkGet(storage, parquetData, 0, "payload");
    }

    public void testFilteredLimitTwoPhaseIndexedAdmissionFallbackFullFetch() throws Exception {
        long regionSize = detectG1RegionSize();
        assumeTrue(
            "indexed admission fallback requires G1 region half < MAX_MERGED_RANGE_BYTES",
            regionSize > 0 && regionSize / 2 < CoalescedRangeReader.MAX_MERGED_RANGE_BYTES
        );
        long half = regionSize / 2;
        long hBytes = Math.min(regionSize / 4, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP - 64 * 1024);
        long aBytes = Math.max(hBytes + 16 * 1024, half - hBytes + 32 * 1024);
        long bBytes = 32 * 1024;
        long gBytes = Math.min(aBytes + bBytes - hBytes, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP) + 32 * 1024;
        int groups = Math.max(8, (int) (regionSize / (aBytes + hBytes + bBytes + gBytes)) + 4);
        int rowsPerPage = 10;
        int totalRows = groups * 40 + 20;
        int rowLimit = groups * 20;

        byte[] parquetData = createFilteredLimitFile(totalRows, rowsPerPage, r -> {
            if (r < groups * 40) {
                int inGroup = r % 40;
                return inGroup < 10 || (inGroup >= 20 && inGroup < 30);
            }
            return r < groups * 40 + 10;
        }, r -> {
            long bytes;
            if (r < groups * 40) {
                int inGroup = r % 40;
                bytes = inGroup < 10 ? aBytes : (inGroup < 20 ? hBytes : (inGroup < 30 ? bBytes : gBytes));
            } else {
                bytes = 1024;
            }
            return "x".repeat((int) (bytes / rowsPerPage));
        }, false);
        assertThat(indexLayout(parquetData).offsetIndex.length, greaterThan(0));

        long fullCharge;
        long filteredCharge;
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            );
            PreloadedRowGroupMetadata meta = PreloadedRowGroupMetadata.preload(
                reader,
                new RecordingStorageObject(parquetData),
                Set.of(),
                Set.of(),
                Set.of("id", "payload"),
                1,
                blockFactory.breaker()
            )
        ) {
            BlockMetaData block = reader.getRowGroups().get(0);
            WordMask clippedMask = new WordMask();
            clippedMask.reset(totalRows);
            for (int r = 0; r < groups * 40; r++) {
                int inGroup = r % 40;
                if (inGroup < 10 || (inGroup >= 20 && inGroup < 30)) {
                    clippedMask.set(r);
                }
            }
            RowRanges clippedRanges = WordMaskRowRangesConverter.fromWordMask(clippedMask, totalRows);
            assertFalse(clippedRanges.shouldDiscard());
            Set<String> projCols = Set.of("id", "payload");
            fullCharge = ColumnChunkPrefetcher.computePrefetchBytes(block, projCols);
            filteredCharge = ColumnChunkPrefetcher.computePrefetchBytes(
                ColumnChunkPrefetcher.computeFilteredPageRanges(block, clippedRanges, meta, 0, projCols, totalRows)
            );
        }
        assertThat(filteredCharge, greaterThan(fullCharge));

        ParquetIoWatermark watermark = new ParquetIoWatermark(Math.max(64L * 1024 * 1024, (long) groups * 2 * regionSize));
        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, totalRows, rowLimit, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<String> actual = readFiltered(parquetData, true, cols, totalRows, rowLimit, watermark, storage, iterRef);
        assertEquals(rowLimit, actual.size());
        assertEquals(oracle, actual);
        assertEquals(0L, watermark.used());
        assertThat(pageCount(parquetData, 0, "payload"), greaterThan(2));
        assertEquals(1L, iterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertEquals(0L, iterRef.get().phase2TrimGrowths());
        assertFullChunkGet(storage, parquetData, 0, "payload");
    }

    public void testFilteredLimitMixedIndexKeepsBulkOnUnindexedPayloadAndSkipsIdPage() throws Exception {
        // 500 rows in 1 batch, 10 isolated nonmatches in [0, 110) and 25 trailing nonmatches, LIMIT 350.
        // id has 5 indexed 100-row pages while payload has 1 unindexed page: payload must stay bulk-decoded
        // and fully fetched while id skips page 4 (firstRow=400).
        String pad = "x".repeat(9000);
        IntPredicate matches = r -> r < 475 && (r >= 110 || r % 11 != 5);
        byte[] parquetData = createMixedIndexDenseFile(matches, pad);
        assertEquals(5, pageCount(parquetData, 0, "id"));
        assertEquals(0, pageCount(parquetData, 0, "payload"));

        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, 500, 350, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<String> actual = readFiltered(parquetData, true, cols, 500, 350, null, storage, iterRef);
        assertEquals(350, actual.size());
        assertEquals(oracle, actual);
        assertFullChunkGet(storage, parquetData, 0, "payload");
        assertColumnPageFiltering(storage, parquetData, 0, "id", new long[] { 0L }, 400L);
        assertEquals(1L, iterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertEquals(1, iterRef.get().bulkDecodedColumns());
    }

    private int pageCount(byte[] parquetData, int rgIdx, String colPath) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            OffsetIndex oi = reader.readOffsetIndex(columnChunk(parquetData, rgIdx, colPath));
            return oi == null ? 0 : oi.getPageCount();
        }
    }

    public void testFilteredLimitDenseToSparseWithoutOffsetIndexUsesBulkAndFullFetch() throws Exception {
        // 500 rows in 1 batch, 10 isolated nonmatches in [0, 110) and 25 trailing nonmatches, LIMIT 350.
        // Single page per projection column and no OffsetIndex: clipping must preserve dense bulk decode.
        String pad = "x".repeat(9000);
        IntPredicate matches = r -> r < 475 && (r >= 110 || r % 11 != 5);
        byte[] indexedData = createFilteredLimitFile(500, 1000, matches, r -> pad, true);
        assertEquals(1, pageCount(indexedData, 0, "id"));
        assertEquals(1, pageCount(indexedData, 0, "payload"));
        byte[] parquetData = stripOffsetIndex(indexedData);
        assertThat(indexLayout(parquetData).offsetIndex.length, equalTo(0));

        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, 500, 350, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<String> actual = readFiltered(parquetData, true, cols, 500, 350, null, storage, iterRef);
        assertEquals(350, actual.size());
        assertEquals(oracle, actual);
        assertFullChunkGet(storage, parquetData, 0, "id");
        assertFullChunkGet(storage, parquetData, 0, "payload");
        assertEquals(1L, iterRef.get().twoPhaseRowGroupsFullProjectionFetch());
        assertEquals(0L, iterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertThat(iterRef.get().bulkDecodedColumns(), greaterThan(0));
    }

    public void testFilteredLimitDenseMalformedProjectionOffsetIndexFallsBackAndReleasesBreaker() throws Exception {
        // 500 rows in 1 batch, 465 survivors, LIMIT 350, valid page bytes, 1 unindexed payload page,
        // and malformed id OffsetIndex starting at row -1. Must preserve dense full-chunk fallback,
        // match oracle, and release compacted predicate blocks.
        String pad = "x".repeat(9000);
        IntPredicate matches = r -> r < 475 && (r >= 110 || r % 11 != 5);
        byte[] validMixed = createMixedIndexDenseFile(matches, pad);
        byte[] parquetData = withMalformedIdOffsetIndex(validMixed, -1L, 400L);

        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(stripOffsetIndex(parquetData), false, cols, 500, 350, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<String> actual = readFiltered(parquetData, true, cols, 500, 350, null, storage, iterRef);
        assertEquals(350, actual.size());
        assertEquals(oracle, actual);
        assertFullChunkGet(storage, parquetData, 0, "id");
        assertFullChunkGet(storage, parquetData, 0, "payload");
        assertEquals(1L, iterRef.get().twoPhaseRowGroupsFullProjectionFetch());
        assertEquals(0L, iterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertEquals(2, iterRef.get().bulkDecodedColumns());

        // Positive first-page start (row 20) with LIMIT 10 (cut=12 < 20) must also fall back to the
        // unclipped dense path and match unclipped row parity.
        byte[] positiveFirstData = withMalformedIdOffsetIndex(validMixed, 20L, 400L);
        AtomicReference<OptimizedParquetColumnIterator> unclippedPosIterRef = new AtomicReference<>();
        List<String> unclippedPositive = readFiltered(
            stripOffsetIndex(positiveFirstData),
            true,
            cols,
            500,
            10,
            null,
            null,
            unclippedPosIterRef
        );
        RecordingStorageObject posStorage = new RecordingStorageObject(positiveFirstData, true);
        AtomicReference<OptimizedParquetColumnIterator> posIterRef = new AtomicReference<>();
        List<String> actualPositive = readFiltered(positiveFirstData, true, cols, 500, 10, null, posStorage, posIterRef);
        assertEquals(10, actualPositive.size());
        assertEquals(unclippedPositive, actualPositive);
        assertFullChunkGet(posStorage, positiveFirstData, 0, "id");
        assertFullChunkGet(posStorage, positiveFirstData, 0, "payload");
        assertEquals(1L, posIterRef.get().twoPhaseRowGroupsFullProjectionFetch());
        assertEquals(0L, posIterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertEquals(unclippedPosIterRef.get().bulkDecodedColumns(), posIterRef.get().bulkDecodedColumns());

        // Single-page malformed id OffsetIndex alongside valid multi-page payload must also be
        // validated and block clipping rather than being skipped by pageCount <= 1.
        byte[] validAllMulti = createFilteredLimitFile(500, 100, matches, r -> pad, false);
        byte[] badSinglePage = withMalformedIdOffsetIndex(validAllMulti, 20L);
        AtomicReference<OptimizedParquetColumnIterator> unclippedSingleIterRef = new AtomicReference<>();
        List<String> unclippedSingle = readFiltered(
            stripOffsetIndex(badSinglePage),
            true,
            cols,
            500,
            10,
            null,
            null,
            unclippedSingleIterRef
        );
        RecordingStorageObject singleStorage = new RecordingStorageObject(badSinglePage, true);
        AtomicReference<OptimizedParquetColumnIterator> singleIterRef = new AtomicReference<>();
        List<String> actualSingle = readFiltered(badSinglePage, true, cols, 500, 10, null, singleStorage, singleIterRef);
        assertEquals(10, actualSingle.size());
        assertEquals(unclippedSingle, actualSingle);
        assertFullChunkGet(singleStorage, badSinglePage, 0, "id");
        assertFullChunkGet(singleStorage, badSinglePage, 0, "payload");
        assertEquals(1L, singleIterRef.get().twoPhaseRowGroupsFullProjectionFetch());
        assertEquals(0L, singleIterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertEquals(unclippedSingleIterRef.get().bulkDecodedColumns(), singleIterRef.get().bulkDecodedColumns());

        assertFalse(OptimizedParquetColumnIterator.isValidOffsetIndex(offsetIndexOf(), 500L));
        assertFalse(OptimizedParquetColumnIterator.isValidOffsetIndex(offsetIndexOf(0L, 0L), 500L));
        assertFalse(OptimizedParquetColumnIterator.isValidOffsetIndex(offsetIndexOf(0L, 500L), 500L));
        assertFalse(OptimizedParquetColumnIterator.isValidOffsetIndex(offsetIndexOf(20L), 500L));
        assertTrue(OptimizedParquetColumnIterator.isValidOffsetIndex(offsetIndexOf(0L), 500L));
        assertTrue(OptimizedParquetColumnIterator.isValidOffsetIndex(offsetIndexOf(0L, 100L), 500L));
    }

    private static OffsetIndex offsetIndexOf(long... firstRows) {
        return new OffsetIndex() {
            @Override
            public int getPageCount() {
                return firstRows.length;
            }

            @Override
            public long getOffset(int pageIndex) {
                return pageIndex * 100L;
            }

            @Override
            public int getCompressedPageSize(int pageIndex) {
                return 100;
            }

            @Override
            public long getFirstRowIndex(int pageIndex) {
                return firstRows[pageIndex];
            }
        };
    }

    public void testFilteredLimitTwoPhaseSparseBaselineAdmissionFallbackKeepsBulkAndFullFetch() throws Exception {
        long regionSize = detectG1RegionSize();
        assumeTrue(
            "indexed admission fallback requires G1 region half < MAX_MERGED_RANGE_BYTES",
            regionSize > 0 && regionSize / 2 < CoalescedRangeReader.MAX_MERGED_RANGE_BYTES
        );
        long half = regionSize / 2;
        long hBytes = Math.min(regionSize / 4, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP - 64 * 1024);
        long aBytes = Math.max(hBytes + 16 * 1024, half - hBytes + 32 * 1024);
        long bBytes = 32 * 1024;
        long gBytes = Math.min(aBytes + bBytes - hBytes, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP) + 32 * 1024;
        int groups = Math.max(8, (int) (regionSize / (aBytes + hBytes + bBytes + gBytes)) + 4);
        int rowsPerPage = 10;
        int totalRows = groups * 40 + 20;
        int rowLimit = groups * 20;

        IntPredicate matches = r -> {
            if (r < groups * 40) {
                int inGroup = r % 40;
                return inGroup < 10 || (inGroup >= 20 && inGroup < 30);
            }
            return r < groups * 40 + 10;
        };
        IntFunction<String> padFn = r -> {
            long bytes;
            if (r < groups * 40) {
                int inGroup = r % 40;
                bytes = inGroup < 10 ? aBytes : (inGroup < 20 ? hBytes : (inGroup < 30 ? bBytes : gBytes));
            } else {
                bytes = 1024;
            }
            return "x".repeat((int) (bytes / rowsPerPage));
        };
        // Payload has 10-row pages (G1 admission fallback), while id has 40-row pages so every id
        // page overlaps unclipped; clipping removes only id's tail page [groups*40, totalRows).
        byte[] payloadMulti = createFilteredLimitFile(totalRows, rowsPerPage, matches, padFn, false);
        byte[] idCoarse = createFilteredLimitFile(totalRows, 40, matches, padFn, false);
        byte[] parquetData = replaceColumnChunk(payloadMulti, idCoarse, "id", true);
        assertThat(pageCount(parquetData, 0, "payload"), greaterThan(2));
        assertEquals(groups + 1, pageCount(parquetData, 0, "id"));

        long fullCharge;
        long clippedCharge;
        long unclippedCharge;
        long clippedMergedBytes;
        long unclippedMergedBytes;
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            );
            PreloadedRowGroupMetadata meta = PreloadedRowGroupMetadata.preload(
                reader,
                new RecordingStorageObject(parquetData),
                Set.of(),
                Set.of(),
                Set.of("id", "payload"),
                1,
                blockFactory.breaker()
            )
        ) {
            BlockMetaData block = reader.getRowGroups().get(0);
            WordMask clippedMask = new WordMask();
            clippedMask.reset(totalRows);
            WordMask unclippedMask = new WordMask();
            unclippedMask.reset(totalRows);
            for (int r = 0; r < totalRows; r++) {
                if (matches.test(r)) {
                    unclippedMask.set(r);
                    if (r < groups * 40) {
                        clippedMask.set(r);
                    }
                }
            }
            RowRanges clippedRanges = WordMaskRowRangesConverter.fromWordMask(clippedMask, totalRows);
            RowRanges unclippedRanges = WordMaskRowRangesConverter.fromWordMask(unclippedMask, totalRows);
            assertFalse(clippedRanges.shouldDiscard());
            assertFalse(unclippedRanges.shouldDiscard());
            Set<String> projCols = Set.of("id", "payload");
            fullCharge = ColumnChunkPrefetcher.computePrefetchBytes(block, projCols);
            List<CoalescedRangeReader.ByteRange> clippedPageRanges = ColumnChunkPrefetcher.computeFilteredPageRanges(
                block,
                clippedRanges,
                meta,
                0,
                projCols,
                totalRows
            );
            List<CoalescedRangeReader.ByteRange> unclippedPageRanges = ColumnChunkPrefetcher.computeFilteredPageRanges(
                block,
                unclippedRanges,
                meta,
                0,
                projCols,
                totalRows
            );
            clippedCharge = ColumnChunkPrefetcher.computePrefetchBytes(clippedPageRanges);
            unclippedCharge = ColumnChunkPrefetcher.computePrefetchBytes(unclippedPageRanges);
            clippedMergedBytes = ColumnChunkPrefetcher.computeMergedRangeBytes(clippedPageRanges);
            unclippedMergedBytes = ColumnChunkPrefetcher.computeMergedRangeBytes(unclippedPageRanges);
            long decodeBytes = ParquetDecodeWorkingSet.estimateBytes(block, projCols);
            long fullAdmitBytes = ParquetDecodeWorkingSet.admitTotal(fullCharge, decodeBytes);
            assertNull(
                OptimizedParquetColumnIterator.phase2FetchRanges(
                    clippedRanges,
                    ParquetDecodeWorkingSet.admitTotal(clippedCharge, decodeBytes),
                    fullAdmitBytes
                )
            );
            assertNull(
                OptimizedParquetColumnIterator.phase2FetchRanges(
                    unclippedRanges,
                    ParquetDecodeWorkingSet.admitTotal(unclippedCharge, decodeBytes),
                    fullAdmitBytes
                )
            );
        }
        assertThat(clippedCharge, greaterThan(fullCharge));
        assertThat(unclippedCharge, greaterThan(fullCharge));
        assertThat(unclippedMergedBytes, greaterThan(clippedMergedBytes));

        ParquetIoWatermark watermark = new ParquetIoWatermark(Math.max(64L * 1024 * 1024, (long) groups * 2 * regionSize));
        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, totalRows, rowLimit, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<String> actual = readFiltered(parquetData, true, cols, totalRows, rowLimit, watermark, storage, iterRef);
        assertEquals(rowLimit, actual.size());
        assertEquals(oracle, actual);
        assertEquals(0L, watermark.used());
        assertEquals(1L, iterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertEquals(0L, iterRef.get().phase2TrimGrowths());
        assertFullChunkGet(storage, parquetData, 0, "id");
        assertFullChunkGet(storage, parquetData, 0, "payload");
        assertEquals(1, iterRef.get().bulkDecodedColumns());
    }

    public void testFilteredLimitAdjacentProjectionChunksPreserveBulkAndGet() throws Exception {
        // Schema order k | id | payload: id (5 indexed 100-row pages) immediately precedes 1-page unindexed payload.
        // Coalescing fills the 100-row id tail hole anyway, so clip must stay on the original full-chunk bulk path.
        String pad = "x".repeat(9000);
        IntPredicate matches = r -> r < 475 && (r >= 110 || r % 11 != 5);
        byte[] parquetData = createMixedIndexDenseFile(matches, pad, true);
        assertEquals(5, pageCount(parquetData, 0, "id"));
        assertEquals(0, pageCount(parquetData, 0, "payload"));
        ColumnChunkMetaData idCol = columnChunk(parquetData, 0, "id");
        ColumnChunkMetaData payloadCol = columnChunk(parquetData, 0, "payload");
        assertEquals(idCol.getStartingPos() + idCol.getTotalSize(), payloadCol.getStartingPos());

        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, 500, 350, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<String> actual = readFiltered(parquetData, true, cols, 500, 350, null, storage, iterRef);
        assertEquals(350, actual.size());
        assertEquals(oracle, actual);

        RecordingStorageObject baselineStorage = new RecordingStorageObject(stripOffsetIndex(parquetData), true);
        List<String> baseline = readFiltered(stripOffsetIndex(parquetData), true, cols, 500, 350, null, baselineStorage, null);
        assertEquals(baseline, actual);
        assertEquals(projectionGets(parquetData, baselineStorage), projectionGets(parquetData, storage));
        assertFullChunkGet(storage, parquetData, 0, "id");
        assertFullChunkGet(storage, parquetData, 0, "payload");
        assertEquals(1L, iterRef.get().twoPhaseRowGroupsFullProjectionFetch());
        assertEquals(0L, iterRef.get().twoPhaseRowGroupsWithPageSkipping());
        assertEquals(2, iterRef.get().bulkDecodedColumns());
    }

    public void testFilteredLimitWithListProjectionMatchesOracle() throws Exception {
        byte[] parquetData = createFilteredLimitFile(1, 500, 150, true);
        List<String> cols = List.of("id", "k", "payload", "tags");
        List<String> oracle = readFiltered(parquetData, false, cols, 200, 100, null, null, null);
        List<String> actual = readFiltered(parquetData, true, cols, 200, 100, null, null, null);
        assertEquals(100, actual.size());
        assertEquals(oracle, actual);
    }

    public void testFilteredLimitMultiRowGroupShortfallAndClip() throws Exception {
        // RG0: 50 survivors; RG1: 0 survivors (min/max span "prefix"); RG2: 450 survivors clipped to 350.
        byte[] parquetData = createFilteredLimitFile(3, 600, -1, false);
        List<String> oracle = readFiltered(parquetData, false, List.of("id", "k", "payload"), 500, 400, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        List<String> actual = readFiltered(parquetData, true, List.of("id", "k", "payload"), 500, 400, null, storage, null);
        assertEquals(400, actual.size());
        assertEquals(oracle, actual);
        assertTrue(actual.get(49).startsWith("49|") && actual.get(50).startsWith("1200|"));
        assertTrue(actual.get(399).startsWith("1549|"));
        assertPayloadPageFiltering(storage, parquetData, 2, new long[0], 350L);
    }

    private void assertPayloadFilteredClip(byte[] parquetData, int batchSize, int rowLimit) throws Exception {
        List<String> cols = List.of("id", "k", "payload");
        List<String> oracle = readFiltered(parquetData, false, cols, batchSize, rowLimit, null, null, null);
        RecordingStorageObject storage = new RecordingStorageObject(parquetData, true);
        List<String> actual = readFiltered(parquetData, true, cols, batchSize, rowLimit, null, storage, null);
        assertEquals(rowLimit, actual.size());
        assertEquals(oracle, actual);
        assertPayloadPageFiltering(storage, parquetData, 0, new long[] { 0L }, rowLimit);
    }

    private List<String> readFiltered(
        byte[] parquetData,
        boolean nativeAsync,
        List<String> cols,
        int batchSize,
        int rowLimit,
        ParquetIoWatermark watermark,
        RecordingStorageObject storageOut,
        AtomicReference<OptimizedParquetColumnIterator> iterOut
    ) throws Exception {
        RecordingStorageObject storage = storageOut != null ? storageOut : new RecordingStorageObject(parquetData, nativeAsync);
        LimitedBreaker breaker = new LimitedBreaker("filtered-limit-clip", ByteSizeValue.ofMb(64));
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(NO_FOOTER_BYTE_CACHE, trackingFactory).withPushedFilter(
            startsWithPrefixFilter()
        ).withIoWatermark(watermark != null ? watermark : new ParquetIoWatermark(64L * 1024 * 1024));
        List<String> rows = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        try (
            CloseableIterator<Page> iter = reader.read(
                storage,
                FormatReadContext.builder().projectedColumns(cols).batchSize(batchSize).rowLimit(rowLimit).build()
            )
        ) {
            if (iterOut != null && iter instanceof OptimizedParquetColumnIterator opt) {
                iterOut.set(opt);
            }
            while (iter.hasNext()) {
                Page page = iter.next();
                LongBlock idBlock = page.getBlock(0);
                BytesRefBlock payloadBlock = page.getBlock(2);
                LongBlock tagsBlock = cols.size() > 3 ? page.getBlock(3) : null;
                for (int r = 0; r < page.getPositionCount(); r++) {
                    String payload = payloadBlock.getBytesRef(payloadBlock.getFirstValueIndex(r), scratch).utf8ToString();
                    StringBuilder sb = new StringBuilder().append(idBlock.getLong(r)).append('|').append(payload);
                    if (tagsBlock != null) {
                        int first = tagsBlock.getFirstValueIndex(r);
                        for (int v = 0; v < tagsBlock.getValueCount(r); v++) {
                            sb.append(',').append(tagsBlock.getLong(first + v));
                        }
                    }
                    rows.add(sb.toString());
                }
                page.releaseBlocks();
            }
        }
        assertEquals(0, storage.liveAsyncBytes.get());
        assertEquals(0L, breaker.getUsed());
        return rows;
    }

    private static ParquetPushedExpressions startsWithPrefixFilter() {
        ReferenceAttribute kAttr = new ReferenceAttribute(Source.EMPTY, "k", DataType.KEYWORD);
        return new ParquetPushedExpressions(
            List.of(new StartsWith(Source.EMPTY, kAttr, new Literal(Source.EMPTY, new BytesRef("prefix"), DataType.KEYWORD)))
        );
    }

    private static long detectG1RegionSize() {
        JvmInfo info = JvmInfo.jvmInfo();
        if ("true".equals(info.useG1GC()) == false) {
            return 0L;
        }
        long reported = info.getG1RegionSize();
        return reported > 0 ? reported : G1OverLimitStrategy.fallbackRegionSize(info);
    }

    private void assertFullChunkGet(RecordingStorageObject storage, byte[] parquetData, int rgIdx, String colPath) throws IOException {
        ColumnChunkMetaData col = columnChunk(parquetData, rgIdx, colPath);
        long chunkStart = col.getStartingPos(), chunkEnd = chunkStart + col.getTotalSize();
        boolean sawFull = false;
        for (long[] get : storage.gets) {
            if (isFooterGet(get[0], get[1], parquetData) == false && get[0] <= chunkStart && get[0] + get[1] >= chunkEnd) {
                sawFull = true;
                break;
            }
        }
        assertTrue("expected full-chunk GET for column " + colPath, sawFull);
    }

    private ColumnChunkMetaData columnChunk(byte[] parquetData, int rgIdx, String colPath) throws IOException {
        for (ColumnChunkMetaData c : rowGroupsOf(parquetData).get(rgIdx).getColumns()) {
            if (colPath.equals(c.getPath().toDotString())) {
                return c;
            }
        }
        throw new AssertionError("missing column " + colPath);
    }

    private void assertPayloadPageFiltering(
        RecordingStorageObject storage,
        byte[] parquetData,
        int rgIdx,
        long[] requiredPageFirstRows,
        long firstExcludedRow
    ) throws IOException {
        assertColumnPageFiltering(storage, parquetData, rgIdx, "payload", requiredPageFirstRows, firstExcludedRow);
    }

    private void assertColumnPageFiltering(
        RecordingStorageObject storage,
        byte[] parquetData,
        int rgIdx,
        String colPath,
        long[] requiredPageFirstRows,
        long firstExcludedRow
    ) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            ColumnChunkMetaData col = columnChunk(parquetData, rgIdx, colPath);
            OffsetIndex oi = reader.readOffsetIndex(col);
            assertThat(oi.getPageCount(), greaterThan(2));
            long chunkStart = col.getStartingPos(), chunkEnd = chunkStart + col.getTotalSize();
            boolean[] sawRequired = new boolean[requiredPageFirstRows.length];
            for (long[] get : storage.gets) {
                if (isFooterGet(get[0], get[1], parquetData)) {
                    continue;
                }
                long getEnd = get[0] + get[1];
                for (int p = 0; p < oi.getPageCount(); p++) {
                    long firstRow = oi.getFirstRowIndex(p);
                    long pStart = oi.getOffset(p), pEnd = pStart + oi.getCompressedPageSize(p);
                    for (int r = 0; r < requiredPageFirstRows.length; r++) {
                        if (firstRow == requiredPageFirstRows[r]
                            && get[0] < pEnd
                            && getEnd > pStart
                            && (get[0] <= chunkStart && getEnd >= chunkEnd) == false) {
                            sawRequired[r] = true;
                        }
                    }
                    if (firstRow >= firstExcludedRow) {
                        assertFalse("unexpected GET overlapping excluded " + colPath + " page " + p, get[0] < pEnd && getEnd > pStart);
                    }
                }
            }
            for (int r = 0; r < requiredPageFirstRows.length; r++) {
                assertTrue(
                    "expected page-filtered GET covering " + colPath + " page with firstRow=" + requiredPageFirstRows[r],
                    sawRequired[r]
                );
            }
            assertTrue(
                "fixture must have " + colPath + " page at or after row " + firstExcludedRow,
                oi.getFirstRowIndex(oi.getPageCount() - 1) >= firstExcludedRow
            );
        }
    }

    private byte[] createMixedIndexDenseFile(IntPredicate matches, String pad) throws IOException {
        return createMixedIndexDenseFile(matches, pad, false);
    }

    private byte[] createMixedIndexDenseFile(IntPredicate matches, String pad, boolean kFirst) throws IOException {
        byte[] multiPage = createFilteredLimitFile(500, 100, matches, r -> pad, false, kFirst);
        byte[] singlePage = createFilteredLimitFile(500, 1000, matches, r -> pad, true, kFirst);
        assertEquals(1, pageCount(singlePage, 0, "payload"));
        return replaceColumnChunk(multiPage, singlePage, "payload", false);
    }

    private byte[] replaceColumnChunk(byte[] baseBytes, byte[] donorBytes, String targetColumn, boolean keepDonorIndexes)
        throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ParquetStorageObjectAdapter baseAdapter = new ParquetStorageObjectAdapter(
            new RecordingStorageObject(baseBytes),
            footerByteCache,
            blockFactory.breaker()
        );
        ParquetStorageObjectAdapter donorAdapter = new ParquetStorageObjectAdapter(
            new RecordingStorageObject(donorBytes),
            footerByteCache,
            blockFactory.breaker()
        );
        try (
            ParquetFileReader baseReader = ParquetFileReader.open(baseAdapter, options);
            ParquetFileReader donorReader = ParquetFileReader.open(donorAdapter, options);
            SeekableInputStream baseStream = baseAdapter.newStream();
            SeekableInputStream donorStream = donorAdapter.newStream()
        ) {
            MessageType schema = baseReader.getFooter().getFileMetaData().getSchema();
            BlockMetaData baseBlock = baseReader.getRowGroups().get(0);
            BlockMetaData donorBlock = donorReader.getRowGroups().get(0);
            ParquetFileWriter writer = new ParquetFileWriter(
                createOutputFile(out),
                schema,
                ParquetFileWriter.Mode.OVERWRITE,
                128L * 1024 * 1024,
                0
            );
            writer.start();
            writer.startBlock(baseBlock.getRowCount());
            for (ColumnChunkMetaData col : baseBlock.getColumns()) {
                String path = col.getPath().toDotString();
                ColumnDescriptor desc = schema.getColumnDescription(col.getPath().toArray());
                if (targetColumn.equals(path)) {
                    ColumnChunkMetaData donorCol = donorBlock.getColumns()
                        .stream()
                        .filter(c -> targetColumn.equals(c.getPath().toDotString()))
                        .findFirst()
                        .orElseThrow();
                    writer.appendColumnChunk(
                        desc,
                        donorStream,
                        donorCol,
                        null,
                        keepDonorIndexes ? donorReader.readColumnIndex(donorCol) : null,
                        keepDonorIndexes ? donorReader.readOffsetIndex(donorCol) : null
                    );
                } else {
                    writer.appendColumnChunk(desc, baseStream, col, null, baseReader.readColumnIndex(col), baseReader.readOffsetIndex(col));
                }
            }
            writer.endBlock();
            writer.end(Map.of());
        }
        return out.toByteArray();
    }

    private byte[] createFilteredLimitFile(
        int rowCount,
        int pageRowCountLimit,
        IntPredicate matches,
        IntFunction<String> padFn,
        boolean singlePage
    ) throws IOException {
        return createFilteredLimitFile(rowCount, pageRowCountLimit, matches, padFn, singlePage, false);
    }

    private byte[] createFilteredLimitFile(
        int rowCount,
        int pageRowCountLimit,
        IntPredicate matches,
        IntFunction<String> padFn,
        boolean singlePage,
        boolean kFirst
    ) throws IOException {
        Types.GroupBuilder<MessageType> builder = Types.buildMessage();
        if (kFirst) {
            builder = builder.required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("k")
                .required(PrimitiveType.PrimitiveTypeName.INT64)
                .named("id");
        } else {
            builder = builder.required(PrimitiveType.PrimitiveTypeName.INT64)
                .named("id")
                .required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("k");
        }
        MessageType schema = builder.required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("filtered_limit_schema");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(128L * 1024 * 1024)
                .withRowGroupRowCountLimit(rowCount + 1)
                .withPageSize(singlePage ? 64 * 1024 * 1024 : 32 * 1024 * 1024)
                .withPageRowCountLimit(pageRowCountLimit)
                .withMinRowCountForPageSizeCheck(1)
                .build()
        ) {
            for (int r = 0; r < rowCount; r++) {
                String k = matches.test(r) ? "prefix_" + r : (r % 2 == 0 ? "other_" + r : "zzz_" + r);
                Group g = groupFactory.newGroup();
                g.add("id", (long) r);
                g.add("k", k);
                g.add("payload", r + "_" + padFn.apply(r));
                writer.write(g);
            }
        }
        byte[] data = outputStream.toByteArray();
        assertThat(data.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        return data;
    }

    private byte[] createFilteredLimitFile(int rowGroups, int rowsPerGroup, int matchingPerGroup, boolean withList) throws IOException {
        Types.GroupBuilder<MessageType> schemaBuilder = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("k")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload");
        MessageType schema = withList
            ? schemaBuilder.optionalGroup()
                .as(LogicalTypeAnnotation.listType())
                .repeatedGroup()
                .optional(PrimitiveType.PrimitiveTypeName.INT64)
                .named("element")
                .named("list")
                .named("tags")
                .named("filtered_limit_schema")
            : schemaBuilder.named("filtered_limit_schema");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        String pad = "x".repeat(9000);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64L * 1024 * 1024)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageSize(2 * 1024 * 1024)
                .withPageRowCountLimit(100)
                .build()
        ) {
            for (int rg = 0; rg < rowGroups; rg++) {
                int matches = matchingPerGroup >= 0 ? matchingPerGroup : (rg == 0 ? 50 : (rg == 1 ? 0 : 450));
                for (int r = 0; r < rowsPerGroup; r++) {
                    long id = (long) rg * rowsPerGroup + r;
                    String k = r < matches ? "prefix_" + id : (r % 2 == 0 ? "other_" + id : "zzz_" + id);
                    Group g = groupFactory.newGroup();
                    g.add("id", id);
                    g.add("k", k);
                    g.add("payload", id + "_" + pad);
                    if (withList) {
                        Group tags = g.addGroup("tags");
                        tags.addGroup("list").add("element", id);
                        tags.addGroup("list").add("element", id + 1);
                    }
                    writer.write(g);
                }
            }
        }
        byte[] data = outputStream.toByteArray();
        assertThat(data.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        return data;
    }

    private static byte[] stripOffsetIndex(byte[] parquetBytes) throws IOException {
        int len = parquetBytes.length;
        int footerLen = ByteBuffer.wrap(parquetBytes, len - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        int footerStart = len - 8 - footerLen;
        FileMetaData thriftMeta;
        try (var in = new ByteArrayInputStream(parquetBytes, footerStart, footerLen)) {
            thriftMeta = Util.readFileMetaData(in);
        }
        for (RowGroup rowGroup : thriftMeta.getRow_groups()) {
            for (ColumnChunk cc : rowGroup.getColumns()) {
                cc.unsetOffset_index_offset();
                cc.unsetOffset_index_length();
            }
        }
        ByteArrayOutputStream newFooterBuf = new ByteArrayOutputStream();
        Util.writeFileMetaData(thriftMeta, newFooterBuf);
        byte[] newFooter = newFooterBuf.toByteArray();
        ByteArrayOutputStream result = new ByteArrayOutputStream(footerStart + newFooter.length + 8);
        result.write(parquetBytes, 0, footerStart);
        result.write(newFooter);
        result.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(newFooter.length).array());
        result.write(parquetBytes, len - 4, 4);
        return result.toByteArray();
    }

    private static byte[] withMalformedIdOffsetIndex(byte[] parquetBytes, long... pageFirstRows) throws IOException {
        int len = parquetBytes.length;
        int footerLen = ByteBuffer.wrap(parquetBytes, len - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        int footerStart = len - 8 - footerLen;
        FileMetaData thriftMeta;
        try (var in = new ByteArrayInputStream(parquetBytes, footerStart, footerLen)) {
            thriftMeta = Util.readFileMetaData(in);
        }
        ColumnChunk idChunk = thriftMeta.getRow_groups()
            .get(0)
            .getColumns()
            .stream()
            .filter(c -> List.of("id").equals(c.getMeta_data().getPath_in_schema()))
            .findFirst()
            .orElseThrow();
        org.apache.parquet.format.OffsetIndex oi;
        try (var in = new ByteArrayInputStream(parquetBytes, (int) idChunk.getOffset_index_offset(), idChunk.getOffset_index_length())) {
            oi = Util.readOffsetIndex(in);
        }
        List<PageLocation> locs = oi.getPage_locations();
        List<PageLocation> malformed = new ArrayList<>(pageFirstRows.length);
        for (int i = 0; i < pageFirstRows.length; i++) {
            malformed.add(locs.get(Math.min(i, locs.size() - 1)).deepCopy().setFirst_row_index(pageFirstRows[i]));
        }
        oi.setPage_locations(malformed);
        ByteArrayOutputStream newOiBuf = new ByteArrayOutputStream();
        Util.writeOffsetIndex(oi, newOiBuf);
        byte[] newOi = newOiBuf.toByteArray();
        idChunk.setOffset_index_offset(footerStart);
        idChunk.setOffset_index_length(newOi.length);

        ByteArrayOutputStream newFooterBuf = new ByteArrayOutputStream();
        Util.writeFileMetaData(thriftMeta, newFooterBuf);
        byte[] newFooter = newFooterBuf.toByteArray();
        ByteArrayOutputStream result = new ByteArrayOutputStream(footerStart + newOi.length + newFooter.length + 8);
        result.write(parquetBytes, 0, footerStart);
        result.write(newOi);
        result.write(newFooter);
        result.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(newFooter.length).array());
        result.write(parquetBytes, len - 4, 4);
        return result.toByteArray();
    }

    private List<String> projectionGets(byte[] parquetData, RecordingStorageObject storage) throws IOException {
        ColumnChunkMetaData idCol = columnChunk(parquetData, 0, "id");
        ColumnChunkMetaData payloadCol = columnChunk(parquetData, 0, "payload");
        long projStart = Math.min(idCol.getStartingPos(), payloadCol.getStartingPos());
        long projEnd = Math.max(idCol.getStartingPos() + idCol.getTotalSize(), payloadCol.getStartingPos() + payloadCol.getTotalSize());
        List<String> gets = new ArrayList<>();
        for (long[] get : storage.gets) {
            if (isFooterGet(get[0], get[1], parquetData) == false && get[0] < projEnd && get[0] + get[1] > projStart) {
                gets.add(get[0] + ":" + get[1]);
            }
        }
        return gets;
    }

    /**
     * A narrow projection over a wide row group reads at most twice the projected bytes: the wide column between
     * projected ones is skipped, while a hole no larger than what is read around it still shares a GET.
     */
    public void testNarrowProjectionReadsAtMostTwiceProjectedBytes() throws Exception {
        byte[] parquetData = createInterleavedFile(500);
        assertThat(parquetData.length, greaterThan(ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES));
        List<BlockMetaData> blocks = rowGroupsOf(parquetData);
        assertThat(blocks.size(), greaterThan(1));
        Set<String> projection = Set.of("a", "b", "c");
        long useful = 0;
        long unbounded = 0;
        for (BlockMetaData block : blocks) {
            List<CoalescedRangeReader.ByteRange> chunks = new ArrayList<>();
            for (ColumnChunkMetaData col : block.getColumns()) {
                if (projection.contains(col.getPath().toDotString())) {
                    chunks.add(new CoalescedRangeReader.ByteRange(col.getStartingPos(), col.getTotalSize()));
                    useful += col.getTotalSize();
                }
            }
            for (var merged : CoalescedRangeReader.mergeRanges(chunks, CoalescedRangeReader.DEFAULT_MAX_COALESCE_GAP)) {
                unbounded += merged.length();
            }
        }
        assertThat("the plain gap rule must over-read this layout", unbounded, greaterThan(2 * useful));

        IndexLayout layout = indexLayout(parquetData);
        for (boolean nativeAsync : new boolean[] { true, false }) {
            RecordingStorageObject storage = new RecordingStorageObject(parquetData, nativeAsync);
            int rows = 0;
            try (
                CloseableIterator<Page> iter = new ParquetFormatReader(NO_FOOTER_BYTE_CACHE, blockFactory).read(
                    storage,
                    FormatReadContext.of(List.of("a", "b", "c"), 64)
                )
            ) {
                while (iter.hasNext()) {
                    Page page = iter.next();
                    rows += page.getPositionCount();
                    page.releaseBlocks();
                }
            }
            assertThat(rows, equalTo(500));
            long dataBytes = dataGetBytes(storage, parquetData, layout);
            assertThat("the hole between b and c is small enough to share their GET", dataBytes, greaterThan(useful));
            assertThat(dataBytes, lessThanOrEqualTo(2 * useful));
        }
    }

    private static MessageType threeColumnSchema() {
        return Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("a")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("b")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("c")
            .named("schema");
    }

    private static long dataGetBytes(RecordingStorageObject storage, byte[] data, IndexLayout layout) {
        long bytes = 0;
        for (long[] get : storage.gets) {
            if (isFooterGet(get[0], get[1], data) || overlapsAny(get[0], get[1], layout.all())) {
                continue;
            }
            bytes += get[1];
        }
        return bytes;
    }

    private static long indexGetCount(RecordingStorageObject storage, IndexLayout layout, long fileLength) {
        long count = 0;
        for (long[] get : storage.gets) {
            if (isFooterTailGet(get[0], get[1], fileLength)) {
                continue;
            }
            if (overlapsAny(get[0], get[1], layout.all())) {
                count++;
            }
        }
        return count;
    }

    private static long footerTailGetCount(RecordingStorageObject storage, long fileLength) {
        long count = 0;
        for (long[] get : storage.gets) {
            if (isFooterTailGet(get[0], get[1], fileLength)) {
                count++;
            }
        }
        return count;
    }

    private static boolean isFooterTailGet(long offset, long length, long fileLength) {
        long expectedStart = Math.max(0L, fileLength - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES);
        return offset == expectedStart && offset + length == fileLength;
    }

    private List<BlockMetaData> rowGroupsOf(byte[] parquetData) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            return List.copyOf(reader.getRowGroups());
        }
    }

    private static boolean getsOverlapRowGroupsFrom(RecordingStorageObject storage, List<BlockMetaData> blocks, int fromRg, byte[] data) {
        for (long[] get : storage.gets) {
            if (isFooterGet(get[0], get[1], data)) {
                continue;
            }
            long getEnd = get[0] + get[1];
            for (int rg = fromRg; rg < blocks.size(); rg++) {
                for (ColumnChunkMetaData col : blocks.get(rg).getColumns()) {
                    long start = col.getStartingPos();
                    long end = start + col.getTotalSize();
                    if (get[0] < end && getEnd > start) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static void assertNoGetsOverlapRowGroupsFrom(
        RecordingStorageObject storage,
        List<BlockMetaData> blocks,
        int fromRg,
        byte[] data
    ) {
        assertFalse(
            "LIMIT must not GET later row-group chunks from [" + fromRg + "]",
            getsOverlapRowGroupsFrom(storage, blocks, fromRg, data)
        );
    }

    private static boolean isFooterGet(long offset, long length, byte[] data) {
        long start = footerStart(data);
        return offset < data.length && offset + length > start;
    }

    private static long footerStart(byte[] data) {
        int footerLength = ByteBuffer.wrap(data, data.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        return data.length - 8L - footerLength;
    }

    private long prefixPageBytes(byte[] parquetData, int rowLimit) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            long bytes = 0;
            long remaining = rowLimit;
            for (BlockMetaData block : reader.getRowGroups()) {
                if (remaining <= 0) {
                    break;
                }
                long rgRows = block.getRowCount();
                long end = Math.min(remaining, rgRows);
                for (ColumnChunkMetaData col : block.getColumns()) {
                    OffsetIndex oi = reader.readOffsetIndex(col);
                    if (oi == null) {
                        bytes += col.getTotalSize();
                        continue;
                    }
                    long firstData = oi.getOffset(0);
                    if (col.getDictionaryPageOffset() > 0 && col.getDictionaryPageOffset() < firstData) {
                        bytes += firstData - col.getDictionaryPageOffset();
                    }
                    int pageCount = oi.getPageCount();
                    for (int p = 0; p < pageCount; p++) {
                        long pageStart = oi.getFirstRowIndex(p);
                        long pageEnd = (p + 1 < pageCount) ? oi.getFirstRowIndex(p + 1) : rgRows;
                        if (pageStart < end && pageEnd > 0) {
                            bytes += oi.getCompressedPageSize(p);
                        }
                    }
                }
                remaining -= rgRows;
            }
            return bytes;
        }
    }

    private static boolean overlapsAny(long offset, long length, long[][] ranges) {
        long end = offset + length;
        for (long[] r : ranges) {
            if (offset < r[1] && end > r[0]) {
                return true;
            }
        }
        return false;
    }

    private IndexLayout indexLayout(byte[] parquetData) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            List<long[]> ci = new ArrayList<>();
            List<long[]> oi = new ArrayList<>();
            for (BlockMetaData block : reader.getRowGroups()) {
                for (ColumnChunkMetaData col : block.getColumns()) {
                    var ciRef = col.getColumnIndexReference();
                    if (ciRef != null && ciRef.getLength() > 0) {
                        ci.add(new long[] { ciRef.getOffset(), ciRef.getOffset() + ciRef.getLength() });
                    }
                    var oiRef = col.getOffsetIndexReference();
                    if (oiRef != null && oiRef.getLength() > 0) {
                        oi.add(new long[] { oiRef.getOffset(), oiRef.getOffset() + oiRef.getLength() });
                    }
                }
            }
            return new IndexLayout(ci.toArray(new long[0][]), oi.toArray(new long[0][]));
        }
    }

    private long firstRowGroupSpan(byte[] parquetData) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(new RecordingStorageObject(parquetData), footerByteCache, blockFactory.breaker()),
                options
            )
        ) {
            BlockMetaData first = reader.getRowGroups().get(0);
            long span = 0;
            for (ColumnChunkMetaData col : first.getColumns()) {
                span += col.getTotalSize();
            }
            return span;
        }
    }

    private byte[] createMultiRowGroupFile(int rowCount, int rowGroupSize) throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(256)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", (long) i);
                writer.write(g);
            }
        }
        return outputStream.toByteArray();
    }

    private byte[] createTallFile(int rowCount, int payloadBytes, boolean pageIndex) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        String payload = "x".repeat(payloadBytes);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(createOutputFile(outputStream))
            .withConf(new PlainParquetConfiguration())
            .withCodecFactory(new PlainCompressionCodecFactory())
            .withType(schema)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
            .withDictionaryEncoding(false)
            .withRowGroupSize(pageIndex ? 8 * 1024 * 1024L : 2048)
            .withPageSize(1024);
        if (pageIndex == false) {
            // parquet-mr 1.17 rejects truncate-length 0. PARQUET_1_0 still writes OffsetIndex
            // refs on this writer; later-group stop does not depend on prefix clip.
            builder = builder.withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0);
        }
        try (ParquetWriter<Group> writer = builder.build()) {
            for (int i = 0; i < rowCount; i++) {
                Group g = groupFactory.newGroup();
                g.add("id", (long) i);
                g.add("payload", i + payload);
                writer.write(g);
            }
        }
        return outputStream.toByteArray();
    }

    /** Per row group: {@code a | wide | b | tiny | c}; {@code wide} dwarfs the rest, {@code tiny} is narrower than its neighbours. */
    private static byte[] createInterleavedFile(int rowCount) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("a")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("wide")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("b")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("tiny")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("c")
            .named("test_schema");
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        String payload = "x".repeat(512);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(outputStream))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(16 * 1024L)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = groupFactory.newGroup();
                g.add("a", (long) i);
                g.add("wide", i + payload);
                g.add("b", (long) i);
                g.add("tiny", i);
                g.add("c", (long) i);
                writer.write(g);
            }
        }
        return outputStream.toByteArray();
    }

    private static OutputFile createOutputFile(ByteArrayOutputStream outputStream) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    @Override
                    public long getPos() {
                        return outputStream.size();
                    }

                    @Override
                    public void write(int b) {
                        outputStream.write(b);
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        outputStream.write(b, off, len);
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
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

    private record IndexLayout(long[][] columnIndex, long[][] offsetIndex) {
        long[][] all() {
            long[][] both = new long[columnIndex.length + offsetIndex.length][];
            System.arraycopy(columnIndex, 0, both, 0, columnIndex.length);
            System.arraycopy(offsetIndex, 0, both, columnIndex.length, offsetIndex.length);
            return both;
        }
    }

    static final class RecordingStorageObject extends AbstractTestStorageObject {
        private final byte[] data;
        final List<long[]> gets = new CopyOnWriteArrayList<>();
        final AtomicInteger liveAsyncBytes = new AtomicInteger();
        private final boolean nativeAsync;

        RecordingStorageObject(byte[] data) {
            this(data, true);
        }

        RecordingStorageObject(byte[] data, boolean nativeAsync) {
            this.data = data;
            this.nativeAsync = nativeAsync;
        }

        /**
         * A version, so this object's footer cache key is non-null. Without one the key is null, nothing is ever
         * stored or read, and NO_FOOTER_BYTE_CACHE stops being what keeps the cache out of these tests.
         */
        @Override
        public String version() {
            return "v1";
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            gets.add(new long[] { position, length });
            return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("memory://limit-io-clip.parquet");
        }

        @Override
        public boolean supportsNativeAsync() {
            return nativeAsync;
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            gets.add(new long[] { position, length });
            executor.execute(() -> {
                try {
                    int pos = (int) position;
                    int len = (int) Math.min(length, data.length - position);
                    DirectReadBuffer allocated = factory.allocateWritableWindow(len);
                    ByteBuffer buffer = allocated.buffer();
                    buffer.put(data, pos, len);
                    buffer.flip();
                    liveAsyncBytes.addAndGet(len);
                    listener.onResponse(new DirectReadBuffer(buffer, () -> {
                        liveAsyncBytes.addAndGet(-len);
                        allocated.close();
                    }));
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            });
        }
    }
}
