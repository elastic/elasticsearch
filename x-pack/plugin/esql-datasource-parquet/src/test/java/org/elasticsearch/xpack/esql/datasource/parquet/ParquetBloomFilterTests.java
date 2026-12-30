/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.format.BloomFilterAlgorithm;
import org.apache.parquet.format.BloomFilterCompression;
import org.apache.parquet.format.BloomFilterHash;
import org.apache.parquet.format.BloomFilterHeader;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.SplitBlockAlgorithm;
import org.apache.parquet.format.Uncompressed;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.XxHash;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetBloomProbe.ProbeResult;
import org.elasticsearch.xpack.esql.datasource.parquet.PreloadedRowGroupMetadataTests.GatedAsyncStorage;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiFunction;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

/**
 * Integration tests for Parquet bloom filter and statistics-based row-group skipping.
 * <p>
 * Creates real Parquet files with bloom filters enabled and verifies that
 * parquet-java's built-in filtering correctly skips row groups.
 */
public class ParquetBloomFilterTests extends ESTestCase {

    private static final MessageType SCHEMA = Types.buildMessage()
        .required(INT64)
        .named("id")
        .required(INT32)
        .named("value")
        .required(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("name")
        .named("test_schema");

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * Test that equality filter on a column with bloom filter skips row groups
     * that don't contain the queried value.
     */
    public void testBloomFilterSkipsRowGroupForAbsentValue() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();

        // Query for a value that doesn't exist in any row group
        FilterPredicate filter = FilterApi.eq(FilterApi.longColumn("id"), 999999L);
        int totalRows = readWithFilter(parquetData, filter);

        // Bloom filter should have eliminated all row groups — no rows returned
        assertEquals(0, totalRows);
    }

    /**
     * Test that equality filter returns correct rows when value exists in some row groups.
     */
    public void testBloomFilterReturnsMatchingRows() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();

        // Query for value that exists
        FilterPredicate filter = FilterApi.eq(FilterApi.longColumn("id"), 150L);
        int totalRows = readWithFilter(parquetData, filter);

        // Should read at least the row group containing id=150
        assertTrue("Expected rows from the matching row group", totalRows > 0);
    }

    /**
     * Test that statistics-based skipping works for range predicates.
     * Value outside the min/max range of all row groups should return 0 rows.
     */
    public void testStatisticsSkipForOutOfRangeValue() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();

        // All IDs are 0-299, so id > 1000 should skip all row groups via statistics
        FilterPredicate filter = FilterApi.gt(FilterApi.longColumn("id"), 1000L);
        int totalRows = readWithFilter(parquetData, filter);

        assertEquals(0, totalRows);
    }

    /**
     * Test that IN filter with values absent from all row groups returns 0 rows.
     */
    public void testInFilterSkipsAllRowGroups() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();

        Set<Long> absentValues = new HashSet<>(Set.of(888888L, 999999L));
        FilterPredicate filter = FilterApi.in(FilterApi.longColumn("id"), absentValues);
        int totalRows = readWithFilter(parquetData, filter);

        assertEquals(0, totalRows);
    }

    /**
     * Test that string column bloom filter works.
     */
    public void testStringBloomFilter() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();

        // Query for a name that doesn't exist
        FilterPredicate filter = FilterApi.eq(FilterApi.binaryColumn("name"), Binary.fromString("nonexistent_name"));
        int totalRows = readWithFilter(parquetData, filter);

        assertEquals(0, totalRows);
    }

    /**
     * Test that reading without any filter returns all rows.
     */
    public void testNoFilterReturnsAllRows() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();
        int totalRows = readWithFilter(parquetData, null);
        assertEquals(300, totalRows);
    }

    /**
     * Test that the FormatReader withPushedFilter correctly integrates.
     */
    public void testFormatReaderWithPushedFilter() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();

        // Create filter for absent value
        FilterPredicate filter = FilterApi.eq(FilterApi.longColumn("id"), 999999L);
        FilterCompat.Filter compatFilter = FilterCompat.get(filter);

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ParquetFormatReader filteredReader = reader.withPushedFilter(compatFilter);

        StorageObject storageObject = createStorageObject(parquetData);
        int totalRows = 0;
        FormatReadContext ctx = FormatReadContext.of(List.of("id", "value", "name"), 1000);
        try (CloseableIterator<Page> iter = filteredReader.read(storageObject, ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                totalRows += page.getPositionCount();
            }
        }

        assertEquals(0, totalRows);
    }

    /**
     * Test result equivalence: filtered read should be a subset of unfiltered read.
     */
    public void testResultEquivalence() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();

        // Read all rows
        int allRows = readWithFilter(parquetData, null);

        // Read with filter for value that exists
        FilterPredicate filter = FilterApi.eq(FilterApi.longColumn("id"), 50L);
        int filteredRows = readWithFilter(parquetData, filter);

        // Filtered should be <= all rows
        assertTrue(filteredRows <= allRows);
        assertTrue(filteredRows > 0);
    }

    /**
     * Test that withPushedFilter with null returns the same reader.
     */
    public void testWithPushedFilterNullReturnsThis() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ParquetFormatReader result = reader.withPushedFilter(null);
        assertSame(reader, result);
    }

    /**
     * Test that withPushedFilter with non-Filter object returns the same reader.
     */
    public void testWithPushedFilterWrongTypeReturnsThis() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ParquetFormatReader result = reader.withPushedFilter("not a filter");
        assertSame(reader, result);
    }

    /**
     * {@code withPushedFilter(null)} must drop a previously installed {@link FilterCompat.Filter}.
     * Uses a predicate that matches no rows so the clear is observable as a full read.
     */
    public void testWithPushedFilterNullClearsExistingFilter() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();
        FilterPredicate filter = FilterApi.eq(FilterApi.longColumn("id"), 999999L);
        ParquetFormatReader filtered = new ParquetFormatReader(blockFactory).withPushedFilter(FilterCompat.get(filter));
        assertEquals(0, readAllRows(filtered, parquetData));

        ParquetFormatReader cleared = filtered.withPushedFilter(null);
        assertNotSame(filtered, cleared);
        assertSame(cleared, cleared.withPushedFilter(null));
        assertEquals(300, readAllRows(cleared, parquetData));
    }

    /**
     * {@code withPushedFilter(null)} must drop previously installed {@link ParquetPushedExpressions},
     * the opaque type the coordinator stamps at plan time and remints per file. Uses a LONG
     * comparison that matches no rows so the clear is observable as a full read.
     */
    public void testWithPushedFilterNullClearsPushedExpressions() throws IOException {
        byte[] parquetData = createParquetFileWithBloomFilter();
        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new GreaterThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 1000L, DataType.LONG), null))
        );
        ParquetFormatReader filtered = new ParquetFormatReader(blockFactory).withPushedFilter(pushed);
        assertEquals(0, readAllRows(filtered, parquetData));

        ParquetFormatReader cleared = filtered.withPushedFilter(null);
        assertNotSame(filtered, cleared);
        assertSame(cleared, cleared.withPushedFilter(null));
        assertEquals(300, readAllRows(cleared, parquetData));
    }

    /**
     * Test that filterPushdownSupport returns non-null.
     */
    public void testFilterPushdownSupport() {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertNotNull(reader.filterPushdownSupport());
    }

    // --- helpers ---

    /**
     * Creates a Parquet file with 3+ row groups (using small row group size) with bloom filters
     * on id and name columns.
     * Row data: ids 0-299, value=id*10, name="name_N"
     */
    private byte[] createParquetFileWithBloomFilter() throws IOException {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(outputStream);
        SimpleGroupFactory factory = new SimpleGroupFactory(SCHEMA);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new org.apache.parquet.conf.PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(SCHEMA)
                .withRowGroupSize(4096) // Small row groups to force multiple groups
                .withPageSize(1024)
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
                .withBloomFilterEnabled("id", true)
                .withBloomFilterEnabled("name", true)
                .withBloomFilterNDV("id", 100L)
                .withBloomFilterNDV("name", 100L)
                .build()
        ) {
            for (int i = 0; i < 300; i++) {
                Group group = factory.newGroup().append("id", (long) i).append("value", i * 10).append("name", "name_" + i);
                writer.write(group);
            }
        }
        return outputStream.toByteArray();
    }

    private int readWithFilter(byte[] parquetData, FilterPredicate filter) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        if (filter != null) {
            reader = reader.withPushedFilter(FilterCompat.get(filter));
        }
        return readAllRows(reader, parquetData);
    }

    private int readAllRows(ParquetFormatReader reader, byte[] parquetData) throws IOException {
        StorageObject storageObject = createStorageObject(parquetData);
        int totalRows = 0;
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.of(List.of("id", "value", "name"), 1000))) {
            while (iter.hasNext()) {
                Page page = iter.next();
                totalRows += page.getPositionCount();
            }
        }
        return totalRows;
    }

    private StorageObject createStorageObject(byte[] data) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return AbstractTestStorageObject.NOOP;
            }

            @Override
            public InputStream newStream() throws IOException {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() throws IOException {
                return data.length;
            }

            @Override
            public Instant lastModified() throws IOException {
                return Instant.now();
            }

            @Override
            public boolean exists() throws IOException {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://bloom_test.parquet");
            }
        };
    }

    private static OutputFile createOutputFile(ByteArrayOutputStream outputStream) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    private long position = 0;

                    @Override
                    public long getPos() {
                        return position;
                    }

                    @Override
                    public void write(int b) throws IOException {
                        outputStream.write(b);
                        position++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) throws IOException {
                        outputStream.write(b, off, len);
                        position += len;
                    }

                    @Override
                    public void close() throws IOException {
                        outputStream.close();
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

            @Override
            public String getPath() {
                return "memory://bloom_test.parquet";
            }
        };
    }

    record OneMibBloomFixture(
        byte[] data,
        long queryId,
        long expectedRowId,
        long orRowId,
        List<long[]> spans,
        List<long[]> tsDicts,
        List<long[]> idxRanges,
        long footerStart
    ) {}

    interface RowFiller {
        void fill(int rg, int row, Group group);
    }

    static ParquetFileReader openReader(StorageObject s, FooterByteCache fc, CircuitBreaker b) throws IOException {
        return ParquetFileReader.open(
            new ParquetStorageObjectAdapter(s, fc, b),
            PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
        );
    }

    static Expression eqCol(String col, long v) {
        return new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, col, DataType.LONG),
            new Literal(Source.EMPTY, v, DataType.LONG)
        );
    }

    static byte[] writeBloomFile(int groups, int rows, int maxBloom, long ndv, double fpp, boolean dictTs, RowFiller filler)
        throws IOException {
        var schema = MessageTypeParser.parseMessageType("message s { required int64 id; required int64 row_id; required int64 ts; }");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory gf = new SimpleGroupFactory(schema);
        var wb = ExampleParquetWriter.builder(createOutputFile(out))
            .withConf(new PlainParquetConfiguration())
            .withCodecFactory(new PlainCompressionCodecFactory())
            .withType(schema)
            .withDictionaryEncoding(false)
            .withRowGroupSize(16L << 20)
            .withRowGroupRowCountLimit(rows)
            .withPageSize(64 * 1024)
            .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
            .withAdaptiveBloomFilterEnabled(false)
            .withMaxBloomFilterBytes(maxBloom)
            .withBloomFilterEnabled("id", true)
            .withBloomFilterEnabled("ts", false)
            .withBloomFilterEnabled("row_id", false)
            .withBloomFilterNDV("id", ndv)
            .withBloomFilterFPP("id", fpp);
        if (dictTs) {
            wb.withDictionaryEncoding("ts", true);
        }
        try (var w = wb.build()) {
            long rowId = 0L;
            for (int rg = 0; rg < groups; rg++) {
                for (int i = 0; i < rows; i++) {
                    Group g = gf.newGroup().append("row_id", rowId++);
                    filler.fill(rg, i, g);
                    w.write(g);
                }
            }
        }
        return out.toByteArray();
    }

    static OneMibBloomFixture writeOneMibBloomFixture() throws IOException {
        int mib = 1024 * 1024, rows = 60_000;
        var probe = new BlockSplitBloomFilter(mib);
        for (int i = 0; i < rows; i++) {
            probe.insertHash(probe.hash(i * 2L));
        }
        long q = 1L;
        while (probe.findHash(probe.hash(q)) || (((probe.hash(q) >>> 32) * (mib / 32)) >>> 32) <= 100) {
            q += 2L;
        }
        final long qid = q;
        byte[] data = writeBloomFile(
            3,
            rows,
            mib,
            1_000_000L,
            0.01d,
            true,
            (rg, i, g) -> g.append("id", rg == 2 ? 1_000_000L + i * 2L : (rg == 1 && i == 51 ? qid : i * 2L))
                .append("ts", rg == 2 ? 10L : ((rg == 1 && i == 51) || (rg == 0 && i == 7) ? 100L : (i % 2 == 0 ? 50L : 150L)))
        );
        List<long[]> spans = new ArrayList<>(2), tsDicts = new ArrayList<>(2), idxRanges = new ArrayList<>(12);
        try (
            var r = openReader(new GatedAsyncStorage(data, null), FooterByteCache.fromSettings(Settings.EMPTY), NoopCircuitBreaker.INSTANCE)
        ) {
            long tail = Math.max(0L, data.length - ParquetFormatReader.FOOTER_TAIL_PREFETCH_BYTES);
            for (int rg = 0; rg < 2; rg++) {
                BlockMetaData blk = r.getRowGroups().get(rg);
                ColumnChunkMetaData idCol = blk.getColumns().get(0), tsCol = blk.getColumns().get(2);
                long off = idCol.getBloomFilterOffset();
                int len = idCol.getBloomFilterLength();
                assertTrue(r.getRowGroups().size() == 3 && !idCol.hasDictionaryPage() && off > 0 && len > 0 && off + len <= tail);
                assertEquals(rg == 1, r.readBloomFilter(idCol).findHash(probe.hash(q)));
                spans.add(new long[] { off, len });
                var dr = ColumnChunkPrefetcher.dictionaryPageRange(tsCol, tsCol.getFirstDataPageOffset());
                assertNotNull(dr);
                tsDicts.add(new long[] { dr.offset(), dr.length() });
                for (int cIdx = 0; cIdx < 2; cIdx++) {
                    ColumnChunkMetaData c = blk.getColumns().get(cIdx);
                    if (cIdx == 0) {
                        idxRanges.add(new long[] { c.getColumnIndexReference().getOffset(), c.getColumnIndexReference().getLength() });
                    }
                    idxRanges.add(new long[] { c.getOffsetIndexReference().getOffset(), c.getOffsetIndexReference().getLength() });
                }
            }
        }
        int flen = ByteBuffer.wrap(data, data.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        return new OneMibBloomFixture(data, q, rows + 51L, 7L, spans, tsDicts, idxRanges, data.length - 8L - flen);
    }

    static byte[] rewriteMeta(byte[] base, BiFunction<FileMetaData, Integer, byte[]> mutator) throws IOException {
        int flen = ByteBuffer.wrap(base, base.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        int fStart = base.length - 8 - flen;
        FileMetaData meta;
        try (var in = new ByteArrayInputStream(base, fStart, flen)) {
            meta = Util.readFileMetaData(in);
        }
        byte[] prefix = mutator.apply(meta, fStart);
        ByteArrayOutputStream nf = new ByteArrayOutputStream(), out = new ByteArrayOutputStream();
        Util.writeFileMetaData(meta, nf);
        byte[] fBytes = nf.toByteArray();
        out.write(prefix);
        out.write(fBytes);
        out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(fBytes.length).array());
        out.write(base, base.length - 4, 4);
        return out.toByteArray();
    }

    static byte[] crossFooter(byte[] base) throws IOException {
        return rewriteMeta(base, (meta, fStart) -> {
            var md = meta.getRow_groups().get(0).getColumns().get(0).getMeta_data();
            md.setBloom_filter_offset(fStart - md.getBloom_filter_length() + 1L);
            return Arrays.copyOf(base, fStart);
        });
    }

    static long ov(List<long[]> ranges, long s0, long sLen) {
        return ranges.stream().mapToLong(r -> Math.max(0L, Math.min(r[0] + r[1], s0 + sLen) - Math.max(r[0], s0))).sum();
    }

    record BracketedFixture(byte[] data, long[] bounds, long[] tsDict0, long footerStart) {}

    static BracketedFixture writeBracketedFixture(long brQ) throws IOException {
        byte[] brBase = writeBloomFile(
            2,
            10_000,
            256 * 1024,
            200_000L,
            0.01d,
            true,
            (rg, i, g) -> g.append("id", rg == 1 && i == 51 ? brQ : i * 2L)
                .append("ts", (rg == 1 && i == 51) || (rg == 0 && i == 7) ? 100L : (i % 2 == 0 ? 50L : 150L))
        );
        long[] brBounds = new long[4];
        byte[] bracketed = rewriteMeta(brBase, (meta, fStart) -> {
            ColumnChunk cc0 = meta.getRow_groups().get(0).getColumns().get(0);
            var md = cc0.getMeta_data();
            int ciOff = (int) cc0.getColumn_index_offset(), ciLen = cc0.getColumn_index_length();
            int blOff = (int) md.getBloom_filter_offset(), blLen = md.getBloom_filter_length();
            int oiOff = (int) cc0.getOffset_index_offset(), oiLen = cc0.getOffset_index_length();
            cc0.setColumn_index_offset(fStart);
            md.setBloom_filter_offset((long) fStart + ciLen);
            cc0.setOffset_index_offset((long) fStart + ciLen + blLen);
            brBounds[0] = fStart;
            brBounds[1] = (long) fStart + ciLen;
            brBounds[2] = blLen;
            brBounds[3] = (long) fStart + ciLen + blLen + oiLen;
            var baos = new ByteArrayOutputStream(fStart + ciLen + blLen + oiLen);
            baos.write(brBase, 0, fStart);
            baos.write(brBase, ciOff, ciLen);
            baos.write(brBase, blOff, blLen);
            baos.write(brBase, oiOff, oiLen);
            return baos.toByteArray();
        });
        try (
            var r = openReader(
                new GatedAsyncStorage(bracketed, null),
                FooterByteCache.fromSettings(Settings.EMPTY),
                NoopCircuitBreaker.INSTANCE
            )
        ) {
            ColumnChunkMetaData tsCol = r.getRowGroups().get(0).getColumns().get(2);
            var dr = ColumnChunkPrefetcher.dictionaryPageRange(tsCol, tsCol.getFirstDataPageOffset());
            assertNotNull(dr);
            int flen = ByteBuffer.wrap(bracketed, bracketed.length - 8, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            return new BracketedFixture(bracketed, brBounds, new long[] { dr.offset(), dr.length() }, bracketed.length - 8L - flen);
        }
    }

    private void withAsyncPool(CheckedConsumer<ExecutorService, Exception> body) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            body.accept(pool);
        } finally {
            terminate(pool);
        }
    }

    public void testSelectiveBloomUnfilteredBaseline() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        withAsyncPool(pool -> {
            var rdr = new ParquetFormatReader(blockFactory);
            assertEquals(
                List.of(f.orRowId(), f.expectedRowId()),
                readIds(rdr, new GatedAsyncStorage(f.data(), pool), null, null, f.queryId(), 2)
            );
        });
    }

    public void testSelectiveBloomRootEqualityColdGate() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        Expression rootEq = eqCol("id", f.queryId());
        withAsyncPool(pool -> {
            var rdr = new ParquetFormatReader(blockFactory);
            var rootS = new GatedAsyncStorage(f.data(), pool);
            var rootC = (ParquetReaderCounters) rdr.newReadCounters();
            assertEquals(List.of(f.expectedRowId()), readIds(rdr, rootS, rootEq, rootC, f.queryId(), 0));
            assertBloomGate(f, rootS, rootC.snapshot(), false);
        });
    }

    public void testSelectiveBloomAndColdAndWarmDictionaryGate() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        Expression andExpr = new And(Source.EMPTY, eqCol("id", f.queryId()), eqCol("ts", 100L));
        withAsyncPool(pool -> {
            var mixReader = new ParquetFormatReader(blockFactory);
            var mixS = new GatedAsyncStorage(f.data(), pool);
            var coldC = (ParquetReaderCounters) mixReader.newReadCounters();
            assertEquals(List.of(f.expectedRowId()), readIds(mixReader, mixS, andExpr, coldC, f.queryId(), 1));
            assertBloomGate(f, mixS, coldC.snapshot(), true);
            assertTrue(ov(mixS.syncRanges, f.footerStart(), f.data().length - f.footerStart()) > 0L);

            mixS.syncRanges.clear();
            mixS.asyncRanges.clear();
            var warmC = (ParquetReaderCounters) mixReader.newReadCounters();
            assertEquals(List.of(f.expectedRowId()), readIds(mixReader, mixS, andExpr, warmC, f.queryId(), 1));
            assertBloomGate(f, mixS, warmC.snapshot(), true);
            assertTrue(mixS.syncRanges.isEmpty());
        });
    }

    public void testSelectiveBloomProbesSecondConjunctWhenFirstHasNoBloom() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        // ts has no Bloom filter; id has a 1 MiB Bloom. Selective Bloom must still probe id.
        Expression tsFirstAnd = new And(Source.EMPTY, eqCol("ts", 100L), eqCol("id", f.queryId()));
        withAsyncPool(pool -> {
            var rdr = new ParquetFormatReader(blockFactory);
            var s = new GatedAsyncStorage(f.data(), pool);
            var c = (ParquetReaderCounters) rdr.newReadCounters();
            assertEquals(List.of(f.expectedRowId()), readIds(rdr, s, tsFirstAnd, c, f.queryId(), 1));
            assertBloomGate(f, s, c.snapshot(), true);
        });
    }

    public void testSelectiveBloomDeclinesOrPredicate() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        Expression orExpr = new Or(Source.EMPTY, eqCol("id", f.queryId()), eqCol("ts", 100L));
        withAsyncPool(pool -> {
            var rdr = new ParquetFormatReader(blockFactory);
            assertEquals(
                List.of(f.orRowId(), f.expectedRowId()),
                readIds(rdr, new GatedAsyncStorage(f.data(), pool), orExpr, null, f.queryId(), 2)
            );
        });
    }

    public void testSelectiveBloomCorruptHeaderFallsBackSafely() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        Expression rootEq = eqCol("id", f.queryId());
        byte[] corrupt = f.data().clone();
        for (long[] sp : f.spans()) {
            corrupt[(int) sp[0]] = (byte) 0xFF;
        }
        withAsyncPool(pool -> {
            var rdr = new ParquetFormatReader(blockFactory);
            var corrC = (ParquetReaderCounters) rdr.newReadCounters();
            assertEquals(List.of(f.expectedRowId()), readIds(rdr, new GatedAsyncStorage(corrupt, pool), rootEq, corrC, f.queryId(), 0));
            assertEquals(2L, corrC.snapshot().rowGroupsKept());
        });
    }

    public void testSelectiveBloomBracketedSingleBatchPath() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        Expression rootEq = eqCol("id", f.queryId());
        long brQ = f.queryId();
        var bf = writeBracketedFixture(brQ);
        long[] brBounds = bf.bounds();
        withAsyncPool(pool -> {
            var rdr = new ParquetFormatReader(blockFactory);
            var brS = new GatedAsyncStorage(bf.data(), pool);
            var brC = (ParquetReaderCounters) rdr.newReadCounters();
            assertEquals(List.of(10_051L), readIds(rdr, brS, rootEq, brC, brQ, 0));
            assertEquals(2L, brC.snapshot().rowGroupsTotal());
            assertEquals(1L, brC.snapshot().rowGroupsKept());
            assertEquals(0L, brC.snapshot().rowGroupsBloomFilterSkipped());
            assertTrue(brS.asyncRanges.stream().anyMatch(rg -> rg[0] <= brBounds[0] && rg[0] + rg[1] >= brBounds[3]));
            assertEquals(1L, brS.asyncRanges.stream().filter(rg -> ov(List.of(rg), brBounds[1], brBounds[2]) > 0L).count());
            assertTrue(brS.syncRanges.stream().noneMatch(rg -> rg[0] == brBounds[1]));
            assertTrue(brS.asyncRanges.stream().noneMatch(rg -> rg[1] == 32L));
        });
    }

    public void testSelectiveBloomBracketedDistantDictSplitPath() throws Exception {
        OneMibBloomFixture f = writeOneMibBloomFixture();
        Expression andExpr = new And(Source.EMPTY, eqCol("id", f.queryId()), eqCol("ts", 100L));
        long brQ = f.queryId();
        var bf = writeBracketedFixture(brQ);
        long[] brBounds = bf.bounds();
        withAsyncPool(pool -> {
            var rdr = new ParquetFormatReader(blockFactory);
            // Covered selective plans with a distant dictionary must stay on split path (no single-batch gap inflation).
            var brAndS = new GatedAsyncStorage(bf.data(), pool);
            var brAndC = (ParquetReaderCounters) rdr.newReadCounters();
            assertEquals(List.of(10_051L), readIds(rdr, brAndS, andExpr, brAndC, brQ, 1));
            assertEquals(1L, brAndC.snapshot().rowGroupsKept());
            assertTrue(brAndS.asyncRanges.stream().noneMatch(rg -> rg[0] <= bf.tsDict0()[0] && rg[0] + rg[1] >= brBounds[3]));
            assertEquals(bf.tsDict0()[1], ov(brAndS.asyncRanges, bf.tsDict0()[0], bf.tsDict0()[1]));
            assertEquals(1L, brAndS.asyncRanges.stream().filter(rg -> ov(List.of(rg), brBounds[1], brBounds[2]) > 0L).count());
            assertTrue(brAndS.asyncRanges.stream().noneMatch(rg -> rg[1] == 32L));
        });
    }

    private static void assertBloomGate(OneMibBloomFixture f, GatedAsyncStorage s, ParquetReaderStatus st, boolean expectDict) {
        assertTrue(st.rowGroupsTotal() == 3L && st.rowGroupsKept() == 1L && st.rowGroupsBloomFilterSkipped() == 1L);
        for (long[] sp : f.spans()) {
            long asyncOv = ov(s.asyncRanges, sp[0], sp[1]);
            assertTrue(ov(s.syncRanges, sp[0], sp[1]) == 0L && asyncOv > 0L && asyncOv < 1024L);
            assertTrue(s.asyncRanges.stream().anyMatch(r -> r[1] == 32L && ov(List.of(r), sp[0], sp[1]) == 32L));
        }
        for (long[] idx : f.idxRanges()) {
            assertEquals(idx[1], ov(s.asyncRanges, idx[0], idx[1]));
        }
        for (int g = 0; g < f.tsDicts().size(); g++) {
            long[] td = f.tsDicts().get(g);
            long got = ov(s.asyncRanges, td[0], td[1]);
            assertTrue(expectDict ? (g == 0 ? got == td[1] : got >= td[1]) : got == 0L);
        }
    }

    public void testSmallSpanCapAndRandomizedOracle() throws Exception {
        byte[] small = writeTestBloom(2, 10_000, 16 * 1024, 20_000L, 0.01d, 0);
        byte[] cap17 = writeTestBloom(17, 10_000, 256 * 1024, 200_000L, 0.01d, 0);
        byte[] highFpp = writeTestBloom(2, 80_000, 256 * 1024, 3_000_000L, 0.5d, 100);
        assertGate(small, Runnable::run, 0, false);
        assertGate(cap17, null, 0, true);
        assertGate(cap17, Runnable::run, 16, true);

        var hasher = new BlockSplitBloomFilter(256 * 1024);
        long highBit = 1L;
        while (((hasher.hash(highBit) >>> 32) * (256 * 1024 / 32) >>> 32) == 0 || hasher.hash(highBit) >= 0) {
            highBit += 2L;
        }
        List<Long> probes = new ArrayList<>(List.of(0L, 1L, 2L, 3L, 10_000L, 10_001L, Long.MIN_VALUE, Long.MAX_VALUE, -1L, highBit));
        for (int i = 0; i < 20; i++) {
            probes.add(random().nextLong());
        }
        long fpVal = -1L;
        boolean sawFp = false, sawMiss = false;
        try (
            var r = openReader(
                new GatedAsyncStorage(highFpp, null),
                FooterByteCache.fromSettings(Settings.EMPTY),
                NoopCircuitBreaker.INSTANCE
            )
        ) {
            List<BlockMetaData> groups = r.getRowGroups();
            var blooms = new ArrayList<BloomFilter>(groups.size());
            var raws = new ArrayList<byte[]>(groups.size());
            for (BlockMetaData b : groups) {
                ColumnChunkMetaData col = b.getColumns().get(0);
                blooms.add(r.readBloomFilter(col));
                int off = (int) col.getBloomFilterOffset();
                raws.add(Arrays.copyOfRange(highFpp, off, off + col.getBloomFilterLength()));
            }
            for (long c = 1L; c < 1_000_000L && !sawFp; c += 2L) {
                if (blooms.get(0).findHash(blooms.get(0).hash(c))) {
                    probes.add(fpVal = c);
                    sawFp = true;
                }
            }
            assertTrue(sawFp);
            for (long q : probes) {
                long h = blooms.get(0).hash(q);
                for (int g = 0; g < groups.size(); g++) {
                    boolean fullMatch = blooms.get(g).findHash(h);
                    byte[] raw = raws.get(g);
                    var l = ParquetBloomProbe.plan(raw.length, h);
                    var exp = fullMatch ? ProbeResult.MIGHT_MATCH : ProbeResult.DEFINITE_MISS;
                    var hb = ByteBuffer.wrap(raw, 0, l.headerLength());
                    var bb = ByteBuffer.wrap(raw, (int) l.blockRelativeOffset(), 32);
                    assertEquals(exp, ParquetBloomProbe.probe(hb, l, bb, h));
                    sawMiss |= !fullMatch;
                }
            }
            assertTrue(sawMiss);
        }
        var rdr = new ParquetFormatReader(blockFactory);
        var selC = (ParquetReaderCounters) rdr.newReadCounters();
        var fullC = (ParquetReaderCounters) rdr.newReadCounters();
        var fullIds = readIds(rdr, new GatedAsyncStorage(highFpp, null), eqCol("id", fpVal), fullC, fpVal, 0);
        var selIds = readIds(rdr, new GatedAsyncStorage(highFpp, Runnable::run), eqCol("id", fpVal), selC, fpVal, 0);
        assertTrue(fullIds.equals(selIds) && fullC.snapshot().rowGroupsKept() == selC.snapshot().rowGroupsKept());
    }

    public void testPlanVarintWidthsAndProbeValidation() throws Exception {
        long hash = 0x9E3779B97F4A7C15L;
        int[] bitsets = { 32, 64, 8192, 1 << 20, 1 << 27 };
        for (int i = 0; i < bitsets.length; i++) {
            byte[] hdr = writeHeader(bitsets[i]);
            var l = ParquetBloomProbe.plan(hdr.length + bitsets[i], hash);
            assertTrue(l != null && hdr.length == 15 + i && l.headerLength() == hdr.length && l.bitsetBytes() == bitsets[i]);
        }
        for (int bad : new int[] { 14, 15 + 31, 19 + (1 << 27) + 32 }) {
            assertNull(ParquetBloomProbe.plan(bad, hash));
        }

        byte[] hdrBytes = writeHeader(64 * 1024), blk = new byte[32];
        int hdrLen = hdrBytes.length;
        var baseL = ParquetBloomProbe.plan(hdrLen + 64 * 1024, hash);
        ByteBuffer okH = ByteBuffer.wrap(hdrBytes), okB = ByteBuffer.wrap(blk);
        byte[] badHdr = hdrBytes.clone(), extra = Arrays.copyOf(hdrBytes, hdrLen + 1);
        badHdr[0] = (byte) 0xFF;
        extra[hdrLen - 1] = extra[hdrLen] = 0;
        for (ByteBuffer h : new ByteBuffer[] { null, ByteBuffer.wrap(badHdr), ByteBuffer.wrap(hdrBytes, 0, hdrLen - 1) }) {
            assertEquals(ProbeResult.NOT_APPLICABLE, ParquetBloomProbe.probe(h, baseL, okB.duplicate(), hash));
        }
        assertEquals(ProbeResult.NOT_APPLICABLE, ParquetBloomProbe.probe(okH, baseL, ByteBuffer.wrap(new byte[16]), hash));
        assertEquals(
            ProbeResult.NOT_APPLICABLE,
            ParquetBloomProbe.probe(okH, new ParquetBloomProbe.SpeculativeLayout(hdrLen, 64 * 1024 + 32, 32), okB.duplicate(), hash)
        );
        assertEquals(
            ProbeResult.NOT_APPLICABLE,
            ParquetBloomProbe.probe(
                ByteBuffer.wrap(extra),
                new ParquetBloomProbe.SpeculativeLayout(hdrLen + 1, 64 * 1024, 32),
                okB.duplicate(),
                hash
            )
        );
        for (int off : new int[] { hdrLen - 12, hdrLen - 8, hdrLen - 4 }) {
            byte[] bad = hdrBytes.clone();
            bad[off] = 0x2C;
            assertEquals(ProbeResult.NOT_APPLICABLE, ParquetBloomProbe.probe(ByteBuffer.wrap(bad), baseL, okB.duplicate(), hash));
        }
    }

    public void testCandidateEligibilityAndGroupGuards() {
        String ddl = "message s { required int64 id; required int64 tenant; required int64 ts (TIMESTAMP(MILLIS,true));"
            + " required int64 u64 (INTEGER(64,false)); required int64 dec (DECIMAL(10,2)); required int32 i32;"
            + " required binary ip (STRING); repeated int64 rep; }";
        MessageType schema = MessageTypeParser.parseMessageType(ddl);
        Expression idEqExpr = eqCol("id", 7L);
        var lit7 = new Literal(Source.EMPTY, 7L, DataType.LONG);
        var ipRef = new ReferenceAttribute(Source.EMPTY, "ip", DataType.IP);
        var ipLit = new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.1"), DataType.IP);
        assertEquals(1, extract(schema, null, new And(Source.EMPTY, new Equals(Source.EMPTY, ipRef, ipLit), idEqExpr)).size());
        var twoCands = extract(schema, null, new And(Source.EMPTY, eqCol("tenant", 5L), idEqExpr));
        assertEquals(
            List.of(ColumnPath.get("tenant"), ColumnPath.get("id")),
            twoCands.stream().map(ParquetBloomProbe.Candidate::columnPath).toList()
        );
        var multiCands = extract(schema, null, new And(Source.EMPTY, eqCol("ts", 1L), idEqExpr));
        assertEquals(List.of(ColumnPath.get("id")), multiCands.stream().map(ParquetBloomProbe.Candidate::columnPath).toList());
        for (Expression bad : List.of(
            new Not(Source.EMPTY, idEqExpr),
            new Equals(Source.EMPTY, new ToLong(Source.EMPTY, new ReferenceAttribute(Source.EMPTY, "i32", DataType.INTEGER)), lit7)
        )) {
            assertTrue(extract(schema, null, bad).isEmpty());
        }
        for (String col : List.of("ts", "u64", "dec", "i32", "rep")) {
            assertTrue(extract(schema, null, eqCol(col, 7L)).isEmpty());
        }
        assertTrue(extract(schema, Map.of("id", "epoch_millis"), idEqExpr).isEmpty());

        var block = new BlockMetaData();
        for (String name : List.of("id", "u64")) {
            var t = Types.required(INT64).named(name);
            var c = ColumnChunkMetaData.get(
                ColumnPath.get(name),
                t,
                CompressionCodecName.UNCOMPRESSED,
                new EncodingStats.Builder().build(),
                Set.of(),
                Statistics.createStats(t),
                0,
                0,
                1,
                100,
                100
            );
            c.setBloomFilterOffset(1000L);
            c.setBloomFilterLength(256 * 1024 + 17);
            block.addColumn(c);
        }
        var cand = new ParquetBloomProbe.Candidate(ColumnPath.get("id"), 7L, 123L);
        var idChunk = block.getColumns().get(0);
        var idCol = FilterApi.longColumn("id");
        var u64 = FilterApi.longColumn("u64");
        var idEq = FilterApi.eq(idCol, 7L);
        for (FilterPredicate bad : List.of(
            FilterApi.and(idEq, FilterApi.or(FilterApi.eq(idCol, 8L), FilterApi.gt(u64, 0L))),
            FilterApi.and(idEq, FilterApi.not(FilterApi.notEq(u64, 2L))),
            FilterApi.and(idEq, FilterApi.not(FilterApi.notEq(idCol, 2L)))
        )) {
            assertNull(
                ParquetBloomProbe.tryPlan(null, null, block, idChunk, new ParquetBloomProbe.Request(List.of(cand), bad, Long.MAX_VALUE))
            );
        }
        var udp = FilterApi.userDefined(FilterApi.intColumn("i32"), FilterLevelUsefulnessTests.NeverDropUdp.class);
        for (FilterPredicate ok : List.of(FilterApi.and(idEq, FilterApi.not(FilterApi.eq(u64, 2L))), FilterApi.and(idEq, udp))) {
            assertNotNull(
                ParquetBloomProbe.tryPlan(null, null, block, idChunk, new ParquetBloomProbe.Request(List.of(cand), ok, Long.MAX_VALUE))
            );
        }

        // When stats already decide another Bloom column (min == max == 2 on u64), selective probe on id still plans.
        var constBlock = new BlockMetaData();
        constBlock.addColumn(idChunk);
        var u64Type = Types.required(INT64).named("u64");
        var constStats = Statistics.createStats(u64Type);
        constStats.updateStats(2L);
        constStats.setNumNulls(0L);
        var u64Const = ColumnChunkMetaData.get(
            ColumnPath.get("u64"),
            u64Type,
            CompressionCodecName.UNCOMPRESSED,
            new EncodingStats.Builder().build(),
            Set.of(),
            constStats,
            0,
            0,
            1,
            100,
            100
        );
        u64Const.setBloomFilterOffset(1000L);
        u64Const.setBloomFilterLength(256 * 1024 + 17);
        constBlock.addColumn(u64Const);
        assertNotNull(
            ParquetBloomProbe.tryPlan(
                null,
                null,
                constBlock,
                idChunk,
                new ParquetBloomProbe.Request(List.of(cand), FilterApi.and(idEq, FilterApi.eq(u64, 2L)), Long.MAX_VALUE)
            )
        );
    }

    private static List<ParquetBloomProbe.Candidate> extract(MessageType s, Map<String, String> dfs, Expression e) {
        return ParquetBloomProbe.extractCandidates(new ParquetPushedExpressions(List.of(e)), s, dfs);
    }

    private static byte[] writeHeader(int numBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        var alg = BloomFilterAlgorithm.BLOCK(new SplitBlockAlgorithm());
        var cmp = BloomFilterCompression.UNCOMPRESSED(new Uncompressed());
        Util.writeBloomFilterHeader(new BloomFilterHeader(numBytes, alg, BloomFilterHash.XXHASH(new XxHash()), cmp), out);
        return out.toByteArray();
    }

    private void assertGate(byte[] data, Executor pool, long exp32, boolean expFull) throws IOException {
        var s = new GatedAsyncStorage(data, pool);
        readIds(new ParquetFormatReader(blockFactory), s, eqCol("id", 1L), null, 1L, 0);
        assertEquals(exp32, s.asyncRanges.stream().filter(r -> r[1] == 32).count());
        assertEquals(expFull, s.asyncRanges.stream().anyMatch(r -> r[1] >= 256 * 1024));
    }

    static byte[] writeTestBloom(int groups, int rows, int maxBloom, long ndv, double fpp, int seed) throws IOException {
        return writeBloomFile(groups, rows, maxBloom, ndv, fpp, false, (g, r, row) -> {
            long ext = g == 0 && r == 2 ? Long.MIN_VALUE : (g == 0 && r == 3 ? Long.MAX_VALUE : (seed + g * 1000L + r) * 2L);
            row.append("id", r == 0 ? 0L : (r == 1 ? 200_000L : ext)).append("ts", (long) r);
        });
    }

    private List<Long> readIds(ParquetFormatReader rdr, StorageObject s, Expression pushed, ParquetReaderCounters c, long qid, int m)
        throws IOException {
        rdr = pushed != null ? rdr.withPushedFilter(new ParquetPushedExpressions(List.of(pushed))) : rdr;
        var cols = m == 0 ? List.of("id", "row_id") : List.of("id", "ts", "row_id");
        var b = FormatReadContext.builder()
            .projectedColumns(cols)
            .readSchema(FormatReadContext.of(cols, 1024).readSchema())
            .batchSize(1024);
        List<Long> out = new ArrayList<>();
        try (CloseableIterator<Page> it = rdr.read(s, (c != null ? b.readCounters(c) : b).build())) {
            while (it.hasNext()) {
                Page p = it.next();
                try {
                    LongBlock idB = (LongBlock) p.getBlock(0);
                    LongBlock tsB = m == 0 ? null : (LongBlock) p.getBlock(1);
                    LongBlock ridB = (LongBlock) p.getBlock(m == 0 ? 1 : 2);
                    for (int r = 0; r < p.getPositionCount(); r++) {
                        boolean idOk = idB.getLong(r) == qid, tsOk = tsB != null && tsB.getLong(r) == 100L;
                        if (m == 2 ? (idOk || tsOk) : (idOk && (m == 0 || tsOk))) {
                            out.add(ridB.getLong(r));
                        }
                    }
                } finally {
                    p.close();
                }
            }
        }
        return out;
    }
}
