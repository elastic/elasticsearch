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
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ConstantNullBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Unit tests for {@link ParquetColumnExtractor}: random-access reads of single columns by
 * file-local row position, validation, and correct lifecycle. The fixture writes small in-memory
 * parquet files with multiple row groups so the extractor's sort + permute logic is exercised on
 * positions that span row groups.
 */
public class ParquetColumnExtractorTests extends ESTestCase {

    /**
     * Footer byte cache handed to every adapter this test constructs. In production the owning
     * format reader supplies its instance; a fresh per-test-class cache gives the same sharing
     * within a test and automatic isolation between tests.
     */
    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * A schema-vs-planner incompatibility on the deferred path emits a response Warning header (mirroring the eager
     * scan). Drain any accumulated warnings so the parent {@code ensureNoWarnings} post-check passes; a test that asserts
     * on them calls {@link #drainWarnings()} from inside the method first.
     */
    @After
    public void clearWarningHeaders() {
        if (threadContext != null) {
            threadContext.stashContext();
        }
    }

    private List<String> drainWarnings() {
        List<String> raw = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
        List<String> messages = raw.stream().map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false)).toList();
        threadContext.stashContext();
        return messages;
    }

    /**
     * Test helper: builds a {@link ParquetColumnExtractor} scoped to the file's full footer by
     * directly loading the parquet footer and using the package-private extractor constructor.
     * The production wiring goes through {@code OptimizedParquetColumnIterator}'s
     * {@code createColumnExtractor()} producer handshake; tests deliberately bypass that to
     * focus on the extractor's own logic.
     */
    private ParquetColumnExtractor newFullFileExtractor(StorageObject so) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        return new ParquetColumnExtractor(so, reader, loadFooter(so), ErrorPolicy.PERMISSIVE);
    }

    private ParquetMetadata loadFooter(StorageObject so) throws IOException {
        try (
            ParquetFileReader fr = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(so, footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            return fr.getFooter();
        }
    }

    public void testRowCount() throws IOException {
        byte[] data = writeIntFile(100);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            assertEquals(100, extractor.rowCount());
        }
    }

    public void testDecodeBucketFailureNamesColumnAndFile() throws IOException {
        byte[] damaged = corruptColumnPayload(writeSnappyIntFile(20_000));
        StorageObject so = createStorageObject(damaged, StoragePath.of("memory://bucket/test.parquet"));
        try (
            ParquetColumnExtractor extractor = new ParquetColumnExtractor(
                so,
                new ParquetFormatReader(blockFactory),
                loadFooter(so),
                ErrorPolicy.STRICT
            )
        ) {
            ParquetDecodingException thrown = expectThrows(
                ParquetDecodingException.class,
                () -> extractor.extract("v", new long[] { 0 }, blockFactory)
            );
            assertThat(
                thrown.getMessage(),
                allOf(
                    containsString("Failed to read Parquet column [v]"),
                    containsString("test.parquet"),
                    containsString("Could not decompress"),
                    containsString("codec SNAPPY")
                )
            );
            RuntimeException classified = ExternalFailures.classify(thrown);
            assertThat(classified, instanceOf(ExternalClientException.class));
            assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(classified));
            assertThat(classified.getMessage(), allOf(containsString("test.parquet"), containsString("SNAPPY")));
        }
    }

    public void testExtractFlatCompressedMultiPageSparseWithNull() throws IOException {
        MessageType schema = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT32).named("v").named("ints");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        int rows = 4000;
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(1000)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                if (i != 2005) {
                    g.append("v", i * 10);
                }
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        StoragePath path = StoragePath.of("memory://bucket/multi-page.parquet");
        StorageObject so = createStorageObject(data, path);
        long[] sparsePositions = { 2001, 2005, 2010 };
        long[] allPositions = new long[rows];
        for (int i = 0; i < rows; i++) {
            allPositions[i] = i;
        }
        try (
            ColumnExtractor extractor = newFullFileExtractor(so);
            IntBlock dense = (IntBlock) extractor.extract("v", allPositions, blockFactory);
            IntBlock sparse = (IntBlock) extractor.extract("v", sparsePositions, blockFactory)
        ) {
            assertEquals(3, sparse.getPositionCount());
            for (int i = 0; i < sparsePositions.length; i++) {
                int pos = (int) sparsePositions[i];
                assertEquals(dense.isNull(pos), sparse.isNull(i));
                if (dense.isNull(pos) == false) {
                    assertEquals(dense.getInt(pos), sparse.getInt(i));
                }
            }
        }
        OffsetIndex oi;
        try (
            ParquetFileReader fr = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(so, footerByteCache, blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            oi = fr.readOffsetIndex(fr.getFooter().getBlocks().getFirst().getColumns().getFirst());
        }
        assertTrue("expected >= 4 pages", oi.getPageCount() >= 4);
        StorageObject skippedBadSo = createStorageObject(corruptPagePayload(data, oi, 0), path);
        try (
            ParquetColumnExtractor extractor = newStrictExtractor(skippedBadSo);
            IntBlock sparse = (IntBlock) extractor.extract("v", sparsePositions, blockFactory)
        ) {
            assertEquals(3, sparse.getPositionCount());
            assertEquals(2001 * 10, sparse.getInt(0));
            assertTrue(sparse.isNull(1));
            assertEquals(2010 * 10, sparse.getInt(2));
        }
        StorageObject badSo = createStorageObject(corruptPagePayload(data, oi, 2), path);
        try (ParquetColumnExtractor extractor = newStrictExtractor(badSo)) {
            ParquetDecodingException thrown = expectThrows(
                ParquetDecodingException.class,
                () -> extractor.extract("v", sparsePositions, blockFactory)
            );
            assertThat(thrown.getMessage(), allOf(containsString("multi-page.parquet"), containsString("SNAPPY")));
        }
    }

    private ParquetColumnExtractor newStrictExtractor(StorageObject so) throws IOException {
        return new ParquetColumnExtractor(so, new ParquetFormatReader(blockFactory), loadFooter(so), ErrorPolicy.STRICT);
    }

    private static byte[] corruptPagePayload(byte[] data, OffsetIndex oi, int pageIndex) throws IOException {
        byte[] damaged = data.clone();
        int pageOffset = Math.toIntExact(oi.getOffset(pageIndex));
        int pageLen = oi.getCompressedPageSize(pageIndex);
        var in = new ByteArrayInputStream(damaged, pageOffset, pageLen);
        int before = in.available();
        Util.readPageHeader(in);
        for (int i = pageOffset + (before - in.available()); i < pageOffset + pageLen; i++) {
            damaged[i] ^= 0x5A;
        }
        return damaged;
    }

    public void testExtractInOrder() throws IOException {
        byte[] data = writeIntFile(20);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            long[] positions = { 0, 1, 2, 5, 10, 19 };
            Block block = extractor.extract("v", positions, blockFactory);
            try {
                IntBlock ints = (IntBlock) block;
                assertEquals(positions.length, ints.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                }
            } finally {
                block.close();
            }
        }
    }

    public void testExtractOutOfOrderWithDuplicates() throws IOException {
        byte[] data = writeIntFile(50);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            // Out-of-order: 17, 3, 42, 0, 17 (repeat), 49, 25
            long[] positions = { 17, 3, 42, 0, 17, 49, 25 };
            Block block = extractor.extract("v", positions, blockFactory);
            try {
                IntBlock ints = (IntBlock) block;
                assertEquals(positions.length, ints.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                }
            } finally {
                block.close();
            }
        }
    }

    public void testExtractAcrossRowGroups() throws IOException {
        // Force two row groups by setting a small page-size budget on the writer. Each row group
        // gets ~250 rows, so positions spanning [0, 249] vs [250, 499] live in different groups
        // and force the baseline scan to advance multiple parquet pages.
        byte[] data = writeMultiRowGroupFile(500);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            assertEquals(500, extractor.rowCount());
            long[] positions = { 250, 0, 499, 125, 375, 1, 498 };
            Block block = extractor.extract("v", positions, blockFactory);
            try {
                IntBlock ints = (IntBlock) block;
                assertEquals(positions.length, ints.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                }
            } finally {
                block.close();
            }
        }
    }

    public void testExtractFlatAcrossRowGroupsWithDuplicates() throws IOException {
        byte[] data = writeMultiRowGroupFile(500);
        StorageObject so = createStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);
        assertTrue("expected multiple row groups", fullFooter.getBlocks().size() >= 2);

        long secondRowGroupFirstRow = fullFooter.getBlocks().get(0).getRowCount();
        long[] positions = { 0, secondRowGroupFirstRow, secondRowGroupFirstRow, 0 };
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE);
            Block block = extractor.extract("v", positions, blockFactory)
        ) {
            IntBlock ints = (IntBlock) block;
            assertEquals(positions.length, ints.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                assertEquals((int) positions[i], ints.getInt(i));
            }
        }
    }

    public void testExtractNullableFlatAcrossRowGroupsWithDuplicateNulls() throws IOException {
        byte[] data = writeNullableIntMultiRowGroupFile(500);
        StorageObject so = createStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);
        assertTrue("expected multiple row groups", fullFooter.getBlocks().size() >= 2);

        long firstNullInSecondRowGroup = nextRowDivisibleByFive(fullFooter.getBlocks().get(0).getRowCount());
        long[] positions = { 0, firstNullInSecondRowGroup, firstNullInSecondRowGroup, 0 };
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE);
            Block block = extractor.extract("v", positions, blockFactory)
        ) {
            IntBlock ints = (IntBlock) block;
            assertEquals(positions.length, ints.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                assertTrue("slot " + i + " should be null", ints.isNull(i));
            }
        }
    }

    public void testExtractMixedTypes() throws IOException {
        byte[] data = writeMixedTypeFile(30);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            long[] positions = { 0, 7, 15, 29 };

            try (Block intBlock = extractor.extract("v_int", positions, blockFactory)) {
                IntBlock ints = (IntBlock) intBlock;
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                }
            }

            try (Block longBlock = extractor.extract("v_long", positions, blockFactory)) {
                LongBlock longs = (LongBlock) longBlock;
                for (int i = 0; i < positions.length; i++) {
                    assertEquals(positions[i] * 1_000L, longs.getLong(i));
                }
            }

            try (Block strBlock = extractor.extract("v_str", positions, blockFactory)) {
                BytesRefBlock strs = (BytesRefBlock) strBlock;
                for (int i = 0; i < positions.length; i++) {
                    assertEquals("row-" + positions[i], strs.getBytesRef(i, new org.apache.lucene.util.BytesRef()).utf8ToString());
                }
            }
        }
    }

    public void testDeferredInferredIntegerOverInt64NullFillsWholeColumn() throws IOException {
        // The deferred-extraction twin of ParquetFormatReaderTests.testInt64InferredIntegerNullFillsWholeColumn. After a
        // TopN, an INFERRED INTEGER target over an int64 column must null-fill via nullFillUncoercible — never
        // downcast — otherwise the column reads differently depending on whether extraction was deferred.
        // supports(LONG, INTEGER) is true, so a plain (non-declared) reader here pins the deferred branch of the gate
        // split: dropping the isDeclaredTypeColumn guard in coercionAdmissible retypes the view and this fails.
        byte[] data = writeSingleInt64File(new long[] { 5L, 7L, 9L });
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) { // plain reader => "v" is inferred
            long[] positions = { 0, 1, 2 };
            Block[] blocks = extractor.extract(new String[] { "v" }, new DataType[] { DataType.INTEGER }, positions, blockFactory);
            try (Block block = blocks[0]) {
                assertEquals(3, block.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertTrue("inferred int64->integer must null-fill on the deferred path, never downcast", block.isNull(i));
                }
            }
        }
        List<String> warnings = drainWarnings();
        assertFalse("deferred inferred incompatibility must emit a response Warning", warnings.isEmpty());
        assertTrue(
            "warning must name the incompatibility, got: " + warnings,
            warnings.toString().contains("column [v]: [long] in the file, [integer] in the query")
        );
    }

    public void testDeferredDeclaredIntegerOverInt64Coerces() throws IOException {
        // The declared contrast to the above on the SAME deferred path: when "v"'s INTEGER target is declared the
        // escape is licensed, extract retypes the view, and the decode loop narrows per value (values in range =>
        // Integer results, not null) — proving the deferred gate distinguishes declared from inferred, exactly like
        // the eager pair.
        byte[] data = writeSingleInt64File(new long[] { 5L, 7L, 9L });
        StorageObject so = createStorageObject(data);
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory).withDeclaredTypeColumns(Set.of("v"));
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, loadFooter(so), ErrorPolicy.PERMISSIVE)) {
            long[] positions = { 0, 1, 2 };
            Block[] blocks = extractor.extract(new String[] { "v" }, new DataType[] { DataType.INTEGER }, positions, blockFactory);
            try (Block block = blocks[0]) {
                IntBlock ints = (IntBlock) block;
                assertEquals(3, ints.getPositionCount());
                assertEquals(5, ints.getInt(0));
                assertEquals(7, ints.getInt(1));
                assertEquals(9, ints.getInt(2));
            }
        }
    }

    /**
     * A DECLARED column whose file type cannot be read as declared (int64 for a declared boolean) follows the policy on
     * the deferred path as on the eager one: {@code fail_fast} fails, a lenient policy null-fills with one detail
     * however many batches are extracted.
     */
    public void testDeferredDeclaredUncoercibleColumnFollowsErrorMode() throws IOException {
        byte[] data = writeSingleInt64File(new long[] { 5L, 7L, 9L });
        StorageObject so = createStorageObject(data);
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory).withDeclaredTypeColumns(Set.of("v"));
        long[] positions = { 0, 1, 2 };
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, loadFooter(so), ErrorPolicy.STRICT)) {
            Exception e = expectThrows(
                Exception.class,
                () -> extractor.extract(new String[] { "v" }, new DataType[] { DataType.BOOLEAN }, positions, blockFactory)
            );
            assertThat(e.getMessage(), containsString("cannot be read as its declared type [boolean]"));
        }
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, loadFooter(so), ErrorPolicy.PERMISSIVE)) {
            for (int batch = 0; batch < 2; batch++) {
                Block[] blocks = extractor.extract(new String[] { "v" }, new DataType[] { DataType.BOOLEAN }, positions, blockFactory);
                try (Block block = blocks[0]) {
                    assertTrue(block.areAllValuesNull());
                }
            }
        }
        List<String> warnings = drainWarnings();
        assertEquals(
            "one detail across batches, got: " + warnings,
            1,
            warnings.stream().filter(w -> w.equals("column [v]: [long] in the file, [boolean] in the query")).count()
        );
        assertTrue(
            "the eager scan's summary, got: " + warnings,
            warnings.stream()
                .anyMatch(w -> w.startsWith("Some columns in [") && w.endsWith("] have a type the query cannot read; returning null"))
        );
    }

    public void testDeferredDeclaredCoercionWarningsRouteToSuppliedSink() throws IOException {
        // A declared long over unparseable string tokens null-fills each bad value on the deferred path and
        // records a per-value coercion Warning. When a driver-thread sink is supplied, every such warning must
        // reach that sink (the budget-gated relay) and not this thread's HeaderWarning context.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("v")
            .named("strings");
        byte[] data = writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                Group g = factory.newGroup();
                g.add("v", "notanumber" + i);
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 1024L);
        StorageObject so = createStorageObject(data);
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory).withDeclaredTypeColumns(Set.of("v"));
        List<String> sink = new ArrayList<>();
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, loadFooter(so), ErrorPolicy.PERMISSIVE, sink::add)) {
            long[] positions = { 0, 1, 2 };
            Block[] blocks = extractor.extract(new String[] { "v" }, new DataType[] { DataType.LONG }, positions, blockFactory);
            try (Block block = blocks[0]) {
                assertEquals(3, block.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertTrue("an unparseable long token null-fills its cell", block.isNull(i));
                }
            }
        }
        assertTrue(
            "per-value coercion warnings must reach the supplied sink, got: " + sink,
            sink.stream().anyMatch(w -> w.contains("cannot read ["))
        );
        List<String> leaked = drainWarnings();
        assertTrue(
            "no coercion warning may leak to this thread's HeaderWarning context when a sink is supplied, got: " + leaked,
            leaked.stream().noneMatch(w -> w.contains("cannot read ["))
        );
    }

    private byte[] writeSingleInt64File(long[] values) throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("longs");
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(values.length);
            for (long v : values) {
                Group g = factory.newGroup();
                g.add("v", v);
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 1024L);
    }

    public void testExtractEmptyPositionsReturnsEmptyBlock() throws IOException {
        byte[] data = writeIntFile(10);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            Block block = extractor.extract("v", new long[0], blockFactory);
            try {
                assertEquals(0, block.getPositionCount());
            } finally {
                block.close();
            }
        }
    }

    public void testExtractRejectsRowPositionColumn() throws IOException {
        byte[] data = writeIntFile(5);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            expectThrows(
                IllegalArgumentException.class,
                () -> extractor.extract(ColumnExtractor.ROW_POSITION_COLUMN, new long[] { 0 }, blockFactory)
            );
        }
    }

    public void testExtractRejectsOutOfRangePositions() throws IOException {
        byte[] data = writeIntFile(5);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            expectThrows(IllegalArgumentException.class, () -> extractor.extract("v", new long[] { -1 }, blockFactory));
            expectThrows(IllegalArgumentException.class, () -> extractor.extract("v", new long[] { 5 }, blockFactory));
        }
    }

    /**
     * A Parquet {@code LIST} of struct maps to {@link DataType#UNSUPPORTED}, so
     * {@code resolveColumnInfo} returns null. Deferred extract must emit a constant-null block of
     * the requested length rather than throw — the same fill the eager scan uses.
     */
    public void testExtractUnsupportedColumnIsConstantNull() throws IOException {
        byte[] data = writeIntAndUnsupportedListOfStructFile(10);
        StorageObject so = createStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        MessageType schema = footer.getFileMetaData().getSchema();
        assertTrue("outputs must exist in the footer so this is UNSUPPORTED, not missing", schema.containsField("outputs"));
        assertNull(ParquetFormatReader.resolveColumnInfo(schema, "outputs"));
        assertNotNull(ParquetFormatReader.resolveColumnInfo(schema, "v"));
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            long[] positions = { 0, 3, 9 };
            try (Block block = extractor.extract("outputs", positions, blockFactory)) {
                assertAllNull(block, positions.length);
            }
        }
    }

    /**
     * A name absent from this file also resolves to null. Same constant-null fill; must not throw.
     */
    public void testExtractMissingColumnIsConstantNull() throws IOException {
        byte[] data = writeIntAndUnsupportedListOfStructFile(10);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            long[] positions = { 0, 3, 9 };
            try (Block block = extractor.extract("no_such_col", positions, blockFactory)) {
                assertAllNull(block, positions.length);
            }
        }
    }

    /**
     * Production {@code SourceExtractors} always passes planner {@code targetTypes} and every
     * deferred name in one extract call. The prefetch path must still decode the readable sibling
     * while null-filling the unsupported one; skipping stitch on the unresolved slot is what
     * prevents {@code stitchAndGather}'s "missing decoded block" ISE. Passing
     * {@code INTEGER}/{@code UNSUPPORTED} (and the reverse order) pins that a reorder which
     * dereferences {@code infos[c]} before the null-check cannot hide behind a {@code null}
     * target array.
     */
    public void testExtractMixedResolvedAndUnsupported() throws IOException {
        byte[] data = writeIntAndUnsupportedListOfStructFile(10);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            long[] positions = { 0, 3, 9 };
            Block[] blocks = extractor.extract(
                new String[] { "v", "outputs" },
                new DataType[] { DataType.INTEGER, DataType.UNSUPPORTED },
                positions,
                blockFactory
            );
            try {
                assertEquals(2, blocks.length);
                IntBlock ints = (IntBlock) blocks[0];
                assertEquals(positions.length, ints.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                }
                assertAllNull(blocks[1], positions.length);
            } finally {
                Releasables.close(blocks);
            }
            // Reverse column order so a regression that special-cases infos[0] == null and
            // null-fills the whole projection cannot hide behind {v, outputs}.
            blocks = extractor.extract(
                new String[] { "outputs", "v" },
                new DataType[] { DataType.UNSUPPORTED, DataType.INTEGER },
                positions,
                blockFactory
            );
            try {
                assertEquals(2, blocks.length);
                assertAllNull(blocks[0], positions.length);
                IntBlock ints = (IntBlock) blocks[1];
                assertEquals(positions.length, ints.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                }
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * The packed-sort scheme inside {@code Bucket.sortAndDedup} packs each input slot index into
     * the low {@code INDEX_BITS} of a long; if the input batch ever exceeds that capacity, slot
     * collisions silently corrupt the sort. The extractor enforces the local invariant on entry
     * to {@link ColumnExtractor#extract} so the failure mode is a clear exception rather than
     * miscompacted output.
     */
    public void testExtractRejectsBatchAboveSortCapacity() throws IOException {
        byte[] data = writeIntFile(5);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            // 1 << 14 == 16_384, the per-batch capacity of the packed sort. Anything above must be
            // rejected without ever reaching {@code sortAndDedup}.
            long[] tooMany = new long[(1 << 14) + 1];
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> extractor.extract("v", tooMany, blockFactory));
            assertThat(e.getMessage(), containsString("packed-sort capacity"));
        }
    }

    /**
     * List columns (Parquet {@code maxRepetitionLevel > 0}, ESQL multi-value blocks) take the
     * repetition-aware sparse path. The extractor must (a) skip all rows preceding each survivor
     * via its repetition-aware sparse skip, (b) materialize the surviving rows via
     * {@link ParquetColumnDecoding#readListColumn}, and (c) preserve list values, including
     * empty and null lists, exactly as written.
     */
    public void testExtractListColumn() throws IOException {
        byte[] data = writeIntListFile(60);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            assertEquals(60, extractor.rowCount());
            // Pick out-of-order, non-adjacent positions covering: a row with an empty list, a
            // row with a multi-element list, and a row with a singleton list. The skip/read
            // loop has to advance past several null / empty rows in between to reach the
            // requested ones; getting any of them wrong (off-by-one in the rep-level walk)
            // would shift the values.
            // First sanity-check: read a single non-trivial row in isolation. Row 17 has listLen = 2.
            try (Block block = extractor.extract("vals", new long[] { 17 }, blockFactory)) {
                IntBlock ints = (IntBlock) block;
                assertEquals(1, ints.getPositionCount());
                assertEquals("row 17 valueCount", 2, ints.getValueCount(0));
                int fv = ints.getFirstValueIndex(0);
                assertEquals("row 17 element 0", 170, ints.getInt(fv));
                assertEquals("row 17 element 1", 171, ints.getInt(fv + 1));
            }
            long[] positions = { 30, 5, 17 };
            try (Block block = extractor.extract("vals", positions, blockFactory)) {
                IntBlock ints = (IntBlock) block;
                assertEquals(positions.length, ints.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    int row = (int) positions[i];
                    int listLen = row % 5;
                    assertEquals("position count mismatch at output slot " + i, listLen, ints.getValueCount(i));
                    int firstValue = ints.getFirstValueIndex(i);
                    for (int k = 0; k < listLen; k++) {
                        assertEquals("value at row " + row + " element " + k, row * 10 + k, ints.getInt(firstValue + k));
                    }
                }
            }
        }
    }

    public void testExtractMalformedListRecoversBeforeSparseSkip() throws IOException {
        byte[] data = ParquetFormatReaderTests.ARROW_GH_45185;
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        List<String> warnings = new ArrayList<>();
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(
                storageObject,
                reader,
                loadFooter(storageObject),
                ErrorPolicy.PERMISSIVE,
                warnings::add
            );
            Block block = extractor.extract("x", new long[] { 1, 4 }, blockFactory)
        ) {
            IntBlock ints = (IntBlock) block;
            assertEquals(2, ints.getPositionCount());
            int first = ints.getFirstValueIndex(0);
            assertEquals(2, ints.getValueCount(0));
            assertEquals(3, ints.getInt(first));
            assertEquals(4, ints.getInt(first + 1));
            assertEquals(1, ints.getValueCount(1));
            assertEquals(9, ints.getInt(ints.getFirstValueIndex(1)));
        }
        assertThat(warnings, hasItem(containsString("[1] list values dropped")));
    }

    public void testExtractMalformedListDoesNotRechargeRecoveryAcrossCalls() throws IOException {
        byte[] data = ParquetFormatReaderTests.ARROW_GH_45185;
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        ErrorPolicy oneError = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1, 0.0, false);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, loadFooter(storageObject), oneError);
            Block first = extractor.extract("x", new long[] { 1 }, blockFactory);
            Block second = extractor.extract("x", new long[] { 4 }, blockFactory)
        ) {
            assertEquals(2, ((IntBlock) first).getValueCount(0));
            assertEquals(1, ((IntBlock) second).getValueCount(0));
        }
    }

    public void testExtractMalformedListFailsStrictlyDuringSparseSkip() throws IOException {
        byte[] data = ParquetFormatReaderTests.ARROW_GH_45185;
        StorageObject storageObject = createStorageObject(data);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(storageObject, reader, loadFooter(storageObject), ErrorPolicy.STRICT)) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> extractor.extract("x", new long[] { 1 }, blockFactory)
            );
            assertThat(e.getMessage(), allOf(containsString("column [x]"), containsString("row group [1]")));
        }
    }

    /**
     * The deferred sparse-lookup path drops null list elements for the same reason the eager scan does — an ES|QL
     * multivalue cannot hold null — so it must announce the loss for the same reason too. Without this the answer a
     * query gets would depend on whether extraction was deferred, which is the one thing the extractor exists to
     * rule out. The notice must also name the attribute the query used, not the physical leaf path
     * {@code vals.list.element}.
     */
    public void testExtractListColumnAnnouncesDroppedNullElements() throws IOException {
        org.apache.parquet.schema.Type intList = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("vals");
        byte[] data = writeFile(new MessageType("ints_list", intList), factory -> {
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                Group g = factory.newGroup();
                Group vals = g.addGroup("vals");
                vals.addGroup("list").append("element", i);
                vals.addGroup("list"); // null element
                groups.add(g);
            }
            return groups;
        }, 64 * 1024 * 1024L);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            // Non-adjacent positions so decodeList makes several readListColumn calls: the notice is still one line.
            try (Block block = extractor.extract("vals", new long[] { 1, 4, 9 }, blockFactory)) {
                IntBlock ints = (IntBlock) block;
                assertEquals(3, ints.getPositionCount());
                for (int slot = 0; slot < 3; slot++) {
                    assertEquals("the null element is dropped", 1, ints.getValueCount(slot));
                }
            }
        }
        List<String> warnings = drainWarnings();
        assertThat(warnings, hasItem(ParquetColumnDecoding.nullListElementsMessage("vals")));
        assertThat(warnings, hasItem(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY));
        assertEquals("one summary + one detail, not one per decoded run: " + warnings, 2, warnings.size());
    }

    public void testExtractListAcrossRowGroupsWithDuplicates() throws IOException {
        byte[] data = writeMultiRowGroupIntListFile(500);
        StorageObject so = createStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);
        assertTrue("expected multiple row groups", fullFooter.getBlocks().size() >= 2);

        long rowInSecondGroup = fullFooter.getBlocks().get(0).getRowCount() + 1;
        long emptyRowInSecondGroup = nextRowDivisibleByFive(fullFooter.getBlocks().get(0).getRowCount());
        long[] positions = { 1, rowInSecondGroup, rowInSecondGroup, 1, 0, emptyRowInSecondGroup, emptyRowInSecondGroup, 0 };
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE);
            Block block = extractor.extract("vals", positions, blockFactory)
        ) {
            IntBlock ints = (IntBlock) block;
            assertEquals(positions.length, ints.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                assertIntListRow(ints, i, (int) positions[i]);
            }
        }
    }

    private static LimitedBreaker closeFaultBreaker(
        AtomicInteger closeReleases,
        int throwAtRelease,
        AtomicBoolean threw,
        @org.elasticsearch.core.Nullable String extraFrameSuffix,
        String message
    ) {
        return new LimitedBreaker("close-fault", ByteSizeValue.ofMb(64)) {
            @Override
            public void addWithoutBreaking(long bytes) {
                super.addWithoutBreaking(bytes);
                if (bytes < 0) {
                    boolean match = StackWalker.getInstance().walk(frames -> {
                        boolean[] flags = new boolean[2];
                        flags[1] = extraFrameSuffix == null;
                        frames.forEach(f -> {
                            if (f.getClassName().endsWith("ParquetReadFailures")
                                && f.getMethodName().equals("closeConsumedOrReleaseReplacement")) {
                                flags[0] = true;
                            }
                            if (extraFrameSuffix != null
                                && f.getClassName().endsWith(extraFrameSuffix)
                                && f.getMethodName().equals("closeInternal")) {
                                flags[1] = true;
                            }
                        });
                        return flags[0] && flags[1];
                    });
                    if (match && closeReleases.incrementAndGet() == throwAtRelease && threw.compareAndSet(false, true)) {
                        throw new AssertionError(message);
                    }
                }
            }
        };
    }

    public void testStitchAndGatherCloseErrorReleasesOnceWithoutDoubleClose() throws IOException {
        byte[] data = writeMultiRowGroupFile(2000);
        StorageObject so = createStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);
        assertTrue("expected at least 3 row groups, got " + fullFooter.getBlocks().size(), fullFooter.getBlocks().size() >= 3);

        long pos0 = 1L;
        long pos1 = fullFooter.getBlocks().get(0).getRowCount() + 1L;
        long pos2 = fullFooter.getBlocks().get(0).getRowCount() + fullFooter.getBlocks().get(1).getRowCount() + 1L;

        AtomicInteger closeReleases = new AtomicInteger();
        AtomicBoolean threwOnMiddleChunk = new AtomicBoolean();
        LimitedBreaker breaker = closeFaultBreaker(closeReleases, 2, threwOnMiddleChunk, null, "middle chunk close boom");
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(trackingFactory);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            AssertionError err = expectThrows(
                AssertionError.class,
                () -> extractor.extract("v", new long[] { pos0, pos1, pos2 }, trackingFactory)
            );
            assertEquals("middle chunk close boom", err.getMessage());
            assertTrue("expected middle chunk close failure to trigger", threwOnMiddleChunk.get());
            assertEquals("no double-release failure may be suppressed", 0, err.getSuppressed().length);
            assertEquals("all bucket blocks and replacement must be released", 0L, breaker.getUsed());
        }

        // Verify stitchAndGather's single-source closeConsumedOrReleaseReplacement(filtered, toClose)
        // uses fixed-arity close without allocating a Releasable[] varargs array.
        AtomicBoolean checkedToClose = new AtomicBoolean();
        AtomicBoolean toCloseNoVarargs = new AtomicBoolean();
        LimitedBreaker singleCloseCheckBreaker = new LimitedBreaker("single-close-check", ByteSizeValue.ofMb(64)) {
            final AtomicInteger closes = new AtomicInteger();

            @Override
            public void addWithoutBreaking(long bytes) {
                super.addWithoutBreaking(bytes);
                if (bytes < 0
                    && StackWalker.getInstance()
                        .walk(
                            frames -> frames.anyMatch(
                                f -> f.getClassName().endsWith("ParquetReadFailures")
                                    && f.getMethodName().equals("closeConsumedOrReleaseReplacement")
                            )
                        )
                    && closes.incrementAndGet() == 4) {
                    checkedToClose.set(true);
                    toCloseNoVarargs.set(PageColumnReaderCorrectnessTests.hasNoParquetReadFailuresVarargsOnStack());
                }
            }
        };
        BlockFactory checkFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(singleCloseCheckBreaker).build();
        ParquetFormatReader checkReader = new ParquetFormatReader(checkFactory);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, checkReader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            try (Block result = extractor.extract("v", new long[] { pos0, pos1, pos2 }, checkFactory)) {
                assertEquals(3, result.getPositionCount());
            }
            assertTrue("expected closeConsumedOrReleaseReplacement(filtered, toClose) to run", checkedToClose.get());
            assertTrue("stitchAndGather single-source close must not allocate varargs array", toCloseNoVarargs.get());
            assertEquals(0L, singleCloseCheckBreaker.getUsed());
        }
    }

    public void testDecodeListCloseErrorReleasesOnceWithoutDoubleClose() throws IOException {
        byte[] data = writeIntListFile(20);
        StorageObject so = createStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);

        AtomicInteger closeReleases = new AtomicInteger();
        AtomicBoolean threwOnMiddleChunk = new AtomicBoolean();
        LimitedBreaker breaker = closeFaultBreaker(closeReleases, 2, threwOnMiddleChunk, "Vector", "middle list chunk close boom");
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(trackingFactory);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            AssertionError err = expectThrows(
                AssertionError.class,
                () -> extractor.extract("vals", new long[] { 1L, 3L, 5L }, trackingFactory)
            );
            assertEquals("middle list chunk close boom", err.getMessage());
            assertTrue("expected middle list chunk close failure to trigger", threwOnMiddleChunk.get());
            assertEquals("no double-release failure may be suppressed", 0, err.getSuppressed().length);
            assertEquals("all list chunks and replacement must be released", 0L, breaker.getUsed());
        }
    }

    public void testDecodeListConcatErrorReleasesChunks() throws IOException {
        byte[] data = writeIntListFile(20);
        StorageObject so = createStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);

        AtomicBoolean threwOnConcat = new AtomicBoolean();
        LimitedBreaker concatErrorBreaker = PageColumnReaderCorrectnessTests.concatErrorBreaker(threwOnConcat, "list concat OOM");
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(concatErrorBreaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(trackingFactory);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            OutOfMemoryError err = expectThrows(
                OutOfMemoryError.class,
                () -> extractor.extract("vals", new long[] { 1L, 3L, 5L }, trackingFactory)
            );
            assertEquals("list concat OOM", err.getMessage());
            assertTrue("expected list concat Error to trigger", threwOnConcat.get());
            assertEquals("all list chunks must be released on Error", 0L, concatErrorBreaker.getUsed());
        }
    }

    /**
     * List-column variant of the null-leading concat coverage. Non-adjacent survivor positions
     * whose leading run(s) are empty lists ({@code i % 5 == 0}) force {@code decodeList} to emit
     * multiple run chunks with a null/empty-leading chunk first, then route them through
     * {@link BlockChunks#concat}. Unlike the flat and gather paths the list decoder never emits a
     * {@code ConstantNullBlock} (its runs are always typed multi-value blocks), so this guards the
     * list concat path's correctness rather than the exact null-first-chunk crash shape.
     */
    public void testExtractListColumnNullLeadingRun() throws IOException {
        byte[] data = writeIntListFile(60);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            // Rows 0 and 5 are empty lists (listLen == 0); row 17 has listLen 2. Three
            // non-adjacent positions => three separate runs => concat with two empty-leading chunks.
            long[] positions = { 0, 5, 17 };
            try (Block block = extractor.extract("vals", positions, blockFactory)) {
                IntBlock ints = (IntBlock) block;
                assertEquals(3, ints.getPositionCount());
                assertEquals("row 0 empty list", 0, ints.getValueCount(0));
                assertEquals("row 5 empty list", 0, ints.getValueCount(1));
                assertEquals("row 17 valueCount", 2, ints.getValueCount(2));
                int fv = ints.getFirstValueIndex(2);
                assertEquals("row 17 element 0", 170, ints.getInt(fv));
                assertEquals("row 17 element 1", 171, ints.getInt(fv + 1));
            }
        }
    }

    /**
     * Performance regression guard for the targeted-extraction path. The extractor must only
     * fetch bytes from row groups that actually own a surviving position; visiting all row
     * groups was the catastrophic forward-scan regression observed on S3 (see PR description).
     * A tracking {@link StorageObject} records the byte ranges read on every {@code newStream}
     * call, and we assert the read window is contained in the spans of the targeted row groups
     * plus any small footer/metadata reads, rather than spanning the whole file.
     */
    public void testExtractTouchesOnlyTargetedRowGroups() throws IOException {
        // Use a larger row count so the small-budget writer produces ≥3 row groups; with 500
        // rows the writer typically emits 2 groups, which doesn't exercise the "third group is
        // never touched" assertion.
        byte[] data = writeMultiRowGroupFile(2000);
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);
        // Sanity check: the writer's small budget produces multiple row groups so there is a
        // real opportunity to skip groups.
        assertTrue("expected multiple row groups, got " + fullFooter.getBlocks().size(), fullFooter.getBlocks().size() >= 3);

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            // Pick a single survivor — the whole point of the targeted path is "1 survivor → 1
            // row group visited". The chosen position is in the second row group; we then check
            // no read range overlaps the first or third group's chunk space.
            BlockMetaData firstGroup = fullFooter.getBlocks().get(0);
            BlockMetaData secondGroup = fullFooter.getBlocks().get(1);
            BlockMetaData thirdGroup = fullFooter.getBlocks().get(2);
            long survivorLocal = firstGroup.getRowCount() + 1;
            so.reads.clear();
            try (Block block = extractor.extract("v", new long[] { survivorLocal }, blockFactory)) {
                IntBlock ints = (IntBlock) block;
                assertEquals(1, ints.getPositionCount());
                assertEquals((int) survivorLocal, ints.getInt(0));
            }
            long firstStart = firstGroup.getStartingPos();
            long firstEnd = firstStart + firstGroup.getCompressedSize();
            long thirdStart = thirdGroup.getStartingPos();
            long thirdEnd = thirdStart + thirdGroup.getCompressedSize();
            // Allow footer / dictionary header reads (they sit outside any row group's
            // compressed-chunk window). Any read that lands inside the first or third group's
            // chunk window is a regression — we should never touch those groups.
            for (long[] r : so.reads) {
                long readStart = r[0];
                long readEnd = readStart + r[1];
                assertFalse(
                    "extractor read overlapped first row group: read=["
                        + readStart
                        + ","
                        + readEnd
                        + "), group=["
                        + firstStart
                        + ","
                        + firstEnd
                        + ")",
                    overlaps(readStart, readEnd, firstStart, firstEnd)
                );
                assertFalse(
                    "extractor read overlapped third row group: read=["
                        + readStart
                        + ","
                        + readEnd
                        + "), group=["
                        + thirdStart
                        + ","
                        + thirdEnd
                        + ")",
                    overlaps(readStart, readEnd, thirdStart, thirdEnd)
                );
            }
            // Sanity: at least one read must have hit the second row group's chunk window.
            long secondStart = secondGroup.getStartingPos();
            long secondEnd = secondStart + secondGroup.getCompressedSize();
            boolean touchedSecond = false;
            for (long[] r : so.reads) {
                if (overlaps(r[0], r[0] + r[1], secondStart, secondEnd)) {
                    touchedSecond = true;
                    break;
                }
            }
            assertTrue("expected at least one read inside second row group window", touchedSecond);
        }
    }

    private static boolean overlaps(long aStart, long aEnd, long bStart, long bEnd) {
        return aStart < bEnd && bStart < aEnd;
    }

    /**
     * F-2 invariant: a multi-column {@code extract} call must coalesce I/O across columns rather
     * than fanning out one batch per column. With three sibling columns in the same row groups,
     * the per-(row-group, column) chunks are physically adjacent, so a single coalesced fetch
     * should resolve to roughly the same number of read calls as a single-column extract on the
     * same row groups — never N× more (where N is the column count). A regression that called
     * the single-column overload N times would show roughly N× the read calls of the
     * single-column baseline; this test hard-bounds the multi-column read count to be no more
     * than 2× the single-column count, which is far below the "one batch per column" failure
     * mode while still tolerating any necessary metadata-style follow-up reads.
     */
    public void testExtractMultipleColumnsCoalescesIO() throws IOException {
        byte[] data = writeMixedTypeMultiRowGroupFile(2000);
        ParquetMetadata fullFooter = loadFooter(new TrackingStorageObject(data));
        assertTrue("expected multiple row groups, got " + fullFooter.getBlocks().size(), fullFooter.getBlocks().size() >= 3);

        // Pick three survivors spread across row groups so the multi-column path has to visit
        // more than one bucket. The actual chosen positions don't matter beyond "land in three
        // different row groups" — the test asserts read-count behaviour, not data correctness
        // (which is covered by the other extractor tests).
        long[] survivors = new long[] {
            0L,                                                        // first row group
            fullFooter.getBlocks().get(0).getRowCount() + 1,           // second row group
            fullFooter.getBlocks().get(0).getRowCount() + fullFooter.getBlocks().get(1).getRowCount() + 1 };

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);

        // Baseline: single-column extract, count the reads.
        TrackingStorageObject baselineSo = new TrackingStorageObject(data);
        int singleColumnReads;
        try (ColumnExtractor extractor = new ParquetColumnExtractor(baselineSo, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            baselineSo.reads.clear();
            try (Block block = extractor.extract("v_int", survivors, blockFactory)) {
                assertEquals(survivors.length, block.getPositionCount());
            }
            singleColumnReads = baselineSo.reads.size();
        }
        assertTrue("baseline single-column extract should issue at least one read", singleColumnReads > 0);

        // Multi-column extract: the F-2 path. Three columns in one call.
        TrackingStorageObject multiSo = new TrackingStorageObject(data);
        int multiColumnReads;
        try (ColumnExtractor extractor = new ParquetColumnExtractor(multiSo, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            multiSo.reads.clear();
            Block[] blocks = extractor.extract(new String[] { "v_int", "v_long", "v_str" }, null, survivors, blockFactory);
            try {
                assertEquals(3, blocks.length);
                for (Block b : blocks) {
                    assertEquals(survivors.length, b.getPositionCount());
                }
            } finally {
                org.elasticsearch.core.Releasables.closeExpectNoException(blocks);
            }
            multiColumnReads = multiSo.reads.size();
        }

        // F-2 invariant: multi-column read count must NOT scale with the column count. A
        // regression that called extract per column would show ~3× the baseline. Allow up to 2×
        // to absorb any incidental coalescing-edge differences (e.g., a separator that splits a
        // merged range), well below the "fan out per column" failure mode.
        assertTrue(
            "multi-column extract issued "
                + multiColumnReads
                + " reads, expected <= 2 × single-column baseline ("
                + singleColumnReads
                + ")",
            multiColumnReads <= 2 * singleColumnReads
        );
    }

    /**
     * Verifies that per-row-group prefetches are dispatched in parallel: bucket B's
     * {@code readBytesAsync} must be issued before bucket A's read returns. This is the parallel
     * dispatch property that lets the slowest GET no longer dominate end-to-end latency.
     *
     * <p>The fixture: three survivors in three different row groups, fed to an async storage
     * object that holds the first response until both dispatches have been observed. If the
     * extractor still serialised on one read at a time (e.g., {@code prefetch().join()} inside a
     * loop) the test would hang on the latch and time out.
     */
    public void testExtractDispatchesPrefetchesInParallel() throws Exception {
        byte[] data = writeMultiRowGroupFile(2000);
        ParquetMetadata fullFooter = loadFooter(new TrackingStorageObject(data));
        assertTrue("expected at least 3 row groups", fullFooter.getBlocks().size() >= 3);

        // Survivors landing in three distinct row groups → three buckets → three prefetches.
        long rg0Rows = fullFooter.getBlocks().get(0).getRowCount();
        long rg1Rows = fullFooter.getBlocks().get(1).getRowCount();
        long[] survivors = new long[] { 0L, rg0Rows + 1, rg0Rows + rg1Rows + 1 };

        // Compute the on-disk byte windows for each row group's column chunks; those are the
        // requests we want to gate on the latch (other reads — footer probe / metadata — must
        // pass through immediately so the extractor can boot up).
        long[][] rgWindows = new long[3][2];
        for (int i = 0; i < 3; i++) {
            BlockMetaData rg = fullFooter.getBlocks().get(i);
            rgWindows[i][0] = rg.getStartingPos();
            rgWindows[i][1] = rg.getStartingPos() + rg.getCompressedSize();
        }

        ExecutorService ioExecutor = Executors.newFixedThreadPool(4);
        try {
            BlockingChunkStorageObject blocking = new BlockingChunkStorageObject(data, ioExecutor, rgWindows);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
            try (ColumnExtractor extractor = new ParquetColumnExtractor(blocking, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
                blocking.armLatch();
                Thread t = new Thread(() -> {
                    try (Block b = extractor.extract("v", survivors, blockFactory)) {
                        assertEquals(survivors.length, b.getPositionCount());
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }, "extract-driver");
                t.setDaemon(true);
                t.start();

                // Wait until at least 3 chunk-window dispatches have been observed without
                // releasing any. If the extractor were serialising prefetches we would only ever
                // see one in-flight at a time and this would time out.
                assertTrue(
                    "expected 3 in-flight chunk prefetches; observed "
                        + blocking.observedDispatches.get()
                        + " — extractor likely serialised the prefetch loop",
                    blocking.dispatchedAtLeast.await(15, TimeUnit.SECONDS)
                );

                // All three are concurrently in flight: now release them and let extract finish.
                blocking.release();
                t.join(30_000);
                assertFalse("extract did not complete after release", t.isAlive());
            }
        } finally {
            ioExecutor.shutdownNow();
        }
    }

    /**
     * A cancelled extract must return on the cancellation signal, not when the outstanding
     * column-chunk GET completes. {@code join()} on the prefetch future fails this: the extract
     * thread stays parked until {@link BlockingChunkStorageObject#release()}.
     */
    public void testCancelledExtractReleasesTheThreadBeforeTheReadCompletes() throws Exception {
        byte[] data = writeMultiRowGroupFile(2000);
        ParquetMetadata fullFooter = loadFooter(new TrackingStorageObject(data));
        assertTrue("expected at least 3 row groups", fullFooter.getBlocks().size() >= 3);

        long rg0Rows = fullFooter.getBlocks().get(0).getRowCount();
        long rg1Rows = fullFooter.getBlocks().get(1).getRowCount();
        long[] survivors = new long[] { 0L, rg0Rows + 1, rg0Rows + rg1Rows + 1 };

        long[][] rgWindows = new long[3][2];
        for (int i = 0; i < 3; i++) {
            BlockMetaData rg = fullFooter.getBlocks().get(i);
            rgWindows[i][0] = rg.getStartingPos();
            rgWindows[i][1] = rg.getStartingPos() + rg.getCompressedSize();
        }

        ExecutorService ioExecutor = Executors.newFixedThreadPool(4);
        try {
            BlockingChunkStorageObject blocking = new BlockingChunkStorageObject(data, ioExecutor, rgWindows);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
            AtomicBoolean cancelled = new AtomicBoolean();
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            CountDownLatch returned = new CountDownLatch(1);
            try (ColumnExtractor extractor = new ParquetColumnExtractor(blocking, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
                blocking.armLatch();
                Thread t = new Thread(() -> {
                    try {
                        StorageRetryCancellation.runWithCancellation(cancelled::get, () -> {
                            try (Block b = extractor.extract("v", survivors, blockFactory)) {
                                thrown.set(new AssertionError("extract returned " + b.getPositionCount() + " positions"));
                            }
                        });
                    } catch (Throwable e) {
                        thrown.set(e);
                    } finally {
                        returned.countDown();
                    }
                }, "extract-driver");
                t.setDaemon(true);
                t.start();

                assertTrue(
                    "expected 3 in-flight chunk prefetches; observed " + blocking.observedDispatches.get(),
                    blocking.dispatchedAtLeast.await(15, TimeUnit.SECONDS)
                );
                cancelled.set(true);
                assertTrue("extract did not return within 5s of cancellation", returned.await(5, TimeUnit.SECONDS));
                assertThat(thrown.get(), instanceOf(TaskCancelledException.class));
            } finally {
                blocking.release();
            }
        } finally {
            ioExecutor.shutdownNow();
        }
    }

    /**
     * After the first bucket lands, look-ahead GETs may already be done. {@code waitForNextCompleted}
     * then returns those slots on its fast path without reading the cancel signal; taking their
     * value through {@code .get()} would keep decoding. First decode waits until every dispatched
     * GET has completed, then flips cancel, so the leftover value-take is the site that must abort.
     * A missed {@code PrefetchedChunks.release} would leave the dedicated watermark hold.
     */
    public void testCancelledExtractAfterFirstBucketReleasesLandedChunks() throws Exception {
        byte[] data = writeMultiRowGroupFile(2000);
        ParquetMetadata fullFooter = loadFooter(new TrackingStorageObject(data));
        assertTrue("expected at least 3 row groups", fullFooter.getBlocks().size() >= 3);

        long rg0Rows = fullFooter.getBlocks().get(0).getRowCount();
        long rg1Rows = fullFooter.getBlocks().get(1).getRowCount();
        long[] survivors = new long[] { 0L, rg0Rows + 1, rg0Rows + rg1Rows + 1 };

        long[][] rgWindows = new long[3][2];
        for (int i = 0; i < 3; i++) {
            BlockMetaData rg = fullFooter.getBlocks().get(i);
            rgWindows[i][0] = rg.getStartingPos();
            rgWindows[i][1] = rg.getStartingPos() + rg.getCompressedSize();
        }

        ExecutorService ioExecutor = Executors.newFixedThreadPool(4);
        try {
            BlockingChunkStorageObject blocking = new BlockingChunkStorageObject(data, ioExecutor, rgWindows);
            AtomicBoolean cancelled = new AtomicBoolean();
            AtomicInteger blockCharges = new AtomicInteger();
            TrackingCircuitBreaker trackingBreaker = new TrackingCircuitBreaker() {
                @Override
                public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                    super.addEstimateBytesAndMaybeBreak(bytes, label);
                    if (bytes > 0 && "<esql_block_factory>".equals(label)) {
                        try {
                            assertTrue(
                                "look-ahead GETs still in flight at first decode",
                                blocking.awaitDispatchedReadsCompleted(15, TimeUnit.SECONDS)
                            );
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        cancelled.set(true);
                        blockCharges.incrementAndGet();
                    }
                }
            };
            BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(trackingBreaker).build();
            ParquetIoWatermark watermark = new ParquetIoWatermark(64 * 1024 * 1024);
            ParquetFormatReader reader = new ParquetFormatReader(trackingFactory).withIoWatermark(watermark);
            AtomicReference<Throwable> thrown = new AtomicReference<>();
            CountDownLatch returned = new CountDownLatch(1);
            try (ColumnExtractor extractor = new ParquetColumnExtractor(blocking, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
                blocking.armLatch();
                Thread t = new Thread(() -> {
                    try {
                        StorageRetryCancellation.runWithCancellation(cancelled::get, () -> {
                            try (Block b = extractor.extract("v", survivors, trackingFactory)) {
                                thrown.set(new AssertionError("extract returned " + b.getPositionCount() + " positions"));
                            }
                        });
                    } catch (Throwable e) {
                        thrown.set(e);
                    } finally {
                        returned.countDown();
                    }
                }, "extract-second-wait");
                t.setDaemon(true);
                t.start();

                assertTrue(
                    "expected 3 in-flight chunk prefetches; observed " + blocking.observedDispatches.get(),
                    blocking.dispatchedAtLeast.await(15, TimeUnit.SECONDS)
                );
                blocking.release();
                assertTrue("extract did not return within 5s of first-bucket cancel", returned.await(5, TimeUnit.SECONDS));
                assertThat(thrown.get(), instanceOf(TaskCancelledException.class));
                assertTrue("first bucket must have started decoding before cancel", blockCharges.get() > 0);
            }
            assertBusy(() -> assertEquals("missed PrefetchedChunks.release leaks the watermark hold", 0L, watermark.used()));
        } finally {
            ioExecutor.shutdownNow();
        }
    }

    /**
     * Later buckets are look-ahead on {@link ParquetIoWatermark}. A 1-byte cap admits the first
     * group as the node-wide overshoot and serialises the rest; extract must still finish.
     */
    public void testExtractWithTinyIoWatermark() throws IOException {
        byte[] data = writeMultiRowGroupFile(2000);
        StorageObject so = createStorageObject(data);
        ParquetMetadata fullFooter = loadFooter(so);
        assertTrue("expected multiple row groups", fullFooter.getBlocks().size() >= 3);
        long rg0Rows = fullFooter.getBlocks().get(0).getRowCount();
        long rg1Rows = fullFooter.getBlocks().get(1).getRowCount();
        long[] survivors = new long[] { 0L, rg0Rows + 1, rg0Rows + rg1Rows + 1 };
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withIoWatermark(new ParquetIoWatermark(1));
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, fullFooter, ErrorPolicy.PERMISSIVE)) {
            try (Block block = extractor.extract("v", survivors, blockFactory)) {
                IntBlock ints = (IntBlock) block;
                assertEquals(survivors.length, ints.getPositionCount());
                for (int i = 0; i < survivors.length; i++) {
                    assertEquals((int) survivors[i], ints.getInt(i));
                }
            }
        }
    }

    /**
     * Struct-leaf columns (e.g. {@code "event.action"}) must be extractable via the deferred
     * TopN path. The two bugs this exercises: (1) {@code resolveColumnInfo} previously returned
     * {@code null} for dotted names because it only checked top-level fields; (2)
     * {@code decodeBucketsAsTheyArrive} called {@code schema.getType(columnName)} which throws
     * for dotted names. The multi-row-group setup forces the cross-bucket code path.
     */
    public void testExtractStructLeafColumns() throws IOException {
        byte[] data = writeStructFile(200);
        StorageObject so = createStorageObject(data);
        try (ColumnExtractor extractor = newFullFileExtractor(so)) {
            assertEquals(200, extractor.rowCount());
            long[] positions = { 0, 50, 99, 100, 150, 199 };

            try (Block strBlock = extractor.extract("event.action", positions, blockFactory)) {
                BytesRefBlock strs = (BytesRefBlock) strBlock;
                assertEquals(positions.length, strs.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals("action-" + positions[i], strs.getBytesRef(i, new org.apache.lucene.util.BytesRef()).utf8ToString());
                }
            }

            try (Block intBlock = extractor.extract("event.id", positions, blockFactory)) {
                IntBlock ints = (IntBlock) intBlock;
                assertEquals(positions.length, ints.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                }
            }

            // Also validate that the per-column schema and projection are built
            // correctly when multiple dotted names are resolved in one pass.
            Block[] blocks = extractor.extract(new String[] { "event.id", "event.action" }, null, positions, blockFactory);
            try {
                IntBlock ints = (IntBlock) blocks[0];
                BytesRefBlock strs = (BytesRefBlock) blocks[1];
                assertEquals(positions.length, ints.getPositionCount());
                assertEquals(positions.length, strs.getPositionCount());
                for (int i = 0; i < positions.length; i++) {
                    assertEquals((int) positions[i], ints.getInt(i));
                    assertEquals("action-" + positions[i], strs.getBytesRef(i, new org.apache.lucene.util.BytesRef()).utf8ToString());
                }
            } finally {
                Releasables.close(blocks);
            }
        }
    }

    /**
     * Gather-path regression for #152592: the first-visited bucket's decoded block is all-null for
     * a projected nullable column and a later bucket has values. {@code stitchAndGather} then
     * concatenates a {@code ConstantNullBlock} (from the null-leading bucket) with a typed block;
     * resolving the builder type from the first bucket would poison a {@code ConstantNullBlock}
     * builder and throw. This is the random-access (LOOKUP-style) path that only "worked" before by
     * luck of bucket ordering.
     */
    public void testExtractNullLeadingBucketGather() throws IOException {
        int rows = 2000;
        byte[] data = writeNullLeadingMultiRowGroupFile(rows);
        StorageObject so = createStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        // Multiple row groups are required so position 0 (a null row, first row group -> first
        // visited bucket) and the last valued row land in different buckets, producing the
        // null-leading concatenation the fix targets.
        assertTrue("expected multiple row groups, got " + footer.getBlocks().size(), footer.getBlocks().size() >= 2);

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        // localPositions ordered {null-first, valued-later} so the all-null bucket is visited (and
        // concatenated) before the valued bucket.
        long nullPos = 0;
        long valuePos = rows - 1;
        long[] positions = { nullPos, valuePos };
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, footer, ErrorPolicy.PERMISSIVE)) {
            try (Block intBlock = extractor.extract("opt_int", positions, blockFactory)) {
                assertEquals(2, intBlock.getPositionCount());
                assertTrue("null-leading position must decode null", intBlock.isNull(0));
                IntBlock ints = (IntBlock) intBlock;
                assertFalse(ints.isNull(1));
                assertEquals((int) valuePos, ints.getInt(ints.getFirstValueIndex(1)));
            }
            try (Block strBlock = extractor.extract("opt_str", positions, blockFactory)) {
                assertEquals(2, strBlock.getPositionCount());
                assertTrue("null-leading position must decode null", strBlock.isNull(0));
                BytesRefBlock strs = (BytesRefBlock) strBlock;
                assertFalse(strs.isNull(1));
                assertEquals(
                    "row-" + valuePos,
                    strs.getBytesRef(strs.getFirstValueIndex(1), new org.apache.lucene.util.BytesRef()).utf8ToString()
                );
            }
        }
    }

    public void testPageFilteredExtractAcrossPageBoundariesAndRowBounds() throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("multi_page_int64");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 17L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        assertEquals(1, footer.getBlocks().size());
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        assertNotNull("writer must emit OffsetIndex", col.getOffsetIndexReference());
        OffsetIndex oi = readOffsetIndexForTest(data, col);
        assertTrue("expected >= 4 pages, got " + oi.getPageCount(), oi.getPageCount() >= 4);
        long secondPageStart = oi.getFirstRowIndex(1);
        long lastPageStart = oi.getFirstRowIndex(oi.getPageCount() - 1);
        long[] positions = { 0, secondPageStart - 1, secondPageStart, lastPageStart, rows - 1 };

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        long chunkStart = col.getStartingPos();
        long chunkEnd = chunkStart + col.getTotalSize();

        so.reads.clear();
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, footer, ErrorPolicy.PERMISSIVE);
            LongBlock block = (LongBlock) extractor.extract("v", positions, blockFactory)
        ) {
            assertEquals(positions.length, block.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                assertEquals(positions[i] * 17L, block.getLong(i));
            }
        }
        long filteredBytes = sumOverlappingBytes(so.reads, chunkStart, chunkEnd);
        assertTrue("expected filtered read inside chunk window", filteredBytes > 0);
        assertTrue(
            "expected filtered bytes [" + filteredBytes + "] < whole chunk [" + col.getTotalSize() + "]",
            filteredBytes < col.getTotalSize()
        );

        long[] allPositions = new long[rows];
        for (int i = 0; i < rows; i++) {
            allPositions[i] = i;
        }
        so.reads.clear();
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, footer, ErrorPolicy.PERMISSIVE);
            LongBlock all = (LongBlock) extractor.extract("v", allPositions, blockFactory)
        ) {
            assertEquals(rows, all.getPositionCount());
        }
        long wholeBytes = sumOverlappingBytes(so.reads, chunkStart, chunkEnd);
        assertTrue("expected filtered bytes [" + filteredBytes + "] < whole-chunk bytes [" + wholeBytes + "]", filteredBytes < wholeBytes);
    }

    public void testPageFilteredExtractDictionaryEncodedColumn() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("multi_page_dict");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(true)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("label", Binary.fromString("cat-" + (i % 8)));
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        assertEquals(1, footer.getBlocks().size());
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        assertNotNull("writer must emit OffsetIndex", col.getOffsetIndexReference());
        OffsetIndex oi = readOffsetIndexForTest(data, col);
        assertTrue("expected >= 4 pages, got " + oi.getPageCount(), oi.getPageCount() >= 4);
        assertNotNull("expected dictionary page range", ColumnChunkPrefetcher.dictionaryPageRange(col, col.getFirstDataPageOffset()));

        long secondPageStart = oi.getFirstRowIndex(1);
        long[] positions = { 0, secondPageStart - 1, secondPageStart, rows - 1 };
        so.reads.clear();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, footer, ErrorPolicy.PERMISSIVE);
            BytesRefBlock block = (BytesRefBlock) extractor.extract("label", positions, blockFactory)
        ) {
            assertEquals(positions.length, block.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                String actual = block.getBytesRef(block.getFirstValueIndex(i), new org.apache.lucene.util.BytesRef()).utf8ToString();
                assertEquals("cat-" + (positions[i] % 8), actual);
            }
        }
        long chunkStart = col.getStartingPos();
        long filteredBytes = sumOverlappingBytes(so.reads, chunkStart, chunkStart + col.getTotalSize());
        assertTrue(
            "expected dict-encoded filtered bytes [" + filteredBytes + "] < whole chunk [" + col.getTotalSize() + "]",
            filteredBytes > 0 && filteredBytes < col.getTotalSize()
        );
    }

    public void testPageFilteredExtractMixedFlatAndListColumns() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message mixed_flat_list {
              required int64 v;
              optional group tags (LIST) {
                repeated group list {
                  optional int32 element;
                }
              }
            }
            """);
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                Group tags = g.addGroup("tags");
                tags.addGroup("list").append("element", i);
                tags.addGroup("list").append("element", i + 100);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        assertEquals(1, footer.getBlocks().size());
        ColumnChunkMetaData flatCol = footer.getBlocks().get(0).getColumns().get(0);
        ColumnChunkMetaData listCol = footer.getBlocks().get(0).getColumns().get(1);
        OffsetIndex flatOi = readOffsetIndexForTest(data, flatCol);
        assertTrue("expected >= 4 pages for flat col", flatOi.getPageCount() >= 4);

        long[] positions = { 0, flatOi.getFirstRowIndex(1) - 1, flatOi.getFirstRowIndex(1), rows - 1 };
        so.reads.clear();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        Block[] blocks = null;
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, footer, ErrorPolicy.PERMISSIVE)) {
            blocks = extractor.extract(new String[] { "v", "tags" }, null, positions, blockFactory);
            LongBlock flat = (LongBlock) blocks[0];
            IntBlock list = (IntBlock) blocks[1];
            assertEquals(positions.length, flat.getPositionCount());
            assertEquals(positions.length, list.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                assertEquals(positions[i] * 11L, flat.getLong(i));
                assertEquals(2, list.getValueCount(i));
                int first = list.getFirstValueIndex(i);
                assertEquals((int) positions[i], list.getInt(first));
                assertEquals((int) positions[i] + 100, list.getInt(first + 1));
            }
        } finally {
            if (blocks != null) {
                Releasables.close(blocks);
            }
        }
        long flatBytes = sumOverlappingBytes(so.reads, flatCol.getStartingPos(), flatCol.getStartingPos() + flatCol.getTotalSize());
        long listBytes = sumOverlappingBytes(so.reads, listCol.getStartingPos(), listCol.getStartingPos() + listCol.getTotalSize());
        assertTrue(
            "flat column should be page-filtered: " + flatBytes + " vs " + flatCol.getTotalSize(),
            flatBytes < flatCol.getTotalSize()
        );
        assertEquals("list column should fall back to whole chunk", listCol.getTotalSize(), listBytes);
    }

    public void testPageFilteredExtractMissingOffsetIndexFallsBack() throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("no_oi_int64");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 5L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata original = loadFooter(so);
        ParquetMetadata withoutOi = stripOffsetIndexes(original);
        ColumnChunkMetaData col = withoutOi.getBlocks().get(0).getColumns().get(0);
        assertNull(col.getOffsetIndexReference());

        long[] positions = { 0, 500, rows - 1 };
        so.reads.clear();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, withoutOi, ErrorPolicy.PERMISSIVE);
            LongBlock block = (LongBlock) extractor.extract("v", positions, blockFactory)
        ) {
            assertEquals(positions.length, block.getPositionCount());
            for (int i = 0; i < positions.length; i++) {
                assertEquals(positions[i] * 5L, block.getLong(i));
            }
        }
        assertEquals("missing OffsetIndex must not issue extra metadata GETs", 1, so.reads.size());
        assertEquals(col.getTotalSize(), sumOverlappingBytes(so.reads, col.getStartingPos(), col.getStartingPos() + col.getTotalSize()));

        // Verify preloadOffsetIndexes does not probe storageObject.length() when no candidate exists.
        AtomicInteger lengthCalls = new AtomicInteger();
        StorageObject noLengthProbeSo = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                throw new AssertionError("unexpected stream");
            }

            @Override
            public InputStream newStream(long position, long length) {
                throw new AssertionError("unexpected stream");
            }

            @Override
            public long length() {
                lengthCalls.incrementAndGet();
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://no-oi-length-probe.parquet");
            }
        };
        assertNull(
            PreloadedRowGroupMetadata.preloadOffsetIndexes(
                withoutOi,
                Set.of(0),
                Set.of("v"),
                noLengthProbeSo,
                NoopCircuitBreaker.INSTANCE,
                null,
                null
            )
        );
        assertEquals("must not call storageObject.length() when no OffsetIndex candidate exists", 0, lengthCalls.get());
        StorageRetryCancellation.runWithCancellation(
            () -> true,
            () -> expectThrows(
                TaskCancelledException.class,
                () -> PreloadedRowGroupMetadata.preloadOffsetIndexes(
                    original,
                    Set.of(0),
                    Set.of("v"),
                    noLengthProbeSo,
                    NoopCircuitBreaker.INSTANCE,
                    null,
                    null
                )
            )
        );
        assertEquals("must not call storageObject.length() when already cancelled", 0, lengthCalls.get());

        // Verify cancellation arriving during length() prevents any index GET from dispatching.
        AtomicBoolean cancelledDuringLength = new AtomicBoolean();
        AtomicInteger asyncReads = new AtomicInteger();
        StorageObject cancelInLengthSo = new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                asyncReads.incrementAndGet();
                throw new AssertionError("unexpected stream");
            }

            @Override
            public InputStream newStream(long position, long length) {
                asyncReads.incrementAndGet();
                throw new AssertionError("unexpected stream");
            }

            @Override
            public long length() {
                cancelledDuringLength.set(true);
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://cancel-in-length.parquet");
            }

            @Override
            public boolean supportsNativeAsync() {
                return true;
            }

            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor unused,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncReads.incrementAndGet();
                listener.onFailure(new IllegalStateException("must not dispatch index GET after cancel in length()"));
            }
        };
        StorageRetryCancellation.runWithCancellation(
            cancelledDuringLength::get,
            () -> expectThrows(
                TaskCancelledException.class,
                () -> PreloadedRowGroupMetadata.preloadOffsetIndexes(
                    original,
                    Set.of(0),
                    Set.of("v"),
                    cancelInLengthSo,
                    NoopCircuitBreaker.INSTANCE,
                    null,
                    null
                )
            )
        );
        assertTrue("expected length() to run once", cancelledDuringLength.get());
        assertEquals("must not dispatch index GET when cancelled during length()", 0, asyncReads.get());
    }

    public void testPageFilteredExtractReleasesBreakerAndReusesFooterCache() throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("breaker_int64");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 3L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data, "v1");
        ParquetMetadata footer = loadFooter(so);
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        var oiRef = col.getOffsetIndexReference();
        assertNotNull(oiRef);

        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
        BlockFactory trackedFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(trackedFactory);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(so);
        assertNotNull(key);
        int tailStart = (int) oiRef.getOffset();
        byte[] tailBytes = new byte[data.length - tailStart];
        System.arraycopy(data, tailStart, tailBytes, 0, tailBytes.length);
        reader.footerBytes().put(key, tailBytes);

        long[] positions = { 0, rows - 1 };
        so.reads.clear();
        try (
            ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, footer, ErrorPolicy.PERMISSIVE);
            LongBlock block = (LongBlock) extractor.extract("v", positions, trackedFactory)
        ) {
            assertEquals(0L, block.getLong(0));
            assertEquals((rows - 1) * 3L, block.getLong(1));
        }
        assertEquals("all breaker reservations must be released after filtered extract", 0L, breaker.getUsed());
        for (long[] r : so.reads) {
            assertFalse(
                "OffsetIndex covered by FooterByteCache must not trigger a GET",
                overlaps(r[0], r[0] + r[1], oiRef.getOffset(), oiRef.getOffset() + oiRef.getLength())
            );
        }
    }

    public void testPageFilteredExtractRejectsMalformedAndPartialOffsetIndexesAcrossRowGroups() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("a")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("b")
            .named("multi_rg_validate_oi");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(32 * 1024L)
                .withPageRowCountLimit(200)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("a", i * 7L);
                g.append("b", i * 13L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        ParquetMetadata baseFooter = loadFooter(new TrackingStorageObject(data));
        assertTrue("expected >= 2 row groups, got " + baseFooter.getBlocks().size(), baseFooter.getBlocks().size() >= 2);
        BlockMetaData rg0 = baseFooter.getBlocks().get(0);
        BlockMetaData rg1 = baseFooter.getBlocks().get(1);
        ColumnChunkMetaData rg0a = rg0.getColumns().get(0);
        ColumnChunkMetaData rg0b = rg0.getColumns().get(1);
        ColumnChunkMetaData rg1a = rg1.getColumns().get(0);
        ColumnChunkMetaData rg1b = rg1.getColumns().get(1);

        // Corrupt RG0.a with a partial OffsetIndex starting at row 1 (missing row 0),
        // and corrupt RG1.b with an out-of-bounds page offset past the chunk end.
        byte[] partialOiBytes = serializeOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(List.of(new org.apache.parquet.format.PageLocation(rg0a.getStartingPos(), 64, 1L)))
        );
        byte[] outOfBoundsOiBytes = serializeOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(
                List.of(new org.apache.parquet.format.PageLocation(rg1b.getStartingPos() + rg1b.getTotalSize() + 16, 64, 0L))
            )
        );
        byte[] patched = new byte[data.length + partialOiBytes.length + outOfBoundsOiBytes.length];
        System.arraycopy(data, 0, patched, 0, data.length);
        int partialOffset = data.length;
        System.arraycopy(partialOiBytes, 0, patched, partialOffset, partialOiBytes.length);
        int oobOffset = partialOffset + partialOiBytes.length;
        System.arraycopy(outOfBoundsOiBytes, 0, patched, oobOffset, outOfBoundsOiBytes.length);

        List<BlockMetaData> patchedBlocks = new ArrayList<>();
        for (int i = 0; i < baseFooter.getBlocks().size(); i++) {
            BlockMetaData orig = baseFooter.getBlocks().get(i);
            BlockMetaData copy = new BlockMetaData();
            copy.setRowCount(orig.getRowCount());
            copy.setTotalByteSize(orig.getTotalByteSize());
            copy.setPath(orig.getPath());
            copy.setOrdinal(orig.getOrdinal());
            copy.setRowIndexOffset(orig.getRowIndexOffset());
            for (ColumnChunkMetaData c : orig.getColumns()) {
                ColumnChunkMetaData cloned = cloneColumnChunkWithOffsetIndex(
                    c,
                    i == 0 && c.getPath().toDotString().equals("a")
                        ? new org.apache.parquet.internal.hadoop.metadata.IndexReference(partialOffset, partialOiBytes.length)
                        : i == 1 && c.getPath().toDotString().equals("b")
                            ? new org.apache.parquet.internal.hadoop.metadata.IndexReference(oobOffset, outOfBoundsOiBytes.length)
                        : c.getOffsetIndexReference()
                );
                copy.addColumn(cloned);
            }
            patchedBlocks.add(copy);
        }
        ParquetMetadata patchedFooter = new ParquetMetadata(baseFooter.getFileMetaData(), patchedBlocks);

        // Directly assert validation rejects null, empty, non-zero start, and out-of-bounds indexes.
        OffsetIndex emptyOi = new OffsetIndex() {
            @Override
            public int getPageCount() {
                return 0;
            }

            @Override
            public long getOffset(int pageIndex) {
                throw new IndexOutOfBoundsException(pageIndex);
            }

            @Override
            public int getCompressedPageSize(int pageIndex) {
                throw new IndexOutOfBoundsException(pageIndex);
            }

            @Override
            public long getFirstRowIndex(int pageIndex) {
                throw new IndexOutOfBoundsException(pageIndex);
            }
        };
        OffsetIndex partialOi = org.apache.parquet.format.converter.ParquetMetadataConverter.fromParquetOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(List.of(new org.apache.parquet.format.PageLocation(rg0a.getStartingPos(), 64, 1L)))
        );
        OffsetIndex oobOi = org.apache.parquet.format.converter.ParquetMetadataConverter.fromParquetOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(
                List.of(new org.apache.parquet.format.PageLocation(rg1b.getStartingPos() + rg1b.getTotalSize(), 64, 0L))
            )
        );
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndex(null, rg0a, rg0.getRowCount(), patched.length));
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndex(emptyOi, rg0a, rg0.getRowCount(), patched.length));
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndex(partialOi, rg0a, rg0.getRowCount(), patched.length));
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndex(oobOi, rg1b, rg1.getRowCount(), patched.length));
        assertTrue(PreloadedRowGroupMetadata.isValidOffsetIndex(readOffsetIndexForTest(data, rg0b), rg0b, rg0.getRowCount(), data.length));

        assertTrue(readOffsetIndexForTest(data, rg0b).getPageCount() >= 2);
        assertTrue(readOffsetIndexForTest(data, rg1a).getPageCount() >= 2);
        TrackingStorageObject so = new TrackingStorageObject(patched);
        long[] positions = { 0, 1, rg0.getRowCount(), rg0.getRowCount() + 1 };
        so.reads.clear();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        Block[] blocks = null;
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, patchedFooter, ErrorPolicy.PERMISSIVE)) {
            blocks = extractor.extract(new String[] { "a", "b" }, null, positions, blockFactory);
            LongBlock a = (LongBlock) blocks[0];
            LongBlock b = (LongBlock) blocks[1];
            for (int i = 0; i < positions.length; i++) {
                assertEquals(positions[i] * 7L, a.getLong(i));
                assertEquals(positions[i] * 13L, b.getLong(i));
            }
        } finally {
            if (blocks != null) {
                Releasables.close(blocks);
            }
        }
        assertEquals(
            rg0a.getTotalSize(),
            sumOverlappingBytes(so.reads, rg0a.getStartingPos(), rg0a.getStartingPos() + rg0a.getTotalSize())
        );
        assertTrue(sumOverlappingBytes(so.reads, rg0b.getStartingPos(), rg0b.getStartingPos() + rg0b.getTotalSize()) < rg0b.getTotalSize());
        assertTrue(sumOverlappingBytes(so.reads, rg1a.getStartingPos(), rg1a.getStartingPos() + rg1a.getTotalSize()) < rg1a.getTotalSize());
        assertEquals(
            rg1b.getTotalSize(),
            sumOverlappingBytes(so.reads, rg1b.getStartingPos(), rg1b.getStartingPos() + rg1b.getTotalSize())
        );
    }

    public void testPageFilteredExtractCancelsDuringOffsetIndexPreloadWithoutFallback() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("cancel_preload_oi");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 9L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        ParquetMetadata footer = loadFooter(new TrackingStorageObject(data));
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        var oiRef = col.getOffsetIndexReference();
        assertNotNull(oiRef);

        AtomicBoolean cancelled = new AtomicBoolean(false);
        AtomicBoolean lateBufferReleased = new AtomicBoolean(false);
        AtomicInteger chunkReads = new AtomicInteger(0);
        CountDownLatch oiReadDispatched = new CountDownLatch(1);
        CountDownLatch releaseOiRead = new CountDownLatch(1);
        ExecutorService ioExecutor = Executors.newSingleThreadExecutor();
        try {
            StorageObject blockingSo = new AbstractTestStorageObject() {
                @Override
                public InputStream newStream() {
                    return new ByteArrayInputStream(data);
                }

                @Override
                public InputStream newStream(long position, long length) {
                    return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
                }

                @Override
                public long length() {
                    return data.length;
                }

                @Override
                public Instant lastModified() {
                    return Instant.now();
                }

                @Override
                public boolean exists() {
                    return true;
                }

                @Override
                public StoragePath path() {
                    return StoragePath.of("memory://cancel-oi-preload.parquet");
                }

                @Override
                public boolean supportsNativeAsync() {
                    return true;
                }

                @Override
                public void readBytesAsync(
                    long position,
                    long length,
                    DirectBufferFactory factory,
                    Executor unused,
                    ActionListener<DirectReadBuffer> listener
                ) {
                    if (overlaps(position, position + length, oiRef.getOffset(), oiRef.getOffset() + oiRef.getLength())) {
                        oiReadDispatched.countDown();
                        ioExecutor.execute(() -> {
                            try {
                                if (releaseOiRead.await(10, TimeUnit.SECONDS) == false) {
                                    listener.onFailure(new IOException("timed out waiting to release blocked OI read"));
                                    return;
                                }
                                int len = (int) Math.min(length, data.length - position);
                                byte[] copy = new byte[len];
                                System.arraycopy(data, (int) position, copy, 0, len);
                                listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(copy), () -> lateBufferReleased.set(true)));
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                listener.onFailure(e);
                            }
                        });
                        return;
                    }
                    chunkReads.incrementAndGet();
                    listener.onFailure(new IllegalStateException("must not fall back to chunk read after cancel"));
                }
            };
            TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
            BlockFactory trackedFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            ParquetIoWatermark watermark = new ParquetIoWatermark(1024 * 1024L);
            ParquetFormatReader reader = new ParquetFormatReader(trackedFactory).withIoWatermark(watermark);

            ExecutorService canceller = Executors.newSingleThreadExecutor();
            try {
                canceller.execute(() -> {
                    try {
                        if (oiReadDispatched.await(5, TimeUnit.SECONDS)) {
                            cancelled.set(true);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                try (ColumnExtractor extractor = new ParquetColumnExtractor(blockingSo, reader, footer, ErrorPolicy.PERMISSIVE)) {
                    StorageRetryCancellation.runWithCancellation(
                        cancelled::get,
                        () -> expectThrows(
                            TaskCancelledException.class,
                            () -> extractor.extract("v", new long[] { 0, rows - 1 }, trackedFactory)
                        )
                    );
                }
            } finally {
                canceller.shutdownNow();
            }
            assertEquals("cancellation must not fall back to chunk GET", 0, chunkReads.get());
            releaseOiRead.countDown();
            ioExecutor.shutdown();
            assertTrue(ioExecutor.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue("late-delivered OffsetIndex buffer must be released", lateBufferReleased.get());
            assertEquals(0L, breaker.getUsed());
            assertEquals(0L, watermark.used());
        } finally {
            releaseOiRead.countDown();
            ioExecutor.shutdownNow();
        }
    }

    public void testPageFilteredExtractPreloadWasteBoundedAndWatermarkAdmitted() throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("waste_bound_oi");
        int rows = 10_000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(16 * 1024L)
                .withPageRowCountLimit(200)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 3L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        ParquetMetadata baseFooter = loadFooter(new TrackingStorageObject(data));
        assertTrue(baseFooter.getBlocks().size() >= 2);
        ColumnChunkMetaData rg0Col = baseFooter.getBlocks().get(0).getColumns().get(0);
        ColumnChunkMetaData rg1Col = baseFooter.getBlocks().get(1).getColumns().get(0);
        byte[] oi0 = new byte[rg0Col.getOffsetIndexReference().getLength()];
        System.arraycopy(data, (int) rg0Col.getOffsetIndexReference().getOffset(), oi0, 0, oi0.length);
        byte[] oi1 = new byte[rg1Col.getOffsetIndexReference().getLength()];
        System.arraycopy(data, (int) rg1Col.getOffsetIndexReference().getOffset(), oi1, 0, oi1.length);

        // Place the two small OffsetIndex blobs separated by a 64 KiB gap.
        int gap = 64 * 1024;
        byte[] spaced = new byte[data.length + oi0.length + gap + oi1.length];
        System.arraycopy(data, 0, spaced, 0, data.length);
        int oi0Off = data.length;
        System.arraycopy(oi0, 0, spaced, oi0Off, oi0.length);
        int oi1Off = oi0Off + oi0.length + gap;
        System.arraycopy(oi1, 0, spaced, oi1Off, oi1.length);

        List<BlockMetaData> spacedBlocks = new ArrayList<>();
        for (int i = 0; i < baseFooter.getBlocks().size(); i++) {
            BlockMetaData orig = baseFooter.getBlocks().get(i);
            BlockMetaData copy = new BlockMetaData();
            copy.setRowCount(orig.getRowCount());
            copy.setTotalByteSize(orig.getTotalByteSize());
            copy.setPath(orig.getPath());
            copy.setOrdinal(orig.getOrdinal());
            copy.setRowIndexOffset(orig.getRowIndexOffset());
            ColumnChunkMetaData c = orig.getColumns().get(0);
            var ref = i == 0 ? new org.apache.parquet.internal.hadoop.metadata.IndexReference(oi0Off, oi0.length)
                : i == 1 ? new org.apache.parquet.internal.hadoop.metadata.IndexReference(oi1Off, oi1.length)
                : c.getOffsetIndexReference();
            copy.addColumn(cloneColumnChunkWithOffsetIndex(c, ref));
            spacedBlocks.add(copy);
        }
        ParquetMetadata spacedFooter = new ParquetMetadata(baseFooter.getFileMetaData(), spacedBlocks);

        TrackingStorageObject so = new TrackingStorageObject(spaced);
        // Watermark too small to admit the merged OffsetIndex bytes must fail open with 0 GETs.
        ParquetIoWatermark tinyWatermark = new ParquetIoWatermark(1L);
        assertNull(
            PreloadedRowGroupMetadata.preloadOffsetIndexes(
                spacedFooter,
                Set.of(0, 1),
                Set.of("v"),
                so,
                NoopCircuitBreaker.INSTANCE,
                tinyWatermark,
                null
            )
        );
        assertEquals("denied preload must issue zero GETs", 0, so.reads.size());
        assertEquals(0L, tinyWatermark.used());

        ParquetIoWatermark roomyWatermark = new ParquetIoWatermark(1024 * 1024L);
        try (
            PreloadedRowGroupMetadata meta = PreloadedRowGroupMetadata.preloadOffsetIndexes(
                spacedFooter,
                Set.of(0, 1),
                Set.of("v"),
                so,
                NoopCircuitBreaker.INSTANCE,
                roomyWatermark,
                null
            )
        ) {
            assertNotNull(meta);
            assertNotNull(meta.getOffsetIndex(0, "v"));
            assertNotNull(meta.getOffsetIndex(1, "v"));
        }
        assertEquals("waste-bounded coalescing must not merge across 64 KiB gap", 2, so.reads.size());
        assertEquals(0L, roomyWatermark.used());
    }

    public void testPageFilteredExtractRejectsBadRefZeroByteAndShiftedFirstPage() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("bad_ref")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("zero_page")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("shifted_p0")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("good")
            .named("r2_oi_validation");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("bad_ref", i * 2L);
                g.append("zero_page", i * 3L);
                g.append("shifted_p0", i * 5L);
                g.append("good", i * 7L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        ParquetMetadata baseFooter = loadFooter(new TrackingStorageObject(data));
        assertEquals(1, baseFooter.getBlocks().size());
        BlockMetaData rg0 = baseFooter.getBlocks().get(0);
        ColumnChunkMetaData badRefCol = rg0.getColumns().get(0);
        ColumnChunkMetaData zeroPageCol = rg0.getColumns().get(1);
        ColumnChunkMetaData shiftedCol = rg0.getColumns().get(2);
        ColumnChunkMetaData goodCol = rg0.getColumns().get(3);

        OffsetIndex shiftedSrc = readOffsetIndexForTest(data, shiftedCol);
        assertTrue("expected >= 2 pages for shifted first-page test", shiftedSrc.getPageCount() >= 2);
        assertTrue("expected >= 2 pages for valid sibling column", readOffsetIndexForTest(data, goodCol).getPageCount() >= 2);

        // Zero-byte page 0 at the valid first data page offset.
        byte[] zeroPageOiBytes = serializeOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(
                List.of(new org.apache.parquet.format.PageLocation(zeroPageCol.getFirstDataPageOffset(), 0, 0L))
            )
        );
        // Physical page 1 mislabeled as row 0 (omits physical page 0).
        byte[] shiftedP0OiBytes = serializeOffsetIndex(
            new org.apache.parquet.format.OffsetIndex(
                List.of(new org.apache.parquet.format.PageLocation(shiftedSrc.getOffset(1), shiftedSrc.getCompressedPageSize(1), 0L))
            )
        );
        byte[] patched = new byte[data.length + zeroPageOiBytes.length + shiftedP0OiBytes.length];
        System.arraycopy(data, 0, patched, 0, data.length);
        int zeroOff = data.length;
        System.arraycopy(zeroPageOiBytes, 0, patched, zeroOff, zeroPageOiBytes.length);
        int shiftedOff = zeroOff + zeroPageOiBytes.length;
        System.arraycopy(shiftedP0OiBytes, 0, patched, shiftedOff, shiftedP0OiBytes.length);

        var badRef = new org.apache.parquet.internal.hadoop.metadata.IndexReference(-1L, 32);
        var overflowRef = new org.apache.parquet.internal.hadoop.metadata.IndexReference(Long.MAX_VALUE - 4L, 16);
        var pastEofRef = new org.apache.parquet.internal.hadoop.metadata.IndexReference(patched.length - 4L, 16);
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndexReference(badRef, patched.length));
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndexReference(overflowRef, patched.length));
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndexReference(pastEofRef, patched.length));
        assertTrue(PreloadedRowGroupMetadata.isValidOffsetIndexReference(goodCol.getOffsetIndexReference(), patched.length));

        BlockMetaData copy = new BlockMetaData();
        copy.setRowCount(rg0.getRowCount());
        copy.setTotalByteSize(rg0.getTotalByteSize());
        copy.setPath(rg0.getPath());
        copy.setOrdinal(rg0.getOrdinal());
        copy.setRowIndexOffset(rg0.getRowIndexOffset());
        copy.addColumn(cloneColumnChunkWithOffsetIndex(badRefCol, badRef));
        copy.addColumn(
            cloneColumnChunkWithOffsetIndex(
                zeroPageCol,
                new org.apache.parquet.internal.hadoop.metadata.IndexReference(zeroOff, zeroPageOiBytes.length)
            )
        );
        copy.addColumn(
            cloneColumnChunkWithOffsetIndex(
                shiftedCol,
                new org.apache.parquet.internal.hadoop.metadata.IndexReference(shiftedOff, shiftedP0OiBytes.length)
            )
        );
        copy.addColumn(cloneColumnChunkWithOffsetIndex(goodCol, goodCol.getOffsetIndexReference()));
        ParquetMetadata patchedFooter = new ParquetMetadata(baseFooter.getFileMetaData(), List.of(copy));

        TrackingStorageObject so = new TrackingStorageObject(patched);
        long[] positions = { 0, 1, 10 };
        so.reads.clear();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        Block[] blocks = null;
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, patchedFooter, ErrorPolicy.PERMISSIVE)) {
            blocks = extractor.extract(new String[] { "bad_ref", "zero_page", "shifted_p0", "good" }, null, positions, blockFactory);
            LongBlock b0 = (LongBlock) blocks[0];
            LongBlock b1 = (LongBlock) blocks[1];
            LongBlock b2 = (LongBlock) blocks[2];
            LongBlock b3 = (LongBlock) blocks[3];
            for (int i = 0; i < positions.length; i++) {
                assertEquals(positions[i] * 2L, b0.getLong(i));
                assertEquals(positions[i] * 3L, b1.getLong(i));
                assertEquals(positions[i] * 5L, b2.getLong(i));
                assertEquals(positions[i] * 7L, b3.getLong(i));
            }
        } finally {
            if (blocks != null) {
                Releasables.close(blocks);
            }
        }
        assertEquals(
            badRefCol.getTotalSize(),
            sumOverlappingBytes(so.reads, badRefCol.getStartingPos(), badRefCol.getStartingPos() + badRefCol.getTotalSize())
        );
        assertEquals(
            zeroPageCol.getTotalSize(),
            sumOverlappingBytes(so.reads, zeroPageCol.getStartingPos(), zeroPageCol.getStartingPos() + zeroPageCol.getTotalSize())
        );
        assertEquals(
            shiftedCol.getTotalSize(),
            sumOverlappingBytes(so.reads, shiftedCol.getStartingPos(), shiftedCol.getStartingPos() + shiftedCol.getTotalSize())
        );
        assertTrue(
            "valid sibling column must remain page-filtered",
            sumOverlappingBytes(so.reads, goodCol.getStartingPos(), goodCol.getStartingPos() + goodCol.getTotalSize()) < goodCol
                .getTotalSize()
        );
    }

    public void testPageFilteredExtractFallsBackOnPreloadBreakerOrTimeoutButPropagatesCancel() throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("preload_fallback");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        ParquetMetadata footer = loadFooter(new TrackingStorageObject(data));
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        var oiRef = col.getOffsetIndexReference();
        assertNotNull(oiRef);

        // Case 1: CircuitBreakingException during OffsetIndex preload releases watermark hold and falls back to whole-chunk read.
        TrackingStorageObject breakerSo = new TrackingStorageObject(data);
        ParquetIoWatermark breakerWatermark = new ParquetIoWatermark(1024 * 1024L);
        AtomicBoolean failPreloadBreaker = new AtomicBoolean(true);
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker() {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                if (failPreloadBreaker.compareAndSet(true, false)) {
                    throw new CircuitBreakingException("simulated preload breaker refusal", bytes, 0L, CircuitBreaker.Durability.TRANSIENT);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        BlockFactory breakerFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        assertNull(
            PreloadedRowGroupMetadata.preloadOffsetIndexes(footer, Set.of(0), Set.of("v"), breakerSo, breaker, breakerWatermark, null)
        );
        assertEquals("watermark hold must be released on breaker refusal", 0L, breakerWatermark.used());
        failPreloadBreaker.set(true);
        breakerSo.reads.clear();
        ParquetFormatReader breakerReader = new ParquetFormatReader(breakerFactory).withIoWatermark(breakerWatermark);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(breakerSo, breakerReader, footer, ErrorPolicy.PERMISSIVE)) {
            try (LongBlock block = (LongBlock) extractor.extract("v", new long[] { 0, rows - 1 }, breakerFactory)) {
                assertEquals(0L, block.getLong(0));
                assertEquals((rows - 1L) * 11L, block.getLong(1));
            }
        }
        assertEquals(0L, breakerWatermark.used());
        assertEquals(
            "breaker refusal on preload must fall back to whole-chunk read",
            col.getTotalSize(),
            sumOverlappingBytes(breakerSo.reads, col.getStartingPos(), col.getStartingPos() + col.getTotalSize())
        );

        // Case 2: ElasticsearchTimeoutException during OffsetIndex preload releases hold and falls back to whole-chunk read.
        TrackingStorageObject timeoutSo = new TrackingStorageObject(data) {
            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory bufferFactory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (overlaps(position, position + length, oiRef.getOffset(), oiRef.getOffset() + oiRef.getLength())) {
                    listener.onFailure(new ElasticsearchTimeoutException("simulated preload timeout"));
                    return;
                }
                super.readBytesAsync(position, length, bufferFactory, executor, listener);
            }
        };
        ParquetIoWatermark timeoutWatermark = new ParquetIoWatermark(1024 * 1024L);
        TrackingCircuitBreaker timeoutBreaker = new TrackingCircuitBreaker();
        BlockFactory timeoutFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(timeoutBreaker).build();
        ParquetFormatReader timeoutReader = new ParquetFormatReader(timeoutFactory).withIoWatermark(timeoutWatermark);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(timeoutSo, timeoutReader, footer, ErrorPolicy.PERMISSIVE)) {
            try (LongBlock block = (LongBlock) extractor.extract("v", new long[] { 0, rows - 1 }, timeoutFactory)) {
                assertEquals(0L, block.getLong(0));
                assertEquals((rows - 1L) * 11L, block.getLong(1));
            }
        }
        assertEquals(0L, timeoutWatermark.used());
        assertEquals(
            "timeout on preload must fall back to whole-chunk read",
            col.getTotalSize(),
            sumOverlappingBytes(timeoutSo.reads, col.getStartingPos(), col.getStartingPos() + col.getTotalSize())
        );

        // Case 3: Timeout observed while query is cancelled must propagate cancellation/timeout without fallback.
        AtomicInteger cancelChunkReads = new AtomicInteger(0);
        AtomicBoolean cancelled = new AtomicBoolean(false);
        TrackingStorageObject cancelSo = new TrackingStorageObject(data) {
            @Override
            public void readBytesAsync(
                long position,
                long length,
                DirectBufferFactory bufferFactory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                if (overlaps(position, position + length, oiRef.getOffset(), oiRef.getOffset() + oiRef.getLength())) {
                    cancelled.set(true);
                    listener.onFailure(new ElasticsearchTimeoutException("timed out after cancel"));
                    return;
                }
                cancelChunkReads.incrementAndGet();
                super.readBytesAsync(position, length, bufferFactory, executor, listener);
            }
        };
        ParquetIoWatermark cancelWatermark = new ParquetIoWatermark(1024 * 1024L);
        TrackingCircuitBreaker cancelBreaker = new TrackingCircuitBreaker();
        BlockFactory cancelFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(cancelBreaker).build();
        ParquetFormatReader cancelReader = new ParquetFormatReader(cancelFactory).withIoWatermark(cancelWatermark);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(cancelSo, cancelReader, footer, ErrorPolicy.PERMISSIVE)) {
            StorageRetryCancellation.runWithCancellation(cancelled::get, () -> {
                Exception e = expectThrows(Exception.class, () -> extractor.extract("v", new long[] { 0, rows - 1 }, cancelFactory));
                assertTrue(
                    "expected TaskCancelledException or ElasticsearchTimeoutException, got " + e,
                    e instanceof TaskCancelledException || e instanceof ElasticsearchTimeoutException
                );
            });
        }
        assertEquals("cancelled timeout must not fall back to chunk read", 0, cancelChunkReads.get());
        assertEquals(0L, cancelWatermark.used());

        // Case 3b: Breaker refusal that triggers right as cancellation activates must propagate rather than falling back.
        AtomicBoolean cancelledAtBreaker = new AtomicBoolean(false);
        TrackingCircuitBreaker cancelledBreaker = new TrackingCircuitBreaker() {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                cancelledAtBreaker.set(true);
                throw new CircuitBreakingException("refused after cancel", bytes, 0L, CircuitBreaker.Durability.TRANSIENT);
            }
        };
        ParquetIoWatermark cancelledBreakerWatermark = new ParquetIoWatermark(1024 * 1024L);
        StorageRetryCancellation.runWithCancellation(
            cancelledAtBreaker::get,
            () -> expectThrows(
                TaskCancelledException.class,
                () -> PreloadedRowGroupMetadata.preloadOffsetIndexes(
                    footer,
                    Set.of(0),
                    Set.of("v"),
                    breakerSo,
                    cancelledBreaker,
                    cancelledBreakerWatermark,
                    null
                )
            )
        );
        assertEquals(0L, cancelledBreakerWatermark.used());
    }

    /**
     * When {@link ParquetIoWatermark#tryAdmit} refuses because another reader holds the full node budget,
     * {@link PreloadedRowGroupMetadata#preloadOffsetIndexes} must wait via {@code admitAsync} rather than
     * silently falling back to a whole-chunk read.
     */
    public void testPreloadOffsetIndexesWaitsOnWatermarkContentionInsteadOfWholeChunkFallback() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("oi_contention");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        assertNotNull(col.getOffsetIndexReference());
        so.reads.clear();

        ParquetIoWatermark watermark = new ParquetIoWatermark(1024L * 1024L);
        RowGroupIo blockerLease = new RowGroupIo();
        PlainActionFuture<ParquetIoWatermark.AdmitHold> blockerFuture = new PlainActionFuture<>();
        watermark.admitAsync(watermark.limit() + 1L, blockerLease, () -> false, Runnable::run).addListener(blockerFuture);
        ParquetIoWatermark.AdmitHold blocker = blockerFuture.actionGet();
        assertNotNull(blocker);
        assertTrue(watermark.used() > watermark.limit());
        assertSame(blockerLease, watermark.overshootOwner());

        AtomicBoolean done = new AtomicBoolean();
        AtomicBoolean released = new AtomicBoolean();
        AtomicBoolean sawWaiter = new AtomicBoolean();
        Thread releaser = new Thread(() -> {
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (done.get() == false && System.nanoTime() < deadlineNanos) {
                if (watermark.waiterCount() > 0) {
                    sawWaiter.set(true);
                    if (released.compareAndSet(false, true)) {
                        blocker.drop();
                        blockerLease.finish();
                        watermark.clearOwner(blockerLease);
                    }
                    return;
                }
                Thread.onSpinWait();
            }
            if (released.compareAndSet(false, true)) {
                blocker.drop();
                blockerLease.finish();
                watermark.clearOwner(blockerLease);
            }
        }, "oi-watermark-releaser");
        releaser.start();

        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withIoWatermark(watermark);
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, footer, ErrorPolicy.PERMISSIVE)) {
            try (LongBlock block = (LongBlock) extractor.extract("v", new long[] { 0, rows - 1 }, blockFactory)) {
                assertEquals(0L, block.getLong(0));
                assertEquals((rows - 1L) * 11L, block.getLong(1));
            }
        } finally {
            done.set(true);
            releaser.join(TimeUnit.SECONDS.toMillis(10));
            if (released.compareAndSet(false, true)) {
                blocker.drop();
                blockerLease.finish();
                watermark.clearOwner(blockerLease);
            }
        }

        assertTrue("expected OffsetIndex preload to wait on watermark contention", sawWaiter.get());
        long chunkBytesRead = sumOverlappingBytes(so.reads, col.getStartingPos(), col.getStartingPos() + col.getTotalSize());
        assertTrue(
            "expected page-level read via OffsetIndex after watermark release, but read "
                + chunkBytesRead
                + " of "
                + col.getTotalSize()
                + " chunk bytes",
            chunkBytesRead < col.getTotalSize()
        );
        assertEquals(0L, watermark.used());
        assertEquals(0, watermark.waiterCount());
        assertNull(watermark.overshootOwner());
    }

    /**
     * When {@link PreloadedRowGroupMetadata#preloadOffsetIndexes} times out waiting on
     * {@link ParquetIoWatermark#admitAsync}, it must fall back cleanly ({@code null}) and leave
     * no dangling waiter, owner, or leaked permit once the blocker drops.
     */
    public void testPreloadOffsetIndexesAdmitTimeoutFallsBackAndReleasesWaiter() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("oi_timeout");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        assertNotNull(footer.getBlocks().get(0).getColumns().get(0).getOffsetIndexReference());
        so.reads.clear();

        ParquetIoWatermark watermark = new ParquetIoWatermark(1024L * 1024L);
        RowGroupIo blockerLease = new RowGroupIo();
        PlainActionFuture<ParquetIoWatermark.AdmitHold> blockerFuture = new PlainActionFuture<>();
        watermark.admitAsync(watermark.limit() + 1L, blockerLease, () -> false, Runnable::run).addListener(blockerFuture);
        ParquetIoWatermark.AdmitHold blocker = blockerFuture.actionGet();
        assertNotNull(blocker);
        assertSame(blockerLease, watermark.overshootOwner());
        long heldBytes = watermark.used();
        try {
            PreloadedRowGroupMetadata result = PreloadedRowGroupMetadata.preloadOffsetIndexes(
                footer,
                Set.of(0),
                Set.of("v"),
                so,
                new TrackingCircuitBreaker(),
                watermark,
                null,
                100L
            );
            assertNull("timed-out watermark wait must fall back by returning null", result);
            assertEquals("timeout must not issue any storage GET", 0, so.reads.size());
            assertEquals(heldBytes, watermark.used());
            assertEquals(0, watermark.waiterCount());
            assertSame(blockerLease, watermark.overshootOwner());
        } finally {
            blocker.drop();
            blockerLease.finish();
            watermark.clearOwner(blockerLease);
        }
        assertEquals(0L, watermark.used());
        assertEquals(0, watermark.waiterCount());
        assertNull(watermark.overshootOwner());
    }

    /**
     * Cancelling while {@link PreloadedRowGroupMetadata#preloadOffsetIndexes} waits on
     * {@link ParquetIoWatermark#admitAsync} must throw {@link TaskCancelledException}, issue zero
     * storage reads, and clear waiter/owner state without leaking permits.
     */
    public void testPreloadOffsetIndexesAdmitCancelPropagatesAndReleasesWaiter() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("oi_cancel");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        assertNotNull(footer.getBlocks().get(0).getColumns().get(0).getOffsetIndexReference());
        so.reads.clear();

        ParquetIoWatermark watermark = new ParquetIoWatermark(1024L * 1024L);
        RowGroupIo blockerLease = new RowGroupIo();
        PlainActionFuture<ParquetIoWatermark.AdmitHold> blockerFuture = new PlainActionFuture<>();
        watermark.admitAsync(watermark.limit() + 1L, blockerLease, () -> false, Runnable::run).addListener(blockerFuture);
        ParquetIoWatermark.AdmitHold blocker = blockerFuture.actionGet();
        assertNotNull(blocker);
        assertSame(blockerLease, watermark.overshootOwner());
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicBoolean done = new AtomicBoolean();
        AtomicBoolean sawWaiter = new AtomicBoolean();
        Thread canceller = new Thread(() -> {
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (done.get() == false && System.nanoTime() < deadlineNanos) {
                if (watermark.waiterCount() > 0) {
                    sawWaiter.set(true);
                    cancelled.set(true);
                    return;
                }
                Thread.onSpinWait();
            }
        }, "oi-watermark-canceller");
        canceller.start();
        try {
            StorageRetryCancellation.runWithCancellation(
                cancelled::get,
                () -> expectThrows(
                    TaskCancelledException.class,
                    () -> PreloadedRowGroupMetadata.preloadOffsetIndexes(
                        footer,
                        Set.of(0),
                        Set.of("v"),
                        so,
                        new TrackingCircuitBreaker(),
                        watermark,
                        null,
                        10_000L
                    )
                )
            );
            assertTrue("expected OffsetIndex preload to wait on watermark before cancellation", sawWaiter.get());
            assertEquals("cancelled watermark wait must not issue any storage GET", 0, so.reads.size());
        } finally {
            done.set(true);
            canceller.join(TimeUnit.SECONDS.toMillis(10));
            blocker.drop();
            blockerLease.finish();
            watermark.clearOwner(blockerLease);
        }
        assertEquals(0L, watermark.used());
        assertEquals(0, watermark.waiterCount());
        assertNull(watermark.overshootOwner());
    }

    /**
     * When every OffsetIndex range is covered by heap-backed {@link FooterByteCache},
     * {@link PreloadedRowGroupMetadata#preloadOffsetIndexes} must skip {@link ParquetIoWatermark}
     * completely and return the parsed index with zero GETs even at 100% watermark saturation.
     */
    public void testPreloadOffsetIndexesSkipsWatermarkWhenCoveredByFooterCache() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("oi_cached");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data, "v1");
        ParquetMetadata footer = loadFooter(so);
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        assertNotNull(col.getOffsetIndexReference());
        so.reads.clear();

        FooterByteCache cache = FooterByteCache.fromSettings(Settings.EMPTY);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(so);
        assertNotNull(key);
        cache.put(key, data);

        ParquetIoWatermark watermark = new ParquetIoWatermark(1024L * 1024L);
        RowGroupIo blockerLease = new RowGroupIo();
        PlainActionFuture<ParquetIoWatermark.AdmitHold> blockerFuture = new PlainActionFuture<>();
        watermark.admitAsync(watermark.limit() + 1L, blockerLease, () -> false, Runnable::run).addListener(blockerFuture);
        ParquetIoWatermark.AdmitHold blocker = blockerFuture.actionGet();
        assertNotNull(blocker);
        assertSame(blockerLease, watermark.overshootOwner());
        long heldBytes = watermark.used();
        try {
            PreloadedRowGroupMetadata result = PreloadedRowGroupMetadata.preloadOffsetIndexes(
                footer,
                Set.of(0),
                Set.of("v"),
                so,
                new TrackingCircuitBreaker(),
                watermark,
                cache,
                100L
            );
            assertNotNull("footer-cached OffsetIndex must succeed despite full watermark", result);
            assertNotNull(result.getOffsetIndex(0, col.getPath()));
            assertEquals("footer-cached OffsetIndex must issue zero storage GETs", 0, so.reads.size());
            assertEquals(heldBytes, watermark.used());
            assertEquals(0, watermark.waiterCount());
            assertSame(blockerLease, watermark.overshootOwner());
        } finally {
            blocker.drop();
            blockerLease.finish();
            watermark.clearOwner(blockerLease);
        }
        assertEquals(0L, watermark.used());
        assertEquals(0, watermark.waiterCount());
        assertNull(watermark.overshootOwner());
    }

    /**
     * Cancelling only the bound {@link RowGroupIo} lease (with no ambient
     * {@link StorageRetryCancellation} signal) while {@link PreloadedRowGroupMetadata#preloadOffsetIndexes}
     * waits on {@link ParquetIoWatermark#admitAsync} must propagate {@link TaskCancelledException}
     * instead of returning {@code null} and falling back to a whole-chunk read.
     */
    public void testPreloadOffsetIndexesBoundLeaseCancelPropagatesWithoutFallback() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("oi_lease_cancel");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        AtomicReference<RowGroupIo> capturedLease = new AtomicReference<>();
        TrackingStorageObject so = new TrackingStorageObject(data) {
            @Override
            public void bindRowGroup(RowGroupIo io) {
                capturedLease.set(io);
            }
        };
        ParquetMetadata footer = loadFooter(so);
        assertNotNull(footer.getBlocks().get(0).getColumns().get(0).getOffsetIndexReference());
        so.reads.clear();

        ParquetIoWatermark watermark = new ParquetIoWatermark(1024L * 1024L);
        RowGroupIo blockerLease = new RowGroupIo();
        PlainActionFuture<ParquetIoWatermark.AdmitHold> blockerFuture = new PlainActionFuture<>();
        watermark.admitAsync(watermark.limit() + 1L, blockerLease, () -> false, Runnable::run).addListener(blockerFuture);
        ParquetIoWatermark.AdmitHold blocker = blockerFuture.actionGet();
        assertNotNull(blocker);
        assertSame(blockerLease, watermark.overshootOwner());
        AtomicBoolean done = new AtomicBoolean();
        AtomicBoolean sawWaiter = new AtomicBoolean();
        Thread canceller = new Thread(() -> {
            long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (done.get() == false && System.nanoTime() < deadlineNanos) {
                RowGroupIo lease = capturedLease.get();
                if (lease != null && watermark.waiterCount() > 0) {
                    sawWaiter.set(true);
                    lease.cancel();
                    return;
                }
                Thread.onSpinWait();
            }
        }, "oi-lease-canceller");
        canceller.start();
        try {
            StorageRetryCancellation.runWithCancellation(
                () -> false,
                () -> expectThrows(
                    TaskCancelledException.class,
                    () -> PreloadedRowGroupMetadata.preloadOffsetIndexes(
                        footer,
                        Set.of(0),
                        Set.of("v"),
                        so,
                        new TrackingCircuitBreaker(),
                        watermark,
                        null,
                        10_000L
                    )
                )
            );
            assertTrue("expected OffsetIndex preload to queue on watermark before lease cancel", sawWaiter.get());
            assertEquals("bound lease cancellation must not issue any storage GET", 0, so.reads.size());
        } finally {
            done.set(true);
            canceller.join(TimeUnit.SECONDS.toMillis(10));
            blocker.drop();
            blockerLease.finish();
            watermark.clearOwner(blockerLease);
        }
        assertEquals(0L, watermark.used());
        assertEquals(0, watermark.waiterCount());
        assertNull(watermark.overshootOwner());
    }

    /**
     * Racing watermark timeout against blocker release must never leak holds, waiters, or
     * overshoot ownership.
     */
    public void testPreloadOffsetIndexesAdmitTimeoutReleaseRaceNeverLeaks() throws Exception {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("oi_race");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 11L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        TrackingStorageObject so = new TrackingStorageObject(data);
        ParquetMetadata footer = loadFooter(so);
        ColumnChunkMetaData col = footer.getBlocks().get(0).getColumns().get(0);
        assertNotNull(col.getOffsetIndexReference());

        for (int iter = 0; iter < 20; iter++) {
            so.reads.clear();
            ParquetIoWatermark watermark = new ParquetIoWatermark(1024L * 1024L);
            RowGroupIo blockerLease = new RowGroupIo();
            PlainActionFuture<ParquetIoWatermark.AdmitHold> blockerFuture = new PlainActionFuture<>();
            watermark.admitAsync(watermark.limit() + 1L, blockerLease, () -> false, Runnable::run).addListener(blockerFuture);
            ParquetIoWatermark.AdmitHold blocker = blockerFuture.actionGet();
            AtomicBoolean released = new AtomicBoolean();
            AtomicBoolean done = new AtomicBoolean();
            long releaseDelayMs = iter % 3 == 0 ? 0L : (iter % 3 == 1 ? 10L : 20L);
            Thread releaser = new Thread(() -> {
                long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (done.get() == false && System.nanoTime() < deadlineNanos) {
                    if (watermark.waiterCount() > 0) {
                        if (releaseDelayMs > 0L) {
                            try {
                                Thread.sleep(releaseDelayMs);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                        }
                        if (released.compareAndSet(false, true)) {
                            blocker.drop();
                            blockerLease.finish();
                            watermark.clearOwner(blockerLease);
                        }
                        return;
                    }
                    Thread.onSpinWait();
                }
            }, "oi-race-releaser-" + iter);
            releaser.start();
            PreloadedRowGroupMetadata result;
            try {
                result = PreloadedRowGroupMetadata.preloadOffsetIndexes(
                    footer,
                    Set.of(0),
                    Set.of("v"),
                    so,
                    new TrackingCircuitBreaker(),
                    watermark,
                    null,
                    10L
                );
            } finally {
                done.set(true);
                releaser.join(TimeUnit.SECONDS.toMillis(5));
                if (released.compareAndSet(false, true)) {
                    blocker.drop();
                    blockerLease.finish();
                    watermark.clearOwner(blockerLease);
                }
            }
            if (result == null) {
                assertEquals("iteration " + iter + " timed-out race must issue 0 GETs", 0, so.reads.size());
            } else {
                assertNotNull(result.getOffsetIndex(0, col.getPath()));
            }
            assertEquals("iteration " + iter + " leaked watermark bytes", 0L, watermark.used());
            assertEquals("iteration " + iter + " leaked watermark waiters", 0, watermark.waiterCount());
            assertNull("iteration " + iter + " leaked overshoot owner", watermark.overshootOwner());
        }
    }

    public void testPageFilteredExtractRejectsIncompleteMultiPageOffsetIndex() throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("v").named("truncated_oi");
        int rows = 4000;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(inMemoryOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .withPageRowCountLimit(500)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.append("v", i * 13L);
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        ParquetMetadata baseFooter = loadFooter(new TrackingStorageObject(data));
        BlockMetaData rg0 = baseFooter.getBlocks().get(0);
        ColumnChunkMetaData col = rg0.getColumns().get(0);
        OffsetIndex fullOi = readOffsetIndexForTest(data, col);
        assertTrue("fixture must span multiple data pages", fullOi.getPageCount() >= 2);

        // Truncate the OffsetIndex to only its original first PageLocation: starts at row 0 and
        // matches firstDataPageOffset, but ends strictly before chunkEnd.
        var truncatedThrift = new org.apache.parquet.format.OffsetIndex(
            List.of(new org.apache.parquet.format.PageLocation(fullOi.getOffset(0), fullOi.getCompressedPageSize(0), 0L))
        );
        OffsetIndex truncatedOi = org.apache.parquet.format.converter.ParquetMetadataConverter.fromParquetOffsetIndex(truncatedThrift);
        byte[] truncatedBytes = serializeOffsetIndex(truncatedThrift);
        byte[] patched = new byte[data.length + truncatedBytes.length];
        System.arraycopy(data, 0, patched, 0, data.length);
        System.arraycopy(truncatedBytes, 0, patched, data.length, truncatedBytes.length);

        assertTrue(PreloadedRowGroupMetadata.isValidOffsetIndex(fullOi, col, rg0.getRowCount(), data.length));
        assertFalse(PreloadedRowGroupMetadata.isValidOffsetIndex(truncatedOi, col, rg0.getRowCount(), patched.length));

        BlockMetaData copy = new BlockMetaData();
        copy.setRowCount(rg0.getRowCount());
        copy.setTotalByteSize(rg0.getTotalByteSize());
        copy.setPath(rg0.getPath());
        copy.setOrdinal(rg0.getOrdinal());
        copy.setRowIndexOffset(rg0.getRowIndexOffset());
        copy.addColumn(
            cloneColumnChunkWithOffsetIndex(
                col,
                new org.apache.parquet.internal.hadoop.metadata.IndexReference(data.length, truncatedBytes.length)
            )
        );
        ParquetMetadata patchedFooter = new ParquetMetadata(baseFooter.getFileMetaData(), List.of(copy));

        TrackingStorageObject so = new TrackingStorageObject(patched);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        long[] positions = { 0, rows - 1 };
        try (ColumnExtractor extractor = new ParquetColumnExtractor(so, reader, patchedFooter, ErrorPolicy.PERMISSIVE)) {
            try (LongBlock block = (LongBlock) extractor.extract("v", positions, blockFactory)) {
                assertEquals(positions.length, block.getPositionCount());
                assertEquals(0L, block.getLong(0));
                assertEquals((rows - 1L) * 13L, block.getLong(1));
            }
        }
        assertEquals(
            "incomplete OffsetIndex must fall back to whole-chunk read",
            col.getTotalSize(),
            sumOverlappingBytes(so.reads, col.getStartingPos(), col.getStartingPos() + col.getTotalSize())
        );
    }

    private static byte[] serializeOffsetIndex(org.apache.parquet.format.OffsetIndex oi) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        Util.writeOffsetIndex(oi, baos);
        return baos.toByteArray();
    }

    private static ColumnChunkMetaData cloneColumnChunkWithOffsetIndex(
        ColumnChunkMetaData c,
        org.apache.parquet.internal.hadoop.metadata.IndexReference ref
    ) {
        ColumnChunkMetaData cloned = ColumnChunkMetaData.get(
            c.getPath(),
            c.getPrimitiveType(),
            c.getCodec(),
            c.getEncodingStats(),
            c.getEncodings(),
            c.getStatistics(),
            c.getFirstDataPageOffset(),
            c.getDictionaryPageOffset(),
            c.getValueCount(),
            c.getTotalSize(),
            c.getTotalUncompressedSize()
        );
        if (ref != null) {
            cloned.setOffsetIndexReference(ref);
        }
        return cloned;
    }

    private static long sumOverlappingBytes(List<long[]> reads, long windowStart, long windowEnd) {
        long total = 0;
        for (long[] r : reads) {
            long start = Math.max(r[0], windowStart);
            long end = Math.min(r[0] + r[1], windowEnd);
            if (end > start) {
                total += end - start;
            }
        }
        return total;
    }

    private static OffsetIndex readOffsetIndexForTest(byte[] data, ColumnChunkMetaData col) throws IOException {
        var ref = col.getOffsetIndexReference();
        var thrift = Util.readOffsetIndex(new ByteArrayInputStream(data, (int) ref.getOffset(), ref.getLength()));
        return org.apache.parquet.format.converter.ParquetMetadataConverter.fromParquetOffsetIndex(thrift);
    }

    private static ParquetMetadata stripOffsetIndexes(ParquetMetadata footer) {
        List<BlockMetaData> blocks = new ArrayList<>();
        for (BlockMetaData orig : footer.getBlocks()) {
            BlockMetaData copy = new BlockMetaData();
            copy.setRowCount(orig.getRowCount());
            copy.setTotalByteSize(orig.getTotalByteSize());
            copy.setPath(orig.getPath());
            copy.setOrdinal(orig.getOrdinal());
            copy.setRowIndexOffset(orig.getRowIndexOffset());
            for (ColumnChunkMetaData c : orig.getColumns()) {
                ColumnChunkMetaData stripped = ColumnChunkMetaData.get(
                    c.getPath(),
                    c.getPrimitiveType(),
                    c.getCodec(),
                    c.getEncodingStats(),
                    c.getEncodings(),
                    c.getStatistics(),
                    c.getFirstDataPageOffset(),
                    c.getDictionaryPageOffset(),
                    c.getValueCount(),
                    c.getTotalSize(),
                    c.getTotalUncompressedSize()
                );
                copy.addColumn(stripped);
            }
            blocks.add(copy);
        }
        return new ParquetMetadata(footer.getFileMetaData(), blocks);
    }

    // -----------------------------------------------------------------------------------------
    // Fixtures
    // -----------------------------------------------------------------------------------------

    /**
     * Readable int {@code v} plus a {@code LIST} of struct {@code outputs} (UNSUPPORTED). Used by
     * the deferred-extract null-fill tests: unsupported name, absent name, and mixed extract.
     */
    private byte[] writeIntAndUnsupportedListOfStructFile(int rows) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test {
              required int32 v;
              optional group outputs (LIST) {
                repeated group list {
                  optional group element {
                    optional binary key (UTF8);
                    optional int64 n;
                  }
                }
              }
            }
            """);
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.add("v", i);
                Group outputs = g.addGroup("outputs");
                Group element = outputs.addGroup("list").addGroup("element");
                element.add("key", Binary.fromString("k" + i));
                element.add("n", (long) i);
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 64 * 1024 * 1024L);
    }

    /** SNAPPY-compressed single-int column, dictionary encoding off so the payload is a data page. */
    private byte[] writeSnappyIntFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("v").named("ints");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        OutputFile outputFile = inMemoryOutputFile(out);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64 * 1024 * 1024L)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                writer.write(factory.newGroup().append("v", i * 1_000_003));
            }
        }
        return out.toByteArray();
    }

    private byte[] corruptColumnPayload(byte[] parquet) throws IOException {
        ColumnChunkMetaData col = loadFooter(createStorageObject(parquet)).getBlocks().get(0).getColumns().get(0);
        long dataPageOffset = col.getFirstDataPageOffset();
        int start = Math.toIntExact(dataPageOffset > 0 ? dataPageOffset : col.getStartingPos());
        int end = Math.toIntExact(col.getStartingPos() + col.getTotalSize());
        // Skip the page header (thrift, typically a few dozen bytes). Trailing CRC is not verified
        // by PrefetchedPageReader, so scrambling only the tail would not fail decompression.
        int from = start + 32;
        assertTrue("column chunk too small to scramble a data-page payload", end - from > 8);
        byte[] damaged = parquet.clone();
        for (int i = from; i < end; i++) {
            damaged[i] ^= 0x5A;
        }
        return damaged;
    }

    /** Single-int-column file with sequential values 0..rows-1. One row group. */
    private byte[] writeIntFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("v").named("ints");
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                groups.add(factory.newGroup().append("v", i));
            }
            return groups;
        }, /* rowGroupBytes = */ 64 * 1024 * 1024L);
    }

    /**
     * Two optional columns (int, string) where the first half of the rows are null and the rest
     * carry values ({@code opt_int = r}, {@code opt_str = "row-r"}). A small row-group budget forces
     * multiple row groups so a null row (position 0) and a valued row (last position) land in
     * different buckets — the setup {@link #testExtractNullLeadingBucketGather} needs to produce a
     * null-leading concatenation.
     */
    private byte[] writeNullLeadingMultiRowGroupFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("opt_int")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("opt_str")
            .named("null_leading");
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                if (i >= rows / 2) {
                    g.add("opt_int", i);
                    g.add("opt_str", Binary.fromString("row-" + i));
                }
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 1024L);
    }

    /** Same shape as {@link #writeIntFile} but with a small row-group budget so the writer
     *  splits into multiple groups, exercising the extractor's cross-row-group scan. */
    private byte[] writeMultiRowGroupFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT32).named("v").named("ints");
        // 1 KiB row-group budget: each int row is 4 bytes uncompressed plus parquet overhead, so
        // 500 rows split comfortably into multiple row groups.
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                groups.add(factory.newGroup().append("v", i));
            }
            return groups;
        }, /* rowGroupBytes = */ 1024L);
    }

    private byte[] writeNullableIntMultiRowGroupFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage().optional(PrimitiveType.PrimitiveTypeName.INT32).named("v").named("ints");
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                if (i % 5 != 0) {
                    g.append("v", i);
                }
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 1024L);
    }

    /**
     * Single-int-list-column file with {@code rows} rows; row {@code r} has list length
     * {@code r % 5} and values {@code r*10, r*10+1, ...}. Empty lists at every fifth row exercise
     * the rep-level walk; {@code rows = 60} keeps the file small (single row group) but covers
     * enough rep-level transitions to catch off-by-one bugs in the sparse skip loop.
     */
    private byte[] writeIntListFile(int rows) throws IOException {
        return writeIntListFile(rows, /* rowGroupBytes = */ 64 * 1024 * 1024L);
    }

    private byte[] writeMultiRowGroupIntListFile(int rows) throws IOException {
        return writeIntListFile(rows, /* rowGroupBytes = */ 1024L);
    }

    private byte[] writeIntListFile(int rows, long rowGroupBytes) throws IOException {
        org.apache.parquet.schema.Type intList = Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT32).named("vals");
        MessageType schema = new MessageType("ints_list", intList);
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                int listLen = i % 5;
                if (listLen > 0) {
                    Group vals = g.addGroup("vals");
                    for (int k = 0; k < listLen; k++) {
                        vals.addGroup("list").append("element", i * 10 + k);
                    }
                }
                // listLen == 0 → leave the "vals" group absent so the row materialises as an
                // empty list. This is the rep-level transition the sparse skip path has to walk.
                groups.add(g);
            }
            return groups;
        }, rowGroupBytes);
    }

    private static void assertAllNull(Block block, int expectedCount) {
        assertEquals(expectedCount, block.getPositionCount());
        // Eager scan emits ConstantNullBlock; a typed dense all-null would also pass isNull(i)
        // and areAllValuesNull(). Pin the constant-null shape so a stitch/decode regression
        // that still null-fills cells cannot hide here.
        assertTrue("unresolved extract must emit ConstantNullBlock", block instanceof ConstantNullBlock);
        assertTrue(block.areAllValuesNull());
    }

    private static long nextRowDivisibleByFive(long row) {
        long remainder = row % 5;
        return remainder == 0 ? row : row + (5 - remainder);
    }

    private static void assertIntListRow(IntBlock ints, int outputSlot, int row) {
        int listLen = row % 5;
        assertEquals("position count mismatch at output slot " + outputSlot, listLen, ints.getValueCount(outputSlot));
        int firstValue = ints.getFirstValueIndex(outputSlot);
        for (int k = 0; k < listLen; k++) {
            assertEquals("value at row " + row + " element " + k, row * 10 + k, ints.getInt(firstValue + k));
        }
    }

    /**
     * Three-column file (int, long, string) with a small row-group budget so the writer emits
     * multiple row groups. Used by the multi-column I/O coalescing test to verify that a
     * multi-column extract issues O(row groups) HTTP-equivalent reads rather than
     * O(row groups × columns).
     */
    private byte[] writeMixedTypeMultiRowGroupFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("v_int")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("v_long")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("v_str")
            .named("mixed");
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.add("v_int", i);
                g.add("v_long", (long) i * 1_000L);
                g.add("v_str", Binary.fromString("row-" + i));
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 1024L);
    }

    /** Three-column file: int, long, string. Used to exercise per-column extraction. */
    private byte[] writeMixedTypeFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("v_int")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("v_long")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("v_str")
            .named("mixed");
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.add("v_int", i);
                g.add("v_long", (long) i * 1_000L);
                g.add("v_str", Binary.fromString("row-" + i));
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 64 * 1024 * 1024L);
    }

    /**
     * File with an {@code event} STRUCT containing {@code id} (int) and {@code action} (string)
     * sub-fields. Small row-group budget forces multiple row groups so the cross-bucket path is
     * exercised. Row {@code r} has {@code event.id = r} and {@code event.action = "action-r"}.
     */
    private byte[] writeStructFile(int rows) throws IOException {
        MessageType schema = Types.buildMessage()
            .requiredGroup()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("action")
            .named("event")
            .named("events");
        return writeFile(schema, factory -> {
            List<Group> groups = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                Group event = g.addGroup("event");
                event.add("id", i);
                event.add("action", Binary.fromString("action-" + i));
                groups.add(g);
            }
            return groups;
        }, /* rowGroupBytes = */ 1024L);
    }

    private byte[] writeFile(MessageType schema, Function<SimpleGroupFactory, List<Group>> generator, long rowGroupBytes)
        throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        OutputFile outputFile = inMemoryOutputFile(out);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupBytes)
                .build()
        ) {
            for (Group g : generator.apply(factory)) {
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    private static OutputFile inMemoryOutputFile(ByteArrayOutputStream out) {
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
                        out.write(b);
                        position++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) throws IOException {
                        out.write(b, off, len);
                        position += len;
                    }

                    @Override
                    public void close() throws IOException {
                        out.close();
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
                return "memory://test.parquet";
            }
        };
    }

    private static StorageObject createStorageObject(byte[] data) {
        return createStorageObject(data, StoragePath.of("memory://test.parquet"));
    }

    private static StorageObject createStorageObject(byte[] data, StoragePath path) {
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
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.now();
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return path;
            }
        };
    }

    /**
     * In-memory {@link StorageObject} that records every {@code newStream(position, length)}
     * call. Used by {@link #testExtractTouchesOnlyTargetedRowGroups} to verify the targeted
     * extraction path only fetches bytes from row groups that actually own a surviving
     * position. The {@code newStream()} (no-arg, full-file) call is also recorded so the test
     * can detect a "scan the whole file" regression even if it sneaks in via that path.
     */
    private static class TrackingStorageObject extends AbstractTestStorageObject {
        private final byte[] data;
        private final String version;
        final List<long[]> reads = new ArrayList<>();

        TrackingStorageObject(byte[] data) {
            this(data, null);
        }

        TrackingStorageObject(byte[] data, String version) {
            this.data = data;
            this.version = version;
        }

        @Override
        public String version() {
            return version;
        }

        @Override
        public InputStream newStream() {
            reads.add(new long[] { 0L, data.length });
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            int pos = (int) position;
            int len = (int) Math.min(length, data.length - position);
            reads.add(new long[] { position, len });
            return new ByteArrayInputStream(data, pos, len);
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.now();
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("memory://test-tracking.parquet");
        }
    }

    /**
     * Async {@link StorageObject} that lets the test gate the completion of in-flight reads.
     * Reads whose byte window overlaps any of the configured "chunk windows" (the row group
     * column-chunk byte ranges from the parquet footer) are blocked on a latch until the test
     * calls {@link #release()}. All other reads (footer probes, dictionary metadata) pass
     * through immediately so the extractor can boot up. Used by
     * {@link #testExtractDispatchesPrefetchesInParallel} to assert per-row-group prefetches
     * are dispatched concurrently.
     */
    private static final class BlockingChunkStorageObject extends AbstractTestStorageObject {
        private final byte[] data;
        private final Executor executor;
        private final long[][] chunkWindows;
        private final CountDownLatch releaseLatch = new CountDownLatch(1);
        private final CountDownLatch dispatchedAtLeast = new CountDownLatch(3);
        private final AtomicInteger observedDispatches = new AtomicInteger();
        private final AtomicInteger completedBlocking = new AtomicInteger();

        BlockingChunkStorageObject(byte[] data, Executor executor, long[][] chunkWindows) {
            this.data = data;
            this.executor = executor;
            this.chunkWindows = chunkWindows;
        }

        void armLatch() {
            // No-op: latch is set up at construction time. The method exists to make test intent
            // explicit at the call site.
        }

        void release() {
            releaseLatch.countDown();
        }

        /**
         * True once every chunk-window GET that has been dispatched has also delivered (or
         * failed). Used so the second-wait cancel test can flip the signal only after
         * look-ahead futures are done, forcing {@code waitForNextCompleted}'s fast path.
         */
        boolean awaitDispatchedReadsCompleted(long timeout, TimeUnit unit) throws InterruptedException {
            long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
            while (true) {
                int dispatched = observedDispatches.get();
                if (dispatched >= 3 && completedBlocking.get() >= dispatched) {
                    return true;
                }
                if (System.nanoTime() >= deadlineNanos) {
                    return dispatched >= 3 && completedBlocking.get() >= dispatched;
                }
                Thread.sleep(5);
            }
        }

        private boolean overlapsAnyChunk(long position, long length) {
            long start = position;
            long end = position + length;
            for (long[] w : chunkWindows) {
                if (start < w[1] && w[0] < end) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            int pos = (int) position;
            int len = (int) Math.min(length, data.length - position);
            return new ByteArrayInputStream(data, pos, len);
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.now();
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("memory://test-blocking.parquet");
        }

        @Override
        public boolean supportsNativeAsync() {
            return true;
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor unused,
            ActionListener<DirectReadBuffer> listener
        ) {
            boolean blocking = overlapsAnyChunk(position, length);
            if (blocking) {
                observedDispatches.incrementAndGet();
                dispatchedAtLeast.countDown();
            }
            executor.execute(() -> {
                try {
                    if (blocking) {
                        if (releaseLatch.await(20, TimeUnit.SECONDS) == false) {
                            listener.onFailure(new IOException("blocking read was not released within timeout"));
                            return;
                        }
                    }
                    int pos = (int) position;
                    int len = (int) Math.min(length, data.length - position);
                    byte[] copy = new byte[len];
                    System.arraycopy(data, pos, copy, 0, len);
                    listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(copy), () -> {}));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    listener.onFailure(new IOException("interrupted while waiting for release", e));
                } finally {
                    if (blocking) {
                        completedBlocking.incrementAndGet();
                    }
                }
            });
        }
    }
}
