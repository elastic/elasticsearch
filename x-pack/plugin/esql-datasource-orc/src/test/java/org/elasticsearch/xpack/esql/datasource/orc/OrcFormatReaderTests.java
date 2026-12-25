/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.orc;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ListColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgumentFactory;
import org.apache.hadoop.hive.serde2.io.HiveDecimalWritable;
import org.apache.lucene.util.BytesRef;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.apache.orc.impl.OrcTail;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader.SplitRange;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class OrcFormatReaderTests extends ESTestCase {

    private static final StorageIdentity NOOP_IDENTITY = new StorageIdentity() {};

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * A reader that treats the given columns as declared-type — the ones whose target came from an explicit declaration
     * and are therefore licensed to coerce (including narrow) toward it. Mirrors what {@code FileSourceFactory} threads
     * from a dataset mapping in production; without it a coercion that is not a pure widening is treated as an inferred
     * clash and the whole column null-fills.
     */
    private OrcFormatReader declaredReader(String... declaredColumns) {
        return (OrcFormatReader) new OrcFormatReader(blockFactory).withDeclaredTypeColumns(Set.of(declaredColumns));
    }

    public void testFormatName() {
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        assertEquals("orc", reader.formatName());
    }

    public void testFileExtensions() {
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<String> extensions = reader.fileExtensions();
        assertEquals(1, extensions.size());
        assertTrue(extensions.contains(".orc"));
    }

    public void testDoesNotSupportWholeFileCompression() {
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        assertFalse("ORC requires random access and cannot be wrapped in a whole-file compressor", reader.supportsWholeFileCompression());
    }

    /**
     * A node-singleton reader stays on its construction factory. {@code withBlockFactory} copies
     * decode onto a per-read factory and keeps the footer caches. The node breaker is one byte, so
     * any page that still hit it would trip; success plus live usage on the per-read breaker is the
     * proof. Cache identity is pinned in {@link OrcFormatReaderStateLifecycleTests}.
     */
    public void testWithBlockFactoryChargesThePerReadBreakerNotTheFooterCache() throws Exception {
        LimitedBreaker nodeBreaker = new LimitedBreaker("node", ByteSizeValue.ofBytes(1));
        CircuitBreaker[] readBreaker = new CircuitBreaker[1];
        BlockFactory nodeFactory = new BlockFactory(nodeBreaker, BigArrays.NON_RECYCLING_INSTANCE);
        BlockFactory readFactory = trackingBlockFactory(readBreaker);
        OrcFormatReader nodeReader = new OrcFormatReader(nodeFactory);
        assertSame("same factory is a no-op so the node singleton is unchanged", nodeReader, nodeReader.withBlockFactory(nodeFactory));
        OrcFormatReader perRead = nodeReader.withBlockFactory(readFactory);
        assertNotSame("a distinct factory must copy, not mutate the node singleton", nodeReader, perRead);
        assertSame("footer byte cache stays the node instance", nodeReader.footerBytesForTests(), perRead.footerBytesForTests());

        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            idCol.vector[0] = 1;
            nameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            idCol.vector[1] = 2;
            nameCol.setVal(1, "Bob".getBytes(StandardCharsets.UTF_8));
        });
        FormatReadContext context = FormatReadContext.builder().projectedColumns(List.of("id", "name")).batchSize(8).build();
        try (CloseableIterator<Page> iterator = perRead.read(createStorageObject(orcData), context)) {
            assertTrue(iterator.hasNext());
            Page page = iterator.next();
            assertThat("per-read page allocations must hit the bound factory", readBreaker[0].getUsed(), greaterThan(0L));
            assertEquals("the node singleton must not see those allocations", 0L, nodeBreaker.getUsed());
            page.releaseBlocks();
        }
        assertEquals(0L, readBreaker[0].getUsed());
        assertEquals(0L, nodeBreaker.getUsed());
    }

    public void testSsdByteCacheDelegationSkipsFooterByteHeapWhileKeepingParsedFootersWarm() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            ((LongColumnVector) batch.cols[0]).vector[0] = 1;
            ((BytesColumnVector) batch.cols[1]).setVal(0, "a".getBytes(StandardCharsets.UTF_8));
            ((LongColumnVector) batch.cols[0]).vector[1] = 2;
            ((BytesColumnVector) batch.cols[1]).setVal(1, "b".getBytes(StandardCharsets.UTF_8));
        });
        AtomicInteger streamReads = new AtomicInteger();
        AtomicInteger rangeReads = new AtomicInteger();
        StorageObject delegate = createStorageObject(orcData);
        StorageObject counting = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                delegate.attachMetrics(metrics, scheme);
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                streamReads.incrementAndGet();
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                streamReads.incrementAndGet();
                rangeReads.incrementAndGet();
                return delegate.newStream(position, length);
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }

            @Override
            public String version() {
                return delegate.version();
            }
        };

        Map<FooterByteCache.Key, byte[]> ssdStoreMap = new HashMap<>();
        ExternalByteCache ssdStore = new ExternalByteCache() {
            @Override
            public byte[] get(FooterByteCache.Key k) {
                return ssdStoreMap.get(k);
            }

            @Override
            public void put(FooterByteCache.Key k, byte[] bytes) {
                ssdStoreMap.put(k, bytes);
            }

            @Override
            public long weightBytes() {
                return ssdStoreMap.values().stream().mapToLong(b -> b.length).sum();
            }

            @Override
            public boolean isHeapBacked() {
                return false;
            }
        };

        OrcFormatReader delegated = new OrcFormatReader(Settings.EMPTY, blockFactory, ssdStore);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(counting, counting.length());
        List<SplitRange> first = delegated.discoverSplitRanges(counting);
        assertFalse(first.isEmpty());
        int readsAfterFirst = streamReads.get();
        int rangeReadsAfterFirst = rangeReads.get();
        assertThat(readsAfterFirst, greaterThan(0));
        assertThat(rangeReadsAfterFirst, greaterThan(0));
        assertEquals(0L, delegated.footerBytesForTests().weightBytes());
        assertThat("SSD ExternalByteCache must store raw bytes", ssdStoreMap.size(), greaterThan(0));
        assertNotNull("parsed ORC tail must still be cached when raw bytes are delegated to SSD", delegated.parsedTailForTests(key));
        assertThat("fill ratio must still reflect ParsedFooterCache", delegated.maxCacheFillRatio(), greaterThan(0.0));

        List<SplitRange> second = delegated.discoverSplitRanges(counting);
        assertEquals(first.size(), second.size());
        assertEquals("second call must hit ParsedFooterCache with zero storage reads", readsAfterFirst, streamReads.get());
        assertEquals(0L, delegated.footerBytesForTests().weightBytes());

        // A second reader sharing the same SSD ExternalByteCache with a cold ParsedFooterCache reads from SSD with 0 range reads.
        OrcFormatReader secondReader = new OrcFormatReader(Settings.EMPTY, blockFactory, ssdStore);
        List<SplitRange> third = secondReader.discoverSplitRanges(counting);
        assertEquals(first.size(), third.size());
        assertEquals(
            "cold parsed cache must hit SSD ExternalByteCache with zero footer range reads",
            rangeReadsAfterFirst,
            rangeReads.get()
        );
        assertEquals(0L, secondReader.footerBytesForTests().weightBytes());
    }

    /** Files that disagree on what {@code x} is have it read as unsupported, whole or by range, though this one holds numbers. */
    public void testColumnPinnedAsUnsupportedReadsNull() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("x", TypeDescription.createLong());
        byte[] orcData = createSingleStripeOrcFile(schema, 3, (batch, row, slot) -> {
            ((LongColumnVector) batch.cols[0]).vector[slot] = row;
            ((LongColumnVector) batch.cols[1]).vector[slot] = 100 + row;
        });
        List<DatasetField> pinned = List.of(
            DatasetField.value("id", DataType.LONG, true),
            DatasetField.value("x", DataType.UNSUPPORTED, true)
        );
        List<String> projection = List.of("id", "x");
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        FormatReadContext whole = FormatReadContext.builder().projectedColumns(projection).batchSize(8).readSchema(pinned).build();
        RangeReadContext range = new RangeReadContext(projection, 8, 0, orcData.length, pinned, ErrorPolicy.STRICT);
        for (boolean byRange : new boolean[] { false, true }) {
            StorageObject object = createStorageObject(orcData);
            try (CloseableIterator<Page> pages = byRange ? reader.readRange(object, range) : reader.read(object, whole)) {
                Page page = pages.next();
                try {
                    assertEquals(3, page.getPositionCount());
                    assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(2));
                    assertTrue(page.getBlock(1).areAllValuesNull());
                } finally {
                    page.releaseBlocks();
                }
                assertFalse(pages.hasNext());
            }
        }
    }

    private static BlockFactory trackingBlockFactory(CircuitBreaker[] outBreaker) {
        BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofMb(64)).withCircuitBreaking();
        CircuitBreaker breaker = bigArrays.breakerService().getBreaker(CircuitBreaker.REQUEST);
        outBreaker[0] = breaker;
        return BlockFactory.builder(bigArrays).breaker(breaker).build();
    }

    /**
     * Verifies counters passed via {@link FormatReadContext#readCounters()} are populated after a real
     * read drains an ORC file. Sibling-parity with
     * {@code NdJsonFormatReaderStatusSnapshotTests} / {@code CsvFormatReaderStatusSnapshotTests};
     * lives here to reuse the Hadoop FileSystem test infrastructure rather than duplicate it.
     */
    public void testStatusSnapshotPopulatedAfterDrain() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            for (int i = 0; i < 3; i++) {
                idCol.vector[i] = i;
                nameCol.setVal(i, ("row-" + i).getBytes(StandardCharsets.UTF_8));
            }
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        OrcReaderCounters counters = (OrcReaderCounters) reader.newReadCounters();
        FormatReadContext context = FormatReadContext.builder().batchSize(1024).readCounters(counters).build();

        try (CloseableIterator<Page> iterator = reader.read(storageObject, context)) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                page.releaseBlocks();
            }
        }

        assertEquals("3 data rows drained from the file", 3L, counters.snapshot().rowsEmitted());
    }

    /**
     * A batch size at or above the external-source default (4,096 rows, or a larger {@code page_size} pragma) shapes the
     * emitted pages exactly within one stripe.
     */
    public void testLargeBatchSizeShapesPages() throws Exception {
        int batchSize = randomFrom(4096, 8192);
        int totalRows = 2 * batchSize + randomIntBetween(1, batchSize - 1);
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("tag", TypeDescription.createString());
        byte[] orcData = createSingleStripeOrcFile(schema, totalRows, (batch, row, slot) -> {
            ((LongColumnVector) batch.cols[0]).vector[slot] = row;
            ((BytesColumnVector) batch.cols[1]).setVal(slot, ("tag-" + (row % 7)).getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<Integer> pageSizes = new ArrayList<>();
        long nextId = 0;
        try (CloseableIterator<Page> iterator = reader.read(createStorageObject(orcData), FormatReadContext.of(null, batchSize))) {
            while (iterator.hasNext()) {
                Page page = iterator.next();
                try {
                    pageSizes.add(page.getPositionCount());
                    LongBlock ids = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        assertEquals(nextId++, ids.getLong(ids.getFirstValueIndex(p)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        assertEquals(List.of(batchSize, batchSize, totalRows - 2 * batchSize), pageSizes);
    }

    /**
     * A string column's per-stripe size is its decoded bytes (the summed value lengths), not its bytes on disk, which ORC's
     * encoding and compression can shrink to a fraction of what a reader copies into blocks.
     */
    public void testStripeStatisticsPublishDecodedStringBytes() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("tag", TypeDescription.createString());
        int rows = 500;
        byte[] value = "abcdefghij".repeat(10).getBytes(StandardCharsets.UTF_8);
        byte[] orcData = createSingleStripeOrcFile(
            schema,
            rows,
            (batch, row, slot) -> ((BytesColumnVector) batch.cols[0]).setVal(slot, value)
        );
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        Map<String, Object> stripeStats = reader.discoverSplitRanges(createStorageObject(orcData)).getFirst().statistics();
        assertEquals((long) rows * value.length, ((Number) stripeStats.get("_stats.columns.tag.size_bytes")).longValue());
    }

    /** A string column of empty values has a real decoded size of zero, so it is published as measured. */
    public void testStripeStatisticsPublishZeroDecodedBytesForEmptyStrings() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("tag", TypeDescription.createString());
        byte[] empty = new byte[0];
        byte[] orcData = createSingleStripeOrcFile(
            schema,
            50,
            (batch, row, slot) -> ((BytesColumnVector) batch.cols[0]).setVal(slot, empty)
        );
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        Map<String, Object> stripeStats = reader.discoverSplitRanges(createStorageObject(orcData)).getFirst().statistics();
        assertEquals(0L, ((Number) stripeStats.get("_stats.columns.tag.size_bytes")).longValue());
    }

    /** Nested types count their own vector and their children's: a struct has no value slot, a list has offsets and lengths. */
    public void testRowBatchEstimateForNestedTypes() {
        TypeDescription nested = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("point", TypeDescription.createStruct().addField("x", TypeDescription.createDouble()))
            .addField("tags", TypeDescription.createList(TypeDescription.createString()));
        // id: 8 + 1; point: 0 + 1, x: 8 + 1; tags: 16 + 1, element: 16 + 1.
        long children = 0;
        for (TypeDescription child : nested.getChildren()) {
            children += OrcFormatReader.estimateRowBatchBytesPerRow(child);
        }
        assertEquals(9L + 10L + 34L, children);
    }

    /**
     * The row batch ORC allocates for the file's whole schema is charged to the breaker before it is allocated, so an
     * over-limit batch is rejected on open, and the charge is released on close.
     */
    public void testRowBatchChargedToBreakerAndReleasedOnClose() throws Exception {
        int batchSize = 4096;
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("tag", TypeDescription.createString())
            .addField("score", TypeDescription.createDouble());
        byte[] orcData = createSingleStripeOrcFile(schema, 10, (batch, row, slot) -> {
            ((LongColumnVector) batch.cols[0]).vector[slot] = row;
            ((BytesColumnVector) batch.cols[1]).setVal(slot, "t".getBytes(StandardCharsets.UTF_8));
            ((DoubleColumnVector) batch.cols[2]).vector[slot] = row;
        });
        // Per row: the 4-byte selection index, then long 8 + string 16 + double 8, with a null flag each (the root struct has
        // no vector of its own).
        long expected = batchSize * 39L;

        long[] used = new long[1];
        long[] rowBatchCharge = new long[1];
        NoopCircuitBreaker tracking = new NoopCircuitBreaker(CircuitBreaker.REQUEST) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                used[0] += bytes;
                if ("orc_row_batch".equals(label)) {
                    rowBatchCharge[0] += bytes;
                }
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                used[0] += bytes;
            }
        };
        OrcFormatReader reader = new OrcFormatReader(BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(tracking).build());
        try (CloseableIterator<Page> iterator = reader.read(createStorageObject(orcData), FormatReadContext.of(null, batchSize))) {
            while (iterator.hasNext()) {
                iterator.next().releaseBlocks();
            }
        }
        assertEquals(expected, rowBatchCharge[0]);
        assertEquals(0L, used[0]);

        NoopCircuitBreaker limited = new NoopCircuitBreaker(CircuitBreaker.REQUEST) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                throw new CircuitBreakingException("over limit", bytes, expected - 1, CircuitBreaker.Durability.TRANSIENT);
            }
        };
        OrcFormatReader limitedReader = new OrcFormatReader(
            BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(limited).build()
        );
        expectThrows(
            CircuitBreakingException.class,
            () -> limitedReader.read(createStorageObject(orcData), FormatReadContext.of(null, batchSize))
        );
    }

    /**
     * Verifies that two separate counter instances do not share state even when using the same reader.
     */
    public void testSiblingQueryReadersHaveIsolatedCounters() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            for (int i = 0; i < 3; i++) {
                idCol.vector[i] = i;
                nameCol.setVal(i, ("row-" + i).getBytes(StandardCharsets.UTF_8));
            }
        });
        StorageObject storageObject = createStorageObject(orcData);

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        OrcReaderCounters firstCounters = (OrcReaderCounters) reader.newReadCounters();
        OrcReaderCounters secondCounters = (OrcReaderCounters) reader.newReadCounters();

        FormatReadContext firstContext = FormatReadContext.builder().batchSize(1024).readCounters(firstCounters).build();
        try (CloseableIterator<Page> iterator = reader.read(storageObject, firstContext)) {
            while (iterator.hasNext()) {
                iterator.next().releaseBlocks();
            }
        }

        assertTrue("the reader that ran must report its own work", firstCounters.snapshot().rowsEmitted() > 0);
        assertEquals("the sibling counters must not see it", 0L, secondCounters.snapshot().rowsEmitted());
    }

    public void testReadSchemaFromSimpleOrc() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString())
            .addField("age", TypeDescription.createInt())
            .addField("active", TypeDescription.createBoolean());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            LongColumnVector ageCol = (LongColumnVector) batch.cols[2];
            LongColumnVector activeCol = (LongColumnVector) batch.cols[3];

            idCol.vector[0] = 1L;
            nameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            ageCol.vector[0] = 30;
            activeCol.vector[0] = 1;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        List<DatasetField> attributes = metadata.schema();

        assertEquals(4, attributes.size());

        assertEquals("id", attributes.get(0).name());
        assertEquals(DataType.LONG, attributes.get(0).dataType());

        assertEquals("name", attributes.get(1).name());
        assertEquals(DataType.KEYWORD, attributes.get(1).dataType());

        assertEquals("age", attributes.get(2).name());
        assertEquals(DataType.INTEGER, attributes.get(2).dataType());

        assertEquals("active", attributes.get(3).name());
        assertEquals(DataType.BOOLEAN, attributes.get(3).dataType());
    }

    /**
     * Regression: every attribute produced from an ORC schema must be nullable regardless of the column shape.
     * ORC's {@code TypeDescription} encodes no non-null guarantee at the schema level — per-file non-null observations live
     * only in footer statistics — so defaulting attributes to non-nullable would cause planner rules (e.g. {@code COALESCE}
     * simplification, {@code IS NULL}/{@code IS NOT NULL} rewriting) to drop legitimate null rows. The schema below covers
     * the representative scalar, list and {@code UNSUPPORTED} (binary) mappings of {@code convertOrcTypeToEsql}.
     */
    public void testSchemaAttributesAreAlwaysNullable() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("age", TypeDescription.createInt())
            .addField("name", TypeDescription.createString())
            .addField("score", TypeDescription.createDouble())
            .addField("ratio", TypeDescription.createFloat())
            .addField("active", TypeDescription.createBoolean())
            .addField("created", TypeDescription.createTimestamp())
            .addField("created_utc", TypeDescription.createTimestampInstant())
            .addField("birth", TypeDescription.createDate())
            .addField("price", TypeDescription.createDecimal().withPrecision(10).withScale(2))
            .addField("payload", TypeDescription.createBinary())
            .addField("tags", TypeDescription.createList(TypeDescription.createString()));

        byte[] orcData = createOrcFile(schema, batch -> { batch.size = 0; });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        List<DatasetField> attributes = reader.metadata(storageObject).schema();
        assertEquals(schema.getFieldNames().size(), attributes.size());
        for (DatasetField attr : attributes) {
            assertTrue("attribute [" + attr.name() + "] should be nullable", attr.nullable());
        }
    }

    public void testReadDataFromSimpleOrc() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString())
            .addField("score", TypeDescription.createDouble());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            DoubleColumnVector scoreCol = (DoubleColumnVector) batch.cols[2];

            idCol.vector[0] = 1L;
            nameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[0] = 95.5;

            idCol.vector[1] = 2L;
            nameCol.setVal(1, "Bob".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[1] = 87.3;

            idCol.vector[2] = 3L;
            nameCol.setVal(2, "Charlie".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[2] = 92.1;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(3, page.getPositionCount());
            assertEquals(3, page.getBlockCount());

            assertEquals(1L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(new BytesRef("Alice"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()));
            assertEquals(95.5, ((DoubleBlock) page.getBlock(2)).getDouble(0), 0.001);

            assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(1));
            assertEquals(new BytesRef("Bob"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(1, new BytesRef()));
            assertEquals(87.3, ((DoubleBlock) page.getBlock(2)).getDouble(1), 0.001);

            assertEquals(3L, ((LongBlock) page.getBlock(0)).getLong(2));
            assertEquals(new BytesRef("Charlie"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(2, new BytesRef()));
            assertEquals(92.1, ((DoubleBlock) page.getBlock(2)).getDouble(2), 0.001);
        });
    }

    public void testBinaryColumnMapsToUnsupported() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("payload", TypeDescription.createBinary());
        byte[] orcData = createOrcFile(schema, batch -> { batch.size = 0; });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<DatasetField> attributes = reader.metadata(createStorageObject(orcData)).schema();
        assertEquals(1, attributes.size());
        assertEquals(DataType.UNSUPPORTED, attributes.get(0).dataType());
    }

    public void testStringColumnWithInvalidUtf8IsSanitized() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("name", TypeDescription.createString());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[0];
            // 0xF8..0xFF is never a valid UTF-8 lead byte; it is exactly what crashes the TopN Utf8 encoder.
            nameCol.setVal(0, new byte[] { (byte) 0xFF, (byte) 0xF8 });
            nameCol.setVal(1, "ok".getBytes(StandardCharsets.UTF_8));
        });

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        StorageObject storageObject = createStorageObject(orcData);
        assertEquals(DataType.KEYWORD, reader.metadata(storageObject).schema().get(0).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            // Two invalid lead bytes -> two U+FFFD.
            assertEquals(new BytesRef("\uFFFD\uFFFD"), block.getBytesRef(0, new BytesRef()));
            assertEquals(new BytesRef("ok"), block.getBytesRef(1, new BytesRef()));
        });
    }

    public void testReadWithColumnProjection() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString())
            .addField("score", TypeDescription.createDouble());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            DoubleColumnVector scoreCol = (DoubleColumnVector) batch.cols[2];

            idCol.vector[0] = 1L;
            nameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[0] = 95.5;

            idCol.vector[1] = 2L;
            nameCol.setVal(1, "Bob".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[1] = 87.3;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, List.of("name", "score"), page -> {
            assertEquals(2, page.getPositionCount());
            assertEquals(2, page.getBlockCount());

            assertEquals(new BytesRef("Alice"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()));
            assertEquals(95.5, ((DoubleBlock) page.getBlock(1)).getDouble(0), 0.001);

            assertEquals(new BytesRef("Bob"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(1, new BytesRef()));
            assertEquals(87.3, ((DoubleBlock) page.getBlock(1)).getDouble(1), 0.001);
        });
    }

    public void testProjectedColumnMissingFromFileReturnsNullBlock() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString())
            .addField("score", TypeDescription.createDouble());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            DoubleColumnVector scoreCol = (DoubleColumnVector) batch.cols[2];

            idCol.vector[0] = 1L;
            nameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[0] = 95.5;

            idCol.vector[1] = 2L;
            nameCol.setVal(1, "Bob".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[1] = 87.3;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, List.of("id", "nonexistent", "score"), page -> {
            assertEquals(2, page.getPositionCount());
            assertEquals(3, page.getBlockCount());

            assertEquals(1L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertTrue(page.getBlock(1).isNull(0));
            assertEquals(95.5, ((DoubleBlock) page.getBlock(2)).getDouble(0), 0.001);

            assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(1));
            assertTrue(page.getBlock(1).isNull(1));
            assertEquals(87.3, ((DoubleBlock) page.getBlock(2)).getDouble(1), 0.001);
        });
    }

    /**
     * A column declared in the query schema but absent from the ORC file's footer must emit an
     * informational warning via the {@link FormatReadContext#informationalWarningSink()} on the
     * first page produced. The warning must not fire before any page is read (row-group pruning
     * might return zero rows) and must not re-emit on subsequent pages.
     */
    public void testAbsentDeclaredColumnEmitsWarningSink() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("emp_no", TypeDescription.createInt())
            .addField("first_name", TypeDescription.createString());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector empNoCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector firstNameCol = (BytesColumnVector) batch.cols[1];
            empNoCol.vector[0] = 1;
            firstNameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            empNoCol.vector[1] = 2;
            firstNameCol.setVal(1, "Bob".getBytes(StandardCharsets.UTF_8));
        });

        // Project emp_no, first_name, AND department — department is absent from the ORC file.
        List<String> projection = List.of("emp_no", "first_name", "department");
        List<String> warnings = new ArrayList<>();
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(projection)
            .batchSize(1024)
            .informationalWarningSink(warnings::add)
            .build();

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), ctx)) {
            assertTrue("no warning before first page is polled", warnings.isEmpty());
            assertTrue(iter.hasNext());
            assertTrue("no warning after hasNext() — warning deferred to next()", warnings.isEmpty());
            Page page = iter.next();
            try {
                assertEquals(2, page.getPositionCount());
                assertEquals(3, page.getBlockCount());
                assertTrue("absent column must be a null block", page.getBlock(2).isNull(0));
                assertEquals(1, warnings.size());
                assertEquals(SkipWarnings.absentColumnMessage("department"), warnings.get(0));
            } finally {
                page.releaseBlocks();
            }
            // Drain any remaining pages; warning must not re-emit (emitAbsentColumnWarningsOnce is idempotent).
            while (iter.hasNext()) {
                iter.next().releaseBlocks();
            }
            assertEquals("warning must not re-emit on subsequent pages", 1, warnings.size());
        }
    }

    public void testReadWithBatching() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("value", TypeDescription.createInt());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 25;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            LongColumnVector valueCol = (LongColumnVector) batch.cols[1];
            for (int i = 0; i < 25; i++) {
                idCol.vector[i] = i + 1;
                valueCol.vector[i] = (i + 1) * 10;
            }
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        assertEquals(25, countRows(reader, storageObject, null, 10));
    }

    public void testReadBooleanColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("active", TypeDescription.createBoolean());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            LongColumnVector activeCol = (LongColumnVector) batch.cols[1];

            idCol.vector[0] = 1L;
            activeCol.vector[0] = 1;

            idCol.vector[1] = 2L;
            activeCol.vector[1] = 0;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            assertTrue(((BooleanBlock) page.getBlock(1)).getBoolean(0));
            assertFalse(((BooleanBlock) page.getBlock(1)).getBoolean(1));
        });
    }

    public void testReadIntegerColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("count", TypeDescription.createInt());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector countCol = (LongColumnVector) batch.cols[0];
            countCol.vector[0] = 100;
            countCol.vector[1] = 200;
            countCol.vector[2] = 300;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(3, page.getPositionCount());
            assertEquals(100, ((IntBlock) page.getBlock(0)).getInt(0));
            assertEquals(200, ((IntBlock) page.getBlock(0)).getInt(1));
            assertEquals(300, ((IntBlock) page.getBlock(0)).getInt(2));
        });
    }

    public void testReadFloatColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("temperature", TypeDescription.createFloat());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            DoubleColumnVector tempCol = (DoubleColumnVector) batch.cols[0];
            tempCol.vector[0] = 98.6;
            tempCol.vector[1] = 37.0;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            assertEquals(98.6, ((DoubleBlock) page.getBlock(0)).getDouble(0), 0.1);
            assertEquals(37.0, ((DoubleBlock) page.getBlock(0)).getDouble(1), 0.1);
        });
    }

    public void testMetadataReturnsCorrectSourceType() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((LongColumnVector) batch.cols[0]).vector[0] = 1L;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals("orc", metadata.sourceType());
    }

    public void testDoubleStatisticsServeFiniteBoundsAndNeverANaNBound() throws Exception {
        assertDoubleBounds(new double[] { 1.0, Double.NaN, 2.0 }, 1.0, 2.0);
        assertDoubleBounds(new double[] { Double.NaN, 1.0, 2.0 }, null, null);
        assertDoubleBounds(new double[] { Double.NaN, Double.NaN }, null, null);
    }

    private void assertDoubleBounds(double[] values, Double expectedMin, Double expectedMax) throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("d", TypeDescription.createDouble());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = values.length;
            System.arraycopy(values, 0, ((DoubleColumnVector) batch.cols[0]).vector, 0, values.length);
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        String label = Arrays.toString(values);

        SourceMetadata metadata = reader.metadata(createStorageObject(orcData));
        SourceStatistics.ColumnStatistics d = metadata.statistics().get().columnStatistics().get().get("d");
        assertEquals("file min of " + label, Optional.ofNullable(expectedMin), d.minValue());
        assertEquals("file max of " + label, Optional.ofNullable(expectedMax), d.maxValue());

        Map<String, Object> stripeStats = reader.discoverSplitRanges(createStorageObject(orcData)).getFirst().statistics();
        assertEquals("stripe min of " + label, expectedMin, stripeStats.get("_stats.columns.d.min"));
        assertEquals("stripe max of " + label, expectedMax, stripeStats.get("_stats.columns.d.max"));
    }

    public void testReadNullValuesInColumns() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString())
            .addField("score", TypeDescription.createDouble());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            DoubleColumnVector scoreCol = (DoubleColumnVector) batch.cols[2];

            idCol.vector[0] = 1L;
            nameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[0] = 95.5;

            idCol.noNulls = false;
            idCol.isNull[1] = true;
            nameCol.noNulls = false;
            nameCol.isNull[1] = true;
            scoreCol.noNulls = false;
            scoreCol.isNull[1] = true;

            idCol.vector[2] = 3L;
            nameCol.setVal(2, "Charlie".getBytes(StandardCharsets.UTF_8));
            scoreCol.vector[2] = 92.1;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(3, page.getPositionCount());

            LongBlock idBlock = (LongBlock) page.getBlock(0);
            assertEquals(1L, idBlock.getLong(0));
            assertTrue(idBlock.isNull(1));
            assertEquals(3L, idBlock.getLong(2));

            BytesRefBlock nameBlock = (BytesRefBlock) page.getBlock(1);
            assertEquals(new BytesRef("Alice"), nameBlock.getBytesRef(0, new BytesRef()));
            assertTrue(nameBlock.isNull(1));
            assertEquals(new BytesRef("Charlie"), nameBlock.getBytesRef(2, new BytesRef()));

            DoubleBlock scoreBlock = (DoubleBlock) page.getBlock(2);
            assertEquals(95.5, scoreBlock.getDouble(0), 0.001);
            assertTrue(scoreBlock.isNull(1));
            assertEquals(92.1, scoreBlock.getDouble(2), 0.001);
        });
    }

    public void testReadRepeatingVectors() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("constant", TypeDescription.createInt());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 5;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            LongColumnVector constantCol = (LongColumnVector) batch.cols[1];

            for (int i = 0; i < 5; i++) {
                idCol.vector[i] = i + 1;
            }
            constantCol.isRepeating = true;
            constantCol.vector[0] = 42;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(5, page.getPositionCount());

            LongBlock idBlock = (LongBlock) page.getBlock(0);
            for (int i = 0; i < 5; i++) {
                assertEquals(i + 1, idBlock.getLong(i));
            }

            IntBlock constantBlock = (IntBlock) page.getBlock(1);
            for (int i = 0; i < 5; i++) {
                assertEquals(42, constantBlock.getInt(i));
            }
        });
    }

    public void testReadTimestampColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("event_time", TypeDescription.createTimestampInstant());

        long epochMillis = Instant.parse("2024-01-15T10:30:00Z").toEpochMilli();

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            TimestampColumnVector tsCol = (TimestampColumnVector) batch.cols[1];

            idCol.vector[0] = 1L;
            tsCol.time[0] = epochMillis;
            tsCol.nanos[0] = 0;

            idCol.vector[1] = 2L;
            tsCol.time[1] = epochMillis + 3600_000;
            tsCol.nanos[1] = 0;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATETIME, metadata.schema().get(1).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            LongBlock tsBlock = (LongBlock) page.getBlock(1);
            assertEquals(epochMillis, tsBlock.getLong(0));
            assertEquals(epochMillis + 3600_000, tsBlock.getLong(1));
        });
    }

    public void testReadTimestampColumnWithNulls() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("event_time", TypeDescription.createTimestampInstant());

        long epochMillis = Instant.parse("2024-01-15T10:30:00Z").toEpochMilli();

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            TimestampColumnVector tsCol = (TimestampColumnVector) batch.cols[1];

            idCol.vector[0] = 1L;
            tsCol.time[0] = epochMillis;
            tsCol.nanos[0] = 0;

            idCol.vector[1] = 2L;
            tsCol.noNulls = false;
            tsCol.isNull[1] = true;

            idCol.vector[2] = 3L;
            tsCol.time[2] = epochMillis + 7200_000;
            tsCol.nanos[2] = 0;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(3, page.getPositionCount());
            LongBlock tsBlock = (LongBlock) page.getBlock(1);
            assertEquals(epochMillis, tsBlock.getLong(0));
            assertTrue(tsBlock.isNull(1));
            assertEquals(epochMillis + 7200_000, tsBlock.getLong(2));
        });
    }

    public void testReadDateColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("event_date", TypeDescription.createDate());

        long daysSinceEpoch = 19723L;

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            LongColumnVector dateCol = (LongColumnVector) batch.cols[1];

            idCol.vector[0] = 1L;
            dateCol.vector[0] = daysSinceEpoch;

            idCol.vector[1] = 2L;
            dateCol.vector[1] = daysSinceEpoch + 1;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            LongBlock dateBlock = (LongBlock) page.getBlock(1);
            assertEquals(daysSinceEpoch * 86_400_000L, dateBlock.getLong(0));
            assertEquals((daysSinceEpoch + 1) * 86_400_000L, dateBlock.getLong(1));
        });
    }

    public void testReadListColumnAsMultiValue() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("tags", TypeDescription.createList(TypeDescription.createString()));

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            ListColumnVector tagsCol = (ListColumnVector) batch.cols[1];
            tagsCol.childCount = 3;
            BytesColumnVector tagsChild = (BytesColumnVector) tagsCol.child;

            tagsChild.ensureSize(3, false);
            idCol.vector[0] = 1L;
            tagsCol.offsets[0] = 0;
            tagsCol.lengths[0] = 2;
            tagsChild.setVal(0, "a".getBytes(StandardCharsets.UTF_8));
            tagsChild.setVal(1, "b".getBytes(StandardCharsets.UTF_8));

            idCol.vector[1] = 2L;
            tagsCol.offsets[1] = 2;
            tagsCol.lengths[1] = 1;
            tagsChild.setVal(2, "x".getBytes(StandardCharsets.UTF_8));
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.KEYWORD, metadata.schema().get(1).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            assertEquals(2, page.getBlockCount());

            LongBlock idBlock = (LongBlock) page.getBlock(0);
            assertEquals(1L, idBlock.getLong(0));
            assertEquals(2L, idBlock.getLong(1));

            BytesRefBlock tagsBlock = (BytesRefBlock) page.getBlock(1);
            assertEquals(2, tagsBlock.getValueCount(0));
            assertEquals(new BytesRef("a"), tagsBlock.getBytesRef(0, new BytesRef()));
            assertEquals(new BytesRef("b"), tagsBlock.getBytesRef(1, new BytesRef()));
            assertEquals(1, tagsBlock.getValueCount(1));
            assertEquals(new BytesRef("x"), tagsBlock.getBytesRef(2, new BytesRef()));
        });
    }

    public void testIteratorCloseReleasesResourcesOnPartialRead() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 5;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < 5; i++) {
                idCol.vector[i] = i + 1;
            }
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 2)) {
            assertTrue(iterator.hasNext());
            Page page1 = iterator.next();
            assertEquals(2, page1.getPositionCount());
            page1.releaseBlocks();

            assertTrue(iterator.hasNext());
            Page page2 = iterator.next();
            assertEquals(2, page2.getPositionCount());
            page2.releaseBlocks();

            assertTrue(iterator.hasNext());
            Page page3 = iterator.next();
            assertEquals(1, page3.getPositionCount());
            page3.releaseBlocks();

            assertFalse(iterator.hasNext());
        }
    }

    // --- Pushdown tests ---

    /**
     * {@link OrcPushedExpressions#MAX_STRUCT_FLATTENING_DEPTH} re-declares the reader-side constant
     * to keep the pushdown package free of reader-internal coupling. This regression test asserts
     * the two values agree so a path the flattener emits as UNSUPPORTED cannot end up with a
     * pushdown column-type entry that no ESQL attribute can ever bind to.
     */
    public void testStructFlatteningDepthCapAgreesAcrossReaderAndPushdown() {
        assertEquals(OrcFormatReader.MAX_STRUCT_FLATTENING_DEPTH, OrcPushedExpressions.MAX_STRUCT_FLATTENING_DEPTH);
    }

    public void testWithPushedFilterReturnsNewInstance() {
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        SearchArgument sarg = SearchArgumentFactory.newBuilder().startAnd().equals("id", PredicateLeaf.Type.LONG, 1L).end().build();
        FormatReader withFilter = reader.withPushedFilter(sarg);
        assertNotSame("withPushedFilter must return a new instance", reader, withFilter);
    }

    public void testWithPushedFilterNullReturnsThis() {
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        assertSame("withPushedFilter(null) must return same instance", reader, reader.withPushedFilter(null));
    }

    public void testWithPushedFilterNullClearsExistingFilter() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 5;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < 5; i++) {
                idCol.vector[i] = i + 1;
            }
        });

        SearchArgument sarg = SearchArgumentFactory.newBuilder()
            .startNot()
            .lessThanEquals("id", PredicateLeaf.Type.LONG, 100L)
            .end()
            .build();

        OrcFormatReader filtered = (OrcFormatReader) new OrcFormatReader(blockFactory).withPushedFilter(sarg);
        StorageObject storageObject = createStorageObject(orcData);
        try (CloseableIterator<Page> filteredIter = filtered.read(storageObject, null, 1024)) {
            assertFalse("No rows should match the filter", filteredIter.hasNext());
        }

        FormatReader cleared = filtered.withPushedFilter(null);
        assertNotSame("withPushedFilter(null) must fork when a filter is installed", filtered, cleared);
        assertSame("second null is identity", cleared, cleared.withPushedFilter(null));
        assertEquals(5, countRows((OrcFormatReader) cleared, storageObject, null, 1024));
    }

    public void testWithPushedFilterNullClearsPushedExpressions() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 5;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < 5; i++) {
                idCol.vector[i] = i + 1;
            }
        });

        OrcPushedExpressions pushed = new OrcPushedExpressions(
            List.of(
                new GreaterThan(
                    Source.EMPTY,
                    new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
                    new Literal(Source.EMPTY, 100L, DataType.LONG),
                    null
                )
            )
        );
        OrcFormatReader filtered = (OrcFormatReader) new OrcFormatReader(blockFactory).withPushedFilter(pushed);
        StorageObject storageObject = createStorageObject(orcData);
        try (CloseableIterator<Page> filteredIter = filtered.read(storageObject, null, 1024)) {
            assertFalse("No rows should match the pushed expressions", filteredIter.hasNext());
        }

        FormatReader cleared = filtered.withPushedFilter(null);
        assertNotSame("withPushedFilter(null) must fork when expressions are installed", filtered, cleared);
        assertSame("second null is identity", cleared, cleared.withPushedFilter(null));
        assertEquals(5, countRows((OrcFormatReader) cleared, storageObject, null, 1024));
    }

    public void testReadWithPushedFilterMatchingAll() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 5;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < 5; i++) {
                idCol.vector[i] = i + 1;
            }
        });

        SearchArgument sarg = SearchArgumentFactory.newBuilder().startNot().lessThanEquals("id", PredicateLeaf.Type.LONG, 0L).end().build();

        OrcFormatReader reader = (OrcFormatReader) new OrcFormatReader(blockFactory).withPushedFilter(sarg);
        StorageObject storageObject = createStorageObject(orcData);
        readFirstPage(reader, storageObject, null, page -> assertEquals(5, page.getPositionCount()));
    }

    public void testReadWithPushedFilterMatchingNone() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 5;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < 5; i++) {
                idCol.vector[i] = i + 1;
            }
        });

        SearchArgument sarg = SearchArgumentFactory.newBuilder()
            .startNot()
            .lessThanEquals("id", PredicateLeaf.Type.LONG, 100L)
            .end()
            .build();

        OrcFormatReader reader = (OrcFormatReader) new OrcFormatReader(blockFactory).withPushedFilter(sarg);
        StorageObject storageObject = createStorageObject(orcData);
        try (CloseableIterator<Page> iter = reader.read(storageObject, null, 1024)) {
            assertFalse("No rows should match the filter", iter.hasNext());
        }
    }

    public void testReadWithPushedFilterAndColumnProjection() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString());

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            idCol.vector[0] = 1L;
            nameCol.setVal(0, "Alice".getBytes(StandardCharsets.UTF_8));
            idCol.vector[1] = 2L;
            nameCol.setVal(1, "Bob".getBytes(StandardCharsets.UTF_8));
            idCol.vector[2] = 3L;
            nameCol.setVal(2, "Charlie".getBytes(StandardCharsets.UTF_8));
        });

        SearchArgument sarg = SearchArgumentFactory.newBuilder().startNot().lessThan("id", PredicateLeaf.Type.LONG, 1L).end().build();

        OrcFormatReader reader = (OrcFormatReader) new OrcFormatReader(blockFactory).withPushedFilter(sarg);
        StorageObject storageObject = createStorageObject(orcData);
        readFirstPage(reader, storageObject, List.of("name"), page -> {
            assertEquals(3, page.getPositionCount());
            assertEquals(1, page.getBlockCount());
            BytesRefBlock nameBlock = (BytesRefBlock) page.getBlock(0);
            assertEquals("Alice", nameBlock.getBytesRef(0, new BytesRef()).utf8ToString());
        });
    }

    public void testTimestampTruncatesToMillisPrecision() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("event_time", TypeDescription.createTimestampInstant());

        long epochMillis = Instant.parse("2024-01-15T10:30:00.123Z").toEpochMilli();

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            TimestampColumnVector tsCol = (TimestampColumnVector) batch.cols[0];
            tsCol.time[0] = epochMillis;
            tsCol.nanos[0] = 123_456_789;
            tsCol.time[1] = epochMillis;
            tsCol.nanos[1] = 123_000_000;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            LongBlock tsBlock = (LongBlock) page.getBlock(0);
            assertEquals(epochMillis, tsBlock.getLong(0));
            assertEquals(epochMillis, tsBlock.getLong(1));
        });
    }

    public void testPreEpochTimestamp() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("birth_date", TypeDescription.createTimestampInstant());

        long preEpochMillis = Instant.parse("1953-09-02T00:00:00Z").toEpochMilli();
        long postEpochMillis = Instant.parse("1986-06-26T00:00:00Z").toEpochMilli();

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            TimestampColumnVector tsCol = (TimestampColumnVector) batch.cols[1];

            idCol.vector[0] = 1L;
            tsCol.time[0] = preEpochMillis;
            tsCol.nanos[0] = 0;

            idCol.vector[1] = 2L;
            tsCol.time[1] = postEpochMillis;
            tsCol.nanos[1] = 0;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATETIME, metadata.schema().get(1).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            LongBlock tsBlock = (LongBlock) page.getBlock(1);
            assertTrue("pre-epoch millis should be negative", tsBlock.getLong(0) < 0);
            assertEquals(preEpochMillis, tsBlock.getLong(0));
            assertEquals(postEpochMillis, tsBlock.getLong(1));
        });
    }

    public void testReadListTimestampColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("events", TypeDescription.createList(TypeDescription.createTimestampInstant()));

        long ts1 = Instant.parse("2024-01-15T10:00:00Z").toEpochMilli();
        long ts2 = Instant.parse("2024-01-15T11:00:00Z").toEpochMilli();
        long ts3 = Instant.parse("1965-03-20T08:30:00Z").toEpochMilli();

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            ListColumnVector eventsCol = (ListColumnVector) batch.cols[1];
            TimestampColumnVector eventsChild = (TimestampColumnVector) eventsCol.child;

            eventsChild.ensureSize(3, false);
            idCol.vector[0] = 1L;
            eventsCol.offsets[0] = 0;
            eventsCol.lengths[0] = 2;
            eventsChild.time[0] = ts1;
            eventsChild.nanos[0] = 0;
            eventsChild.time[1] = ts2;
            eventsChild.nanos[1] = 0;

            idCol.vector[1] = 2L;
            eventsCol.offsets[1] = 2;
            eventsCol.lengths[1] = 1;
            eventsChild.time[2] = ts3;
            eventsChild.nanos[2] = 0;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DATETIME, metadata.schema().get(1).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            LongBlock eventsBlock = (LongBlock) page.getBlock(1);
            assertEquals(2, eventsBlock.getValueCount(0));
            assertEquals(ts1, eventsBlock.getLong(0));
            assertEquals(ts2, eventsBlock.getLong(1));
            assertEquals(1, eventsBlock.getValueCount(1));
            assertTrue("pre-epoch list element should be negative", eventsBlock.getLong(2) < 0);
            assertEquals(ts3, eventsBlock.getLong(2));
        });
    }

    public void testBinaryMapsToUnsupported() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("payload", TypeDescription.createBinary());

        byte[] rawBytes = new byte[] { 0x00, 0x01, (byte) 0xFF, (byte) 0xFE, 0x42 };
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((LongColumnVector) batch.cols[0]).vector[0] = 1L;
            ((BytesColumnVector) batch.cols[1]).setVal(0, rawBytes);
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.UNSUPPORTED, metadata.schema().get(1).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(1, page.getPositionCount());
            assertEquals(1L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertTrue(page.getBlock(1).isNull(0));
        });
    }

    public void testReadDecimalColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("price", TypeDescription.createDecimal().withPrecision(10).withScale(2));

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            DecimalColumnVector priceCol = (DecimalColumnVector) batch.cols[1];

            idCol.vector[0] = 1L;
            priceCol.set(0, new HiveDecimalWritable("123.45"));

            idCol.vector[1] = 2L;
            priceCol.set(1, new HiveDecimalWritable("0.01"));

            idCol.vector[2] = 3L;
            priceCol.set(2, new HiveDecimalWritable("99999.99"));
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DOUBLE, metadata.schema().get(1).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(3, page.getPositionCount());
            DoubleBlock priceBlock = (DoubleBlock) page.getBlock(1);
            assertEquals(123.45, priceBlock.getDouble(0), 0.001);
            assertEquals(0.01, priceBlock.getDouble(1), 0.001);
            assertEquals(99999.99, priceBlock.getDouble(2), 0.001);
        });
    }

    public void testReadDecimalColumnWithNulls() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("amount", TypeDescription.createDecimal().withPrecision(10).withScale(2));

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            DecimalColumnVector amountCol = (DecimalColumnVector) batch.cols[0];
            amountCol.set(0, new HiveDecimalWritable("42.50"));
            amountCol.noNulls = false;
            amountCol.isNull[1] = true;
            amountCol.set(2, new HiveDecimalWritable("100.00"));
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(3, page.getPositionCount());
            DoubleBlock block = (DoubleBlock) page.getBlock(0);
            assertEquals(42.50, block.getDouble(0), 0.001);
            assertTrue(block.isNull(1));
            assertEquals(100.00, block.getDouble(2), 0.001);
        });
    }

    public void testReadDecimalHighPrecision() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("value", TypeDescription.createDecimal().withPrecision(38).withScale(10));

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            DecimalColumnVector valCol = (DecimalColumnVector) batch.cols[0];
            valCol.set(0, new HiveDecimalWritable("1234567890.1234567890"));
            valCol.set(1, new HiveDecimalWritable("-9876543210.0000000001"));
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            DoubleBlock block = (DoubleBlock) page.getBlock(0);
            assertEquals(1234567890.1234567890, block.getDouble(0), 0.01);
            assertEquals(-9876543210.0000000001, block.getDouble(1), 0.01);
        });
    }

    public void testReadListDecimalColumn() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("prices", TypeDescription.createList(TypeDescription.createDecimal().withPrecision(10).withScale(2)));

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            ListColumnVector pricesCol = (ListColumnVector) batch.cols[1];
            DecimalColumnVector pricesChild = (DecimalColumnVector) pricesCol.child;

            pricesChild.ensureSize(3, false);
            idCol.vector[0] = 1L;
            pricesCol.offsets[0] = 0;
            pricesCol.lengths[0] = 2;
            pricesChild.set(0, new HiveDecimalWritable("10.50"));
            pricesChild.set(1, new HiveDecimalWritable("20.99"));

            idCol.vector[1] = 2L;
            pricesCol.offsets[1] = 2;
            pricesCol.lengths[1] = 1;
            pricesChild.set(2, new HiveDecimalWritable("99.00"));
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        SourceMetadata metadata = reader.metadata(storageObject);
        assertEquals(DataType.DOUBLE, metadata.schema().get(1).dataType());

        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            DoubleBlock pricesBlock = (DoubleBlock) page.getBlock(1);
            assertEquals(2, pricesBlock.getValueCount(0));
            assertEquals(10.50, pricesBlock.getDouble(0), 0.001);
            assertEquals(20.99, pricesBlock.getDouble(1), 0.001);
            assertEquals(1, pricesBlock.getValueCount(1));
            assertEquals(99.00, pricesBlock.getDouble(2), 0.001);
        });
    }

    // --- Range-aware (stripe-level split) tests ---

    public void testDiscoverSplitRanges_singleStripe() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            idCol.vector[0] = 1L;
            idCol.vector[1] = 2L;
            idCol.vector[2] = 3L;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertEquals("Single-stripe file should return one range with stats", 1, ranges.size());
        SplitRange range = ranges.getFirst();
        assertTrue("Range offset must be non-negative", range.offset() >= 0);
        assertTrue("Range length must be positive", range.length() > 0);
        assertNotNull("Statistics should be present", range.statistics());
        assertEquals(3L, range.statistics().get("_stats.row_count"));
        assertEquals(0L, range.statistics().get("_stats.columns.id.null_count"));
        assertEquals("primitive leaf value_count equals rowCount", 3L, range.statistics().get("_stats.columns.id.value_count"));
        assertNotNull("Column min should be present", range.statistics().get("_stats.columns.id.min"));
        assertNotNull("Column max should be present", range.statistics().get("_stats.columns.id.max"));
    }

    public void testDiscoverSplitRanges_emptyFile() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> batch.size = 0);

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Empty file (no stripes) should return empty ranges", ranges.isEmpty());
    }

    public void testTailWeightDoesNotDependOnSerializedBufferPosition() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((LongColumnVector) batch.cols[0]).vector[0] = 1;
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        reader.discoverSplitRanges(storageObject);
        FooterByteCache.Key key = FooterByteCache.Key.keyFor(storageObject, storageObject.length());
        OrcTail tail = reader.parsedTailForTests(key);
        ByteBuffer serializedTail = tail.getSerializedTail();
        assertTrue(serializedTail.hasRemaining());
        long weight = OrcFormatReader.estimateTailWeightBytes(tail);

        serializedTail.position(serializedTail.limit());

        assertEquals(weight, OrcFormatReader.estimateTailWeightBytes(tail));
    }

    public void testDiscoverSplitRanges_multiStripeFile() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString());

        byte[] orcData = createMultiStripeOrcFile(schema, 3, batchIndex -> {
            VectorizedRowBatch batch = schema.createRowBatch();
            batch.size = 100;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            for (int i = 0; i < 100; i++) {
                idCol.vector[i] = batchIndex * 100L + i;
                nameCol.setVal(i, ("name_" + (batchIndex * 100 + i)).getBytes(StandardCharsets.UTF_8));
            }
            return batch;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);

        assertTrue("Multi-stripe file should return non-empty ranges", ranges.size() >= 2);
        for (SplitRange range : ranges) {
            assertTrue("Offset should be non-negative", range.offset() >= 0);
            assertTrue("Length should be positive", range.length() > 0);
            assertNotNull("Per-stripe statistics should be present", range.statistics());
            assertTrue("Statistics should contain row count", range.statistics().containsKey("_stats.row_count"));
            assertEquals("Each stripe should have 100 rows", 100L, range.statistics().get("_stats.row_count"));
            assertTrue("Statistics should contain size bytes", range.statistics().containsKey("_stats.size_bytes"));
            assertTrue("Statistics should contain per-column stats", range.statistics().containsKey("_stats.columns.id.null_count"));
        }
        for (int i = 1; i < ranges.size(); i++) {
            assertTrue("Ranges should be in ascending offset order", ranges.get(i).offset() > ranges.get(i - 1).offset());
        }
    }

    public void testReadRange_readsOnlyAssignedStripes() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("value", TypeDescription.createInt());

        int rowsPerStripe = 100;
        int stripeCount = 3;
        byte[] orcData = createMultiStripeOrcFile(schema, stripeCount, batchIndex -> {
            VectorizedRowBatch batch = schema.createRowBatch();
            batch.size = rowsPerStripe;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            LongColumnVector valueCol = (LongColumnVector) batch.cols[1];
            for (int i = 0; i < rowsPerStripe; i++) {
                idCol.vector[i] = batchIndex * rowsPerStripe + i;
                valueCol.vector[i] = batchIndex;
            }
            return batch;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Should have multiple stripes", ranges.size() >= 2);

        // First stripe: all values should be 0
        int firstStripeRows = countRangeRows(reader, storageObject, ranges.get(0), page -> {
            IntBlock valueBlock = (IntBlock) page.getBlock(1);
            for (int i = 0; i < page.getPositionCount(); i++) {
                assertEquals("All rows in first stripe should have value=0", 0, valueBlock.getInt(i));
            }
        });
        assertEquals("First stripe should contain exactly " + rowsPerStripe + " rows", rowsPerStripe, firstStripeRows);

        // Second stripe: all values should be 1
        if (ranges.size() >= 3) {
            forEachRangePage(reader, storageObject, ranges.get(1), page -> {
                IntBlock valueBlock = (IntBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    assertEquals("All rows in second stripe should have value=1", 1, valueBlock.getInt(i));
                }
            });
        }

        // Sum of all range reads should equal total rows
        int fullTotal = 0;
        for (SplitRange range : ranges) {
            fullTotal += countRangeRows(reader, storageObject, range);
        }
        assertEquals("Sum of all range reads should equal total rows", rowsPerStripe * stripeCount, fullTotal);
    }

    public void testReadRange_withProjection() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("name", TypeDescription.createString())
            .addField("score", TypeDescription.createDouble());

        byte[] orcData = createMultiStripeOrcFile(schema, 2, batchIndex -> {
            VectorizedRowBatch batch = schema.createRowBatch();
            batch.size = 100;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            BytesColumnVector nameCol = (BytesColumnVector) batch.cols[1];
            DoubleColumnVector scoreCol = (DoubleColumnVector) batch.cols[2];
            for (int i = 0; i < 100; i++) {
                idCol.vector[i] = batchIndex * 100L + i;
                nameCol.setVal(i, ("n" + i).getBytes(StandardCharsets.UTF_8));
                scoreCol.vector[i] = batchIndex * 100.0 + i;
            }
            return batch;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);

        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Should have multiple stripes", ranges.size() >= 2);

        readFirstRangePage(reader, storageObject, ranges.get(0), List.of("name", "score"), page -> {
            assertEquals("Projected to 2 columns", 2, page.getBlockCount());
            assertEquals("First stripe should have 100 rows", 100, page.getPositionCount());
            BytesRefBlock nameBlock = (BytesRefBlock) page.getBlock(0);
            assertEquals(new BytesRef("n0"), nameBlock.getBytesRef(0, new BytesRef()));
            DoubleBlock scoreBlock = (DoubleBlock) page.getBlock(1);
            assertEquals(0.0, scoreBlock.getDouble(0), 0.001);
        });
    }

    public void testReadRange_withPredicate() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());

        byte[] orcData = createMultiStripeOrcFile(schema, 3, batchIndex -> {
            VectorizedRowBatch batch = schema.createRowBatch();
            batch.size = 100;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < 100; i++) {
                idCol.vector[i] = batchIndex * 1000L + i;
            }
            return batch;
        });

        StorageObject storageObject = createStorageObject(orcData);

        SearchArgument sarg = SearchArgumentFactory.newBuilder()
            .startNot()
            .lessThanEquals("id", PredicateLeaf.Type.LONG, 999999L)
            .end()
            .build();
        OrcFormatReader reader = (OrcFormatReader) new OrcFormatReader(blockFactory).withPushedFilter(sarg);

        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Should have multiple stripes", ranges.size() >= 2);

        assertEquals("Filter should exclude all rows in this stripe", 0, countRangeRows(reader, storageObject, ranges.get(0)));
    }

    /**
     * {@code _rowPosition} must be the absolute, file-global row number — split-invariant — both
     * on a full-file read and when the read is restricted to a later stripe via {@code readRange}.
     * This is the substrate {@code _id} is composed from; a stripe-relative regression here would
     * silently re-key every row whenever the split layout changes. Each row's {@code id} column is
     * written equal to its absolute row number, so the assertion is {@code rowPosition == id}.
     */
    public void testRowPositionIsFileGlobalAcrossStripes() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        int rowsPerStripe = 100;
        int stripeCount = 3;
        byte[] orcData = createMultiStripeOrcFile(schema, stripeCount, batchIndex -> {
            VectorizedRowBatch batch = schema.createRowBatch();
            batch.size = rowsPerStripe;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < rowsPerStripe; i++) {
                idCol.vector[i] = batchIndex * (long) rowsPerStripe + i;
            }
            return batch;
        });

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<String> projection = List.of("id", ColumnExtractor.ROW_POSITION_COLUMN);

        // Full-file read with a batch size that does not align with stripe boundaries.
        int totalRows = 0;
        try (CloseableIterator<Page> iter = reader.read(storageObject, projection, 64)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                LongBlock idBlock = (LongBlock) page.getBlock(0);
                LongBlock rowPosBlock = (LongBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    assertEquals("_rowPosition must equal the absolute row number", idBlock.getLong(i), rowPosBlock.getLong(i));
                }
                totalRows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        assertEquals(rowsPerStripe * stripeCount, totalRows);

        // Stripe-ranged read of a non-first stripe: positions stay file-global, not range-relative.
        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("Should have multiple stripes", ranges.size() >= 2);
        SplitRange secondStripe = ranges.get(1);
        try (
            CloseableIterator<Page> iter = reader.readRange(
                storageObject,
                new RangeReadContext(projection, 64, secondStripe.offset(), secondStripe.offset() + secondStripe.length(), List.of(), null)
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                LongBlock idBlock = (LongBlock) page.getBlock(0);
                LongBlock rowPosBlock = (LongBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    assertEquals(
                        "_rowPosition on a ranged read must stay file-global, not range-relative",
                        idBlock.getLong(i),
                        rowPosBlock.getLong(i)
                    );
                    assertTrue("second stripe rows start at " + rowsPerStripe, rowPosBlock.getLong(i) >= rowsPerStripe);
                }
                page.releaseBlocks();
            }
        }
    }

    // --- Read template helpers ---

    private void readFirstPage(
        OrcFormatReader reader,
        StorageObject object,
        List<String> projection,
        CheckedConsumer<Page, Exception> check
    ) throws Exception {
        try (CloseableIterator<Page> iter = reader.read(object, projection, 1024)) {
            assertTrue(iter.hasNext());
            check.accept(iter.next());
        }
    }

    private int countRows(OrcFormatReader reader, StorageObject object, List<String> projection, int batchSize) throws Exception {
        int total = 0;
        try (CloseableIterator<Page> iter = reader.read(object, projection, batchSize)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                total += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return total;
    }

    private void readFirstRangePage(
        OrcFormatReader reader,
        StorageObject object,
        SplitRange range,
        List<String> projection,
        CheckedConsumer<Page, Exception> check
    ) throws Exception {
        try (
            CloseableIterator<Page> iter = reader.readRange(
                object,
                new RangeReadContext(projection, 1024, range.offset(), range.offset() + range.length(), List.of(), null)
            )
        ) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            check.accept(page);
            page.releaseBlocks();
        }
    }

    private void forEachRangePage(OrcFormatReader reader, StorageObject object, SplitRange range, CheckedConsumer<Page, Exception> check)
        throws Exception {
        try (
            CloseableIterator<Page> iter = reader.readRange(
                object,
                new RangeReadContext(null, 1024, range.offset(), range.offset() + range.length(), List.of(), null)
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                check.accept(page);
                page.releaseBlocks();
            }
        }
    }

    private int countRangeRows(OrcFormatReader reader, StorageObject object, SplitRange range) throws Exception {
        return countRangeRows(reader, object, range, page -> {});
    }

    private int countRangeRows(OrcFormatReader reader, StorageObject object, SplitRange range, CheckedConsumer<Page, Exception> check)
        throws Exception {
        int total = 0;
        try (
            CloseableIterator<Page> iter = reader.readRange(
                object,
                new RangeReadContext(null, 1024, range.offset(), range.offset() + range.length(), List.of(), null)
            )
        ) {
            while (iter.hasNext()) {
                Page page = iter.next();
                check.accept(page);
                total += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return total;
    }

    public void testCorruptOrcFileDoesNotProduceElasticsearchException() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 10;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            for (int i = 0; i < 10; i++) {
                idCol.vector[i] = i;
            }
        });

        int corruptStart = 3;
        int corruptEnd = orcData.length / 2;
        java.util.Arrays.fill(orcData, corruptStart, corruptEnd, (byte) 0xFF);

        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        Exception ex = expectThrows(Exception.class, () -> {
            try (CloseableIterator<Page> iterator = reader.read(storageObject, null, 100)) {
                while (iterator.hasNext()) {
                    iterator.next().releaseBlocks();
                }
            }
        });
        assertFalse(
            "Corrupt ORC data should not produce ElasticsearchException (HTTP 500), got: " + ex.getClass().getName(),
            ex instanceof org.elasticsearch.ElasticsearchException
        );
    }

    // --- ORC file creation helpers ---

    @FunctionalInterface
    private interface StripeBatchProducer {
        VectorizedRowBatch produce(int stripeIndex) throws IOException;
    }

    @FunctionalInterface
    private interface BatchPopulator {
        void populate(VectorizedRowBatch batch);
    }

    // ===== Declared-type coercion (Hive/Trino-style read-time coercion, unified across formats) =====

    public void testStringToDatetimeCoercesViaSharedScalar() throws Exception {
        // A declared `date` on a STRING ORC column is coerced string->datetime at read time through the SAME
        // DeclaredTypeCoercions.parseDatetimeMillis the text and parquet readers use — assert the decoded value equals
        // that shared scalar directly, proving the coercion is one registry across all formats (not a parallel impl),
        // and equals the ACCESS_LOG epoch the CSV/NDJSON/Parquet tests pin (cross-format equivalence).
        TypeDescription schema = TypeDescription.createStruct().addField("ts", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "10/Oct/2000:13:55:36 -0700".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = (OrcFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "dd/MMM/yyyy:HH:mm:ss Z"));
        List<DatasetField> plannerSchema = List.of(datasetColumn("ts", DataType.DATETIME, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals(1, page.getPositionCount());
            long shared = DeclaredTypeCoercions.parseDatetimeMillis(
                "10/Oct/2000:13:55:36 -0700",
                DateFormatter.forPattern("dd/MMM/yyyy:HH:mm:ss Z")
            );
            assertEquals(shared, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(971211336000L, ((LongBlock) page.getBlock(0)).getLong(0));
            page.releaseBlocks();
        }
    }

    public void testLongToDatetimeReinterpretNotDayScaled() throws Exception {
        // A declared `datetime` on a BIGINT (int64) column reinterprets the raw epoch MILLIS (x1) — it must NOT be
        // day-scaled like a native ORC DATE (days x 86_400_000). Value 1 => epoch milli 1, not 86_400_000.
        TypeDescription schema = TypeDescription.createStruct().addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            idCol.vector[0] = 1L;
            idCol.vector[1] = 2L;
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("id");
        List<DatasetField> plannerSchema = List.of(datasetColumn("id", DataType.DATETIME, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("id"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            assertEquals(1L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(2L, ((LongBlock) page.getBlock(0)).getLong(1));
            page.releaseBlocks();
        }
    }

    public void testLongDeclaredDatetimeHonorsEpochSecondFormat() throws Exception {
        // An ORC int64 column declared `datetime` defuses off the fused epoch-millis reinterpret when it carries a
        // declared `format`: with epoch_second the value 1704067200 reads as epoch SECONDS (1704067200000 millis, routed
        // through castBlock); with NO format the same value takes the fused reinterpret as epoch MILLIS. Pins the
        // ORC-local routing driven by fusedInDecode(LONG, DATETIME, hasDeclaredFormat) — the ORC twin of the parquet pin.
        long token = 1704067200L; // 2024-01-01T00:00:00Z, in seconds
        TypeDescription schema = TypeDescription.createStruct().addField("ts", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((LongColumnVector) batch.cols[0]).vector[0] = token;
        });
        StorageObject storageObject = createStorageObject(orcData);
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));

        OrcFormatReader withFormat = (OrcFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        try (
            CloseableIterator<Page> it = withFormat.readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, orcData.length, asDatetime, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals("epoch_second format must parse the int64 as seconds", 1704067200000L, ((LongBlock) page.getBlock(0)).getLong(0));
            page.releaseBlocks();
        }
        try (
            CloseableIterator<Page> it = declaredReader("ts").readRange(
                storageObject,
                new RangeReadContext(List.of("ts"), 10, 0, orcData.length, asDatetime, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals("no format must take the fused epoch-millis reinterpret", token, ((LongBlock) page.getBlock(0)).getLong(0));
            page.releaseBlocks();
        }
    }

    /**
     * An ORC int64 column declared {@code date_nanos} reads a bare number as epoch MILLIS widened to nanos — the same
     * unit as under {@code datetime} — and, with {@code format: epoch_second}, as epoch seconds. Both name the same
     * instant here. A bare nanosecond count is out of range as millis and fails the strict read.
     */
    public void testLongDeclaredDateNanosReadsMillisOrDeclaredSeconds() throws Exception {
        long expectedNanos = 1_719_828_000_000_000_000L; // 2024-07-01T10:00:00Z
        List<DatasetField> asDateNanos = List.of(datasetColumn("ts", DataType.DATE_NANOS, false));
        TypeDescription schema = TypeDescription.createStruct().addField("ts", TypeDescription.createLong());
        record Cell(long raw, Map<String, String> formats) {}
        for (Cell cell : List.of(new Cell(1_719_828_000_000L, Map.of()), new Cell(1_719_828_000L, Map.of("ts", "epoch_second")))) {
            byte[] orcData = createOrcFile(schema, batch -> {
                batch.size = 1;
                ((LongColumnVector) batch.cols[0]).vector[0] = cell.raw();
            });
            OrcFormatReader reader = (OrcFormatReader) declaredReader("ts").withDeclaredDateFormats(cell.formats());
            try (
                CloseableIterator<Page> it = reader.readRange(
                    createStorageObject(orcData),
                    new RangeReadContext(List.of("ts"), 10, 0, orcData.length, asDateNanos, ErrorPolicy.STRICT)
                )
            ) {
                Page page = it.next();
                assertEquals("formats " + cell.formats(), expectedNanos, ((LongBlock) page.getBlock(0)).getLong(0));
                page.releaseBlocks();
            }
        }

        byte[] nanosCount = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector col = (LongColumnVector) batch.cols[0];
            col.vector[0] = expectedNanos;
            col.vector[1] = 1_719_828_000_000L;
        });
        // null_field: the nanosecond count nulls with a Warning naming the column; the millis row survives.
        try (
            CloseableIterator<Page> it = declaredReader("ts").readRange(
                createStorageObject(nanosCount),
                new RangeReadContext(List.of("ts"), 10, 0, nanosCount.length, asDateNanos, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertTrue("a nanosecond count is out of range as epoch millis", longs.isNull(0));
            assertEquals(expectedNanos, longs.getLong(longs.getFirstValueIndex(1)));
            page.releaseBlocks();
        }
        List<String> warnings = drainWarnings();
        assertThat(warnings.toString(), allOf(containsString("[ts]"), containsString("date_nanos"), containsString("2262")));

        Exception failure = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = declaredReader("ts").readRange(
                    createStorageObject(nanosCount),
                    new RangeReadContext(List.of("ts"), 10, 0, nanosCount.length, asDateNanos, ErrorPolicy.STRICT)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(failure.getMessage(), allOf(containsString("[ts]"), containsString("2262")));
    }

    public void testLongDeclaredEpochSecondOverflowHonorsErrorPolicy() throws Exception {
        // The epoch-scaling overflow leg of the unit rule: an int64 declared `date` WITH `format: epoch_second` scales
        // the raw seconds to millis (x1000). A value too large to scale (Long.MAX_VALUE seconds) must FAIL PER CELL and
        // route through the reader's error policy — never a bare ArithmeticException escaping castBlock, never a whole-
        // read abort that also drops the good rows.
        long good = 1704067200L; // 2024-01-01T00:00:00Z in seconds -> 1704067200000 millis
        long overflow = Long.MAX_VALUE; // as epoch-seconds this cannot scale to millis
        TypeDescription schema = TypeDescription.createStruct().addField("ts", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector col = (LongColumnVector) batch.cols[0];
            col.vector[0] = good;
            col.vector[1] = overflow;
            col.vector[2] = good;
        });
        List<DatasetField> asDatetime = List.of(datasetColumn("ts", DataType.DATETIME, false));

        // null_field: the overflow cell nulls, both good rows survive, one Warning per bad cell.
        OrcFormatReader nullFieldReader = (OrcFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        try (
            CloseableIterator<Page> it = nullFieldReader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("ts"), 10, 0, orcData.length, asDatetime, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            assertEquals(3, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(1704067200000L, longs.getLong(longs.getFirstValueIndex(0)));
            assertTrue("the overflowing epoch-second cell reads as null under null_field", longs.isNull(1));
            assertEquals(1704067200000L, longs.getLong(longs.getFirstValueIndex(2)));
            page.releaseBlocks();
        }
        List<String> nullFieldWarnings = drainWarnings();
        assertFalse("the nulled overflow cell must emit a Warning under null_field", nullFieldWarnings.isEmpty());
        assertTrue("Warning should name the column, got: " + nullFieldWarnings, nullFieldWarnings.toString().contains("[ts]"));

        // skip_row: the overflowing row is dropped entirely; only the 2 good rows survive.
        OrcFormatReader skipRowReader = (OrcFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        try (
            CloseableIterator<Page> it = skipRowReader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("ts"), 10, 0, orcData.length, asDatetime, ErrorPolicy.LENIENT)
            )
        ) {
            Page page = it.next();
            assertEquals("skip_row drops the overflowing row", 2, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(1704067200000L, longs.getLong(longs.getFirstValueIndex(0)));
            assertEquals(1704067200000L, longs.getLong(longs.getFirstValueIndex(1)));
            page.releaseBlocks();
        }
        drainWarnings();

        // fail_fast: the same overflow aborts the read with a sensible per-cell error — not a bare ArithmeticException.
        OrcFormatReader strict = (OrcFormatReader) declaredReader("ts").withDeclaredDateFormats(Map.of("ts", "epoch_second"));
        Exception failure = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = strict.readRange(
                    createStorageObject(orcData),
                    new RangeReadContext(List.of("ts"), 10, 0, orcData.length, asDatetime, ErrorPolicy.STRICT)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertFalse(
            "fail_fast overflow must fail with a sensible message, not a bare ArithmeticException",
            failure instanceof ArithmeticException
        );
        assertTrue("fail_fast must not leak coercion warnings", drainWarnings().isEmpty());
    }

    /**
     * Real-data validation against a genuine ClickBench ORC file, whose {@code EventTime} is a bare int64 of Unix
     * seconds — the exact epoch-scaling shape the unit rule targets. Declared {@code {date, format: epoch_second}}, the
     * column must decode seconds to millis and its MIN/MAX/COUNT must match ground truth computed independently with
     * pyarrow. Skipped unless {@code -Dtests.clickbench.real.orc=<path>} points at a real {@code hits_*.orc}, so CI does
     * not carry the bytes. ORC cannot ride {@code FromDatasetIT}'s flat classpath (a commons-lang3 JarHell collision),
     * so this validates the reader's decode arm directly rather than the full query path. Values pinned from
     * {@code orc/zstd/1-stripe-per-file/hits_140.orc}.
     */
    public void testRealClickBenchOrcEventTimeEpochSecond() throws Exception {
        String realPath = System.getProperty("tests.clickbench.real.orc");
        assumeTrue("set -Dtests.clickbench.real.orc to a real hits_*.orc", realPath != null);
        byte[] orcData = Files.readAllBytes(org.elasticsearch.core.PathUtils.get(realPath));

        long expectedCount = 344064L;
        long expectedMinMillis = 1372968000000L; // 2013-07-04T20:00:00Z
        long expectedMaxMillis = 1374436797000L; // 2013-07-21T19:59:57Z

        OrcFormatReader reader = (OrcFormatReader) declaredReader("EventTime").withDeclaredDateFormats(Map.of("EventTime", "epoch_second"));
        List<DatasetField> asDatetime = List.of(datasetColumn("EventTime", DataType.DATETIME, false));
        long count = 0;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("EventTime"), 8192, 0, orcData.length, asDatetime, ErrorPolicy.STRICT)
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                LongBlock block = (LongBlock) page.getBlock(0);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    assertFalse("real EventTime holds no nulls", block.isNull(p));
                    long v = block.getLong(block.getFirstValueIndex(p));
                    count++;
                    min = Math.min(min, v);
                    max = Math.max(max, v);
                }
                page.releaseBlocks();
            }
        }
        assertEquals("row count", expectedCount, count);
        assertEquals("MIN(EventTime) decoded to epoch millis", expectedMinMillis, min);
        assertEquals("MAX(EventTime) decoded to epoch millis", expectedMaxMillis, max);
    }

    public void testInt32ToLongCoerces() throws Exception {
        // An INT32 ORC column read as `long` widens losslessly — a pure widening the inferred path takes with no declared
        // signal (plain reader), so this pins the widening-compatible branch of the null-fill gate, not the declared escape.
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createInt());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector nCol = (LongColumnVector) batch.cols[0];
            nCol.vector[0] = 7L;
            nCol.vector[1] = 42L;
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            assertEquals(7L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(42L, ((LongBlock) page.getBlock(0)).getLong(1));
            page.releaseBlocks();
        }
    }

    public void testBigintInferredIntegerNullFillsWholeColumn() throws Exception {
        // The ORC analog of parquet's parquetFfwAllRows / testInt64InferredIntegerNullFillsWholeColumn: an INFERRED
        // INTEGER target over a BIGINT (int64) column must null-fill the whole column, never narrow. A plain (non-declared)
        // reader here pins the inferred branch of the null-fill gate — DeclaredTypeCoercions.supports(LONG, INTEGER) is
        // true, so dropping the declaredTypeColumns guard in validatePlannerTypesAgainstFile would downcast and this fails.
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector nCol = (LongColumnVector) batch.cols[0];
            nCol.vector[0] = 7L;
            nCol.vector[1] = 42L;
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory); // PLAIN reader: no declaredTypeColumns => inferred
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.INTEGER, false));
        List<String> warnings = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT, warnings::add)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            assertTrue("inferred int64->integer must null-fill the whole column, never downcast", page.getBlock(0).isNull(0));
            assertTrue(page.getBlock(0).isNull(1));
            page.releaseBlocks();
        }
        assertFalse("inferred incompatibility must emit a structured warning", warnings.isEmpty());
        assertTrue(
            "warning must name the incompatibility, got: " + warnings,
            warnings.toString().contains("column [n]: [long] in the file, [integer] in the query")
        );
        assertTrue("the supplied sink must replace ambient response headers", drainWarnings().isEmpty());
    }

    public void testLongToDoubleCoerces() throws Exception {
        // A declared `double` on a BIGINT column coerces like bulk ingest of a long into a double field: the user
        // declared it double, so the reader converts at decode time (values beyond 2^53 round exactly like ingest).
        TypeDescription schema = TypeDescription.createStruct().addField("v", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            LongColumnVector vCol = (LongColumnVector) batch.cols[0];
            vCol.vector[0] = 1L;
            vCol.vector[1] = -42L;
            vCol.vector[2] = 9007199254740993L;
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        List<DatasetField> plannerSchema = List.of(datasetColumn("v", DataType.DOUBLE, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("v"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
            )
        ) {
            Page page = it.next();
            assertEquals(3, page.getPositionCount());
            DoubleBlock doubles = (DoubleBlock) page.getBlock(0);
            assertEquals(1.0, doubles.getDouble(0), 0.0);
            assertEquals(-42.0, doubles.getDouble(1), 0.0);
            assertEquals(9007199254740992.0, doubles.getDouble(2), 0.0);
            page.releaseBlocks();
        }
    }

    public void testStringToLongDoubleBooleanIpCoerces() throws Exception {
        // Columnar string columns coerce into any declared type exactly like the text readers parse them — the
        // mapper-ingest coercion set (string->long/double/boolean/ip), applied at decode via the shared castBlock.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("s_long", TypeDescription.createString())
            .addField("s_double", TypeDescription.createString())
            .addField("s_bool", TypeDescription.createString())
            .addField("s_ip", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "42".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[1]).setVal(0, "2.5".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[2]).setVal(0, "true".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[3]).setVal(0, "10.20.30.40".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("s_long", "s_double", "s_bool", "s_ip");
        List<DatasetField> plannerSchema = List.of(
            datasetColumn("s_long", DataType.LONG, false),
            datasetColumn("s_double", DataType.DOUBLE, false),
            datasetColumn("s_bool", DataType.BOOLEAN, false),
            datasetColumn("s_ip", DataType.IP, false)
        );
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(
                    List.of("s_long", "s_double", "s_bool", "s_ip"),
                    10,
                    0,
                    orcData.length,
                    plannerSchema,
                    ErrorPolicy.STRICT
                )
            )
        ) {
            Page page = it.next();
            assertEquals(1, page.getPositionCount());
            assertEquals(42L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(2.5, ((DoubleBlock) page.getBlock(1)).getDouble(0), 0.0);
            assertTrue(((BooleanBlock) page.getBlock(2)).getBoolean(0));
            assertEquals(StringUtils.parseIP("10.20.30.40"), ((BytesRefBlock) page.getBlock(3)).getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testBigintDeclaredIpRemainsUncoercible() throws Exception {
        // Only Parquet permits declared LONG -> IP; ORC bigint -> ip remains rejected.
        TypeDescription schema = TypeDescription.createStruct().addField("ip", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((LongColumnVector) batch.cols[0]).vector[0] = 167_772_161L;
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("ip");
        List<DatasetField> plannerSchema = List.of(datasetColumn("ip", DataType.IP, false));
        Exception e = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = reader.readRange(
                    storageObject,
                    new RangeReadContext(List.of("ip"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(e.getMessage(), containsString("column [ip] in [] is [long] in the file and cannot be read as its declared type [ip]"));
    }

    public void testDefaultErrorPolicyIsStrict() {
        // Guard the columnar default: it must be STRICT (fail_fast) — the base FormatReader default, identical to the
        // text readers (CSV/NDJSON) and Parquet. A per-value coercion failure fails the read unless a query opts into
        // error_mode: null_field. This pins the cross-format consistency and fails if a permissive default is ever
        // re-introduced for this reader.
        assertEquals(ErrorPolicy.STRICT, new OrcFormatReader(blockFactory).defaultErrorPolicy());
    }

    /**
     * The behavioural half of {@link FormatReader#dropsRowsUnderPushedFilter()}: with a SearchArgument actually
     * pushed in, a {@code skip_row} coercion failure must still drop the whole row.
     * <p>
     * This is the assertion that carries weight, and it is the mirror image of Parquet's
     * {@code testSkipRowDoesNotDropUnderPushedFilterHencePushdownIsWithheld}. Parquet answers {@code false}, which
     * is the safe answer — the planner then withholds the filter and nothing downstream depends on the reader. ORC
     * answers {@code true}, which is what *permits* {@code PushFiltersToSource} to hand it a filter for a
     * {@code skip_row} read, so the row-drop under that filter has to be demonstrated rather than assumed. ORC can
     * make that promise because it has one decode path — {@code convertToPage} always runs
     * {@code ColumnarRowDropHelper#filterBlocks} — and because it never calls {@code OrcFile.ReaderOptions#setRowFilter},
     * so a SearchArgument prunes whole stripes and row-index ranges but never individual rows inside a batch,
     * leaving batch coordinates intact.
     * <p>
     * The predicate matches every row, so the emitted count is entirely about the row-drop.
     */
    public void testDropsRowsUnderPushedFilter() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("n", TypeDescription.createString())
            .addField("id", TypeDescription.createLong());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "41".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "oops".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(2, "43".getBytes(StandardCharsets.UTF_8));
            LongColumnVector idCol = (LongColumnVector) batch.cols[1];
            idCol.vector[0] = 1L;
            idCol.vector[1] = 2L;
            idCol.vector[2] = 3L;
        });

        SearchArgument sarg = SearchArgumentFactory.newBuilder().startNot().lessThanEquals("id", PredicateLeaf.Type.LONG, 0L).end().build();
        OrcFormatReader reader = (OrcFormatReader) declaredReader("n").withPushedFilter(sarg);
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false), datasetColumn("id", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("n", "id"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.LENIENT)
            )
        ) {
            Page page = it.next();
            assertEquals("skip_row must still drop the bad row with a filter pushed in", 2, page.getPositionCount());
            LongBlock ns = (LongBlock) page.getBlock(0);
            assertEquals(41L, ns.getLong(ns.getFirstValueIndex(0)));
            assertEquals(43L, ns.getLong(ns.getFirstValueIndex(1)));
            // The id column drops in lockstep: row 2 is gone from every column, not just the failing one.
            LongBlock ids = (LongBlock) page.getBlock(1);
            assertEquals(1L, ids.getLong(ids.getFirstValueIndex(0)));
            assertEquals(3L, ids.getLong(ids.getFirstValueIndex(1)));
            page.releaseBlocks();
        }
        drainWarnings();

        // ...which is why the reader may opt into the capability the SPI withholds by default. Pinned so a future
        // row-level ORC predicate path cannot keep the now-stale "true" and start null-filling instead of dropping.
        assertTrue(new OrcFormatReader(blockFactory).dropsRowsUnderPushedFilter());
    }

    public void testCoercionUnparseableValueEmitsWarningAndNull() throws Exception {
        // Per-cell leniency under an explicit null_field (PERMISSIVE) error policy: a token the declared type
        // cannot coerce nulls THAT cell and records structured warnings; the surrounding cells still decode.
        // (The default policy is STRICT — see testDefaultErrorPolicyIsStrict — so leniency is opt-in.)
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "41".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "oops".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(2, "43".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("n");
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false));
        List<String> warnings = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.PERMISSIVE, warnings::add)
            )
        ) {
            Page page = it.next();
            assertEquals(3, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(41L, longs.getLong(longs.getFirstValueIndex(0)));
            assertTrue("the unparseable cell reads as null", longs.isNull(1));
            assertEquals(43L, longs.getLong(longs.getFirstValueIndex(2)));
            page.releaseBlocks();
        }
        assertTrue("the supplied sink must replace ambient response headers", drainWarnings().isEmpty());
        // 1 summary + 1 detail
        assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
        assertTrue("Summary should mention coercion, got: " + warnings.get(0), warnings.get(0).contains("cannot be read as"));
        assertTrue("Detail should name the column, got: " + warnings.get(1), warnings.get(1).contains("[n]"));
        assertTrue("Detail should name the declared type, got: " + warnings.get(1), warnings.get(1).contains("[long]"));
    }

    public void testCoercionUnparseableValueFailFastFailsRead() throws Exception {
        // error_mode: fail_fast makes a coercion failure abort the read — the same outcome the
        // text readers produce for the same declared coercion on the same bad token.
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "41".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "oops".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("n");
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
            )
        ) {
            // Reusing the :: cast engine, an unparseable numeric token throws InvalidArgumentException
            // (a QlClientException -> HTTP 400) under fail_fast, not a raw IllegalArgumentException.
            expectThrows(InvalidArgumentException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
        }
        assertTrue("fail_fast must not emit coercion warnings", drainWarnings().isEmpty());
    }

    public void testSkipRowDropsBadRow() throws Exception {
        // error_mode: skip_row on a columnar ORC batch must DROP the entire row when a declared-type
        // coercion fails — not null-fill the bad cell. Three rows: good/bad/good → 2 survivor rows.
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "41".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "oops".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(2, "43".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("n");
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.LENIENT)
            )
        ) {
            Page page = it.next();
            assertEquals("bad row must be dropped under skip_row", 2, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(41L, longs.getLong(longs.getFirstValueIndex(0)));
            assertEquals(43L, longs.getLong(longs.getFirstValueIndex(1)));
            page.releaseBlocks();
        }
        // The response headers must describe a row drop, not a null-fill: the summary and the per-cell detail have
        // to agree with each other AND with what the page actually shows, or the user reads "returning null" next
        // to a row that is gone. Pinned in both readers (ParquetFormatReaderTests.testSkipRowDropsBadRow).
        List<String> warnings = drainWarnings();
        assertThat(warnings, hasItem(containsString("skipping their rows")));
        assertThat(warnings, hasItem(allOf(containsString("column [n]"), containsString("cannot read ["))));
        assertThat("no null-fill wording under skip_row", warnings, everyItem(not(containsString("returning null"))));
    }

    public void testSkipRowMultiColumnSingleBadRowDropsAllColumns() throws Exception {
        // A coercion failure in one column drops the entire row from ALL column blocks, not just the
        // failing column. Three rows across two columns: the middle row fails on "n" — both "n" and
        // "tag" for that row must be absent from the output.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("n", TypeDescription.createString())
            .addField("tag", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "1".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "bad".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(2, "3".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[1]).setVal(0, "a".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[1]).setVal(1, "b".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[1]).setVal(2, "c".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("n");
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false), datasetColumn("tag", DataType.KEYWORD, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("n", "tag"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.LENIENT)
            )
        ) {
            Page page = it.next();
            assertEquals("bad row drops all columns", 2, page.getPositionCount());
            LongBlock ns = (LongBlock) page.getBlock(0);
            assertEquals(1L, ns.getLong(ns.getFirstValueIndex(0)));
            assertEquals(3L, ns.getLong(ns.getFirstValueIndex(1)));
            BytesRefBlock tags = (BytesRefBlock) page.getBlock(1);
            assertEquals("a", tags.getBytesRef(tags.getFirstValueIndex(0), new org.apache.lucene.util.BytesRef()).utf8ToString());
            assertEquals("c", tags.getBytesRef(tags.getFirstValueIndex(1), new org.apache.lucene.util.BytesRef()).utf8ToString());
            page.releaseBlocks();
        }
        drainWarnings();
    }

    public void testSkipRowAllRowsInBatchDroppedEmitsEmptyPage() throws Exception {
        // Every row of the batch fails coercion, so the compaction leaves nothing. The reader must still emit a
        // well-formed page — zero positions, one block per projected attribute, all agreeing on the count (Page's
        // constructor asserts that) — rather than a ragged page or a null block. Under LENIENT (max_error_ratio
        // 1.0) an all-bad batch is exactly at the limit, not over it, so this must not throw either.
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "nope".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "also-nope".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = declaredReader("n");
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.LENIENT)
            )
        ) {
            Page page = it.next();
            assertEquals("all rows dropped leaves an empty page", 0, page.getPositionCount());
            assertEquals(1, page.getBlockCount());
            assertEquals(0, page.getBlock(0).getPositionCount());
            page.releaseBlocks();
        }
        drainWarnings();
    }

    public void testSkipRowBudgetExceededThrows() throws Exception {
        // error_mode: skip_row with max_errors=1 must throw a ParsingException (HTTP 400) after the
        // second bad row is detected, which exceeds the budget of 1 error.
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 4;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "1".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "bad".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(2, "also-bad".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(3, "4".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = declaredReader("n");
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false));
        ErrorPolicy budget = new ErrorPolicy(1L, false);
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, budget)
            )
        ) {
            ParsingException e = expectThrows(ParsingException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
            // The thrown message is the one the client actually sees, so it must name the counts and the file.
            assertThat(e.getMessage(), containsString("dropped rows"));
            assertThat(e.getMessage(), containsString("over [max_errors] of [1]"));
        }
        // The trip is not also added as a warning: driver warnings reach the client only when the query succeeds.
        // The per-cell details prove the list non-empty, so the negative assertion cannot pass vacuously.
        List<String> warnings = drainWarnings();
        assertThat(warnings, hasItem(allOf(containsString("column [n]"), containsString("cannot read ["))));
        assertThat(warnings, everyItem(not(containsString("max_errors"))));
    }

    /**
     * A pushed {@code LIMIT} must return N <em>surviving</em> rows, not N source rows minus whatever {@code skip_row}
     * dropped along the way. ORC wraps the iterator in {@code RowLimitingIterator}, which counts emitted page
     * positions — so a dropped row must not consume the budget. Twin of
     * {@code ParquetFormatReaderTests.testSkipRowUnderRowLimitStillReturnsLimitRows}.
     * <p>
     * Fixture: {@code bad, good, good} with {@code LIMIT 2}. If the limiter counted source rows, the bad one would
     * eat a slot and only {@code 42} would come out.
     */
    public void testSkipRowUnderRowLimitStillReturnsLimitRows() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("n", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "nope".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "42".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(2, "43".getBytes(StandardCharsets.UTF_8));
        });
        List<DatasetField> plannerSchema = List.of(datasetColumn("n", DataType.LONG, false));
        List<Long> got = new ArrayList<>();
        try (
            CloseableIterator<Page> it = declaredReader("n").readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("n"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.LENIENT, null, /* rowLimit = */ 2)
            )
        ) {
            while (it.hasNext()) {
                Page p = it.next();
                LongBlock longs = (LongBlock) p.getBlock(0);
                for (int i = 0; i < p.getPositionCount(); i++) {
                    got.add(longs.getLong(longs.getFirstValueIndex(i)));
                }
                p.releaseBlocks();
            }
        }
        assertEquals("LIMIT 2 must yield 2 surviving rows, not 2 source rows minus the dropped one", List.of(42L, 43L), got);
        drainWarnings();
    }

    public void testSkipRowListColumnDropsRow() throws Exception {
        // error_mode: skip_row on a LIST column must DROP the entire row when any element fails declared-type
        // coercion — not null-fill the cell. Three rows: good/bad/good → 2 survivor rows. Twin of
        // ParquetFormatReaderTests.testSkipRowListColumnDropsRow (the path that previously missed the sink).
        TypeDescription schema = TypeDescription.createStruct().addField("x", TypeDescription.createList(TypeDescription.createString()));
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            ListColumnVector listCol = (ListColumnVector) batch.cols[0];
            BytesColumnVector child = (BytesColumnVector) listCol.child;
            listCol.childCount = 4;
            child.ensureSize(4, false);
            listCol.offsets[0] = 0;
            listCol.lengths[0] = 2;
            child.setVal(0, "41".getBytes(StandardCharsets.UTF_8));
            child.setVal(1, "43".getBytes(StandardCharsets.UTF_8));
            listCol.offsets[1] = 2;
            listCol.lengths[1] = 1;
            child.setVal(2, "hello".getBytes(StandardCharsets.UTF_8));
            listCol.offsets[2] = 3;
            listCol.lengths[2] = 1;
            child.setVal(3, "45".getBytes(StandardCharsets.UTF_8));
        });
        List<DatasetField> plannerSchema = List.of(datasetColumn("x", DataType.LONG, false));
        try (
            CloseableIterator<Page> it = declaredReader("x").readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("x"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.LENIENT)
            )
        ) {
            Page page = it.next();
            assertEquals("bad row must be dropped under skip_row", 2, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(2, longs.getValueCount(0));
            int start0 = longs.getFirstValueIndex(0);
            assertEquals(41L, longs.getLong(start0));
            assertEquals(43L, longs.getLong(start0 + 1));
            assertEquals(1, longs.getValueCount(1));
            assertEquals(45L, longs.getLong(longs.getFirstValueIndex(1)));
            page.releaseBlocks();
        }
        drainWarnings();
    }

    public void testDeclaredCoercionWarningsRouteToSuppliedSink() throws Exception {
        // Twin of ParquetFormatReaderTests.testDeclaredCoercionWarningsRouteToSuppliedSink: when the caller
        // supplies an informationalWarningSink, per-value coercion warnings must be relayed to that sink, not
        // emitted to this thread's HeaderWarning context — an async read runs the decode loop on a background
        // thread whose ThreadContext is never merged into the client response.
        int distinctBad = SkipWarnings.MAX_ADDED_WARNINGS + 5;
        TypeDescription schema = TypeDescription.createStruct().addField("ts", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = distinctBad;
            BytesColumnVector col = (BytesColumnVector) batch.cols[0];
            col.ensureSize(distinctBad, false);
            for (int i = 0; i < distinctBad; i++) {
                col.setVal(i, ("not-a-date-" + i).getBytes(StandardCharsets.UTF_8));
            }
        });
        List<DatasetField> plannerSchema = List.of(datasetColumn("ts", DataType.DATETIME, false));
        List<String> sink = new ArrayList<>();
        try (
            CloseableIterator<Page> it = declaredReader("ts").readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("ts"), 10_000, 0, orcData.length, plannerSchema, ErrorPolicy.PERMISSIVE, sink::add)
            )
        ) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
        }
        long coercionDetails = sink.stream().filter(w -> w.contains("cannot read [")).count();
        assertThat("per-value coercion warnings must reach the supplied sink", coercionDetails, greaterThan(0L));
        assertThat(
            "each reader instance caps its per-value coercion details at MAX_ADDED_WARNINGS",
            coercionDetails,
            lessThanOrEqualTo((long) SkipWarnings.MAX_ADDED_WARNINGS)
        );
        List<String> leaked = drainWarnings();
        assertTrue(
            "no coercion warning may leak to this thread's HeaderWarning context when a sink is supplied, got: " + leaked,
            leaked.stream().noneMatch(w -> w.contains("cannot read ["))
        );
    }

    public void testStringToDatetimeBadTokenNullFieldWarnsFailFastFails() throws Exception {
        // The FUSED string->datetime arm follows the same per-cell leniency as castBlock: under an explicit
        // null_field policy a bad token -> null cell + Warning and the read succeeds; under fail_fast (also the
        // default) it aborts — it previously hard-failed the read on any policy.
        TypeDescription schema = TypeDescription.createStruct().addField("ts", TypeDescription.createString());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            ((BytesColumnVector) batch.cols[0]).setVal(0, "2000-10-10T20:55:36Z".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(1, "not-a-date".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) batch.cols[0]).setVal(2, "2000-10-10T20:55:38Z".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = declaredReader("ts");
        List<DatasetField> plannerSchema = List.of(datasetColumn("ts", DataType.DATETIME, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("ts"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            assertEquals(3, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(971211336000L, longs.getLong(longs.getFirstValueIndex(0)));
            assertTrue("the bad date token reads as null", longs.isNull(1));
            assertEquals(971211338000L, longs.getLong(longs.getFirstValueIndex(2)));
            page.releaseBlocks();
        }
        List<String> warnings = drainWarnings();
        assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
        assertTrue("Detail should name the column, got: " + warnings.get(1), warnings.get(1).contains("[ts]"));
        assertTrue("Detail should name the declared type, got: " + warnings.get(1), warnings.get(1).contains("[datetime]"));

        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("ts"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
            )
        ) {
            expectThrows(InvalidArgumentException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
        }
        assertTrue("fail_fast must not emit coercion warnings", drainWarnings().isEmpty());
    }

    public void testListStringToDatetimeBadTokenRemovesElement() throws Exception {
        // LIST<string> declared datetime on the fused list arm: under null_field a bad element is
        // removed from its position and the readable one kept, with the multi-value summary; the clean
        // row still decodes; under fail_fast the read fails.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("vals", TypeDescription.createList(TypeDescription.createString()));
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            ListColumnVector valsCol = (ListColumnVector) batch.cols[0];
            valsCol.childCount = 3;
            BytesColumnVector child = (BytesColumnVector) valsCol.child;
            child.ensureSize(3, false);
            valsCol.offsets[0] = 0;
            valsCol.lengths[0] = 1;
            child.setVal(0, "2000-10-10T20:55:36Z".getBytes(StandardCharsets.UTF_8));
            valsCol.offsets[1] = 1;
            valsCol.lengths[1] = 2;
            child.setVal(1, "not-a-date".getBytes(StandardCharsets.UTF_8));
            child.setVal(2, "2000-10-10T20:55:38Z".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = declaredReader("vals");
        List<DatasetField> plannerSchema = List.of(datasetColumn("vals", DataType.DATETIME, false));
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("vals"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.PERMISSIVE)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals(971211336000L, longs.getLong(longs.getFirstValueIndex(0)));
            assertEquals("only the bad element is removed", 1, longs.getValueCount(1));
            assertEquals(971211338000L, longs.getLong(longs.getFirstValueIndex(1)));
            page.releaseBlocks();
        }
        List<String> warnings = drainWarnings();
        assertEquals("Expected summary + 1 detail, got: " + warnings, 2, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).endsWith(SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME));

        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("vals"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
            )
        ) {
            expectThrows(InvalidArgumentException.class, () -> {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            });
        }
        assertTrue("fail_fast must not emit coercion warnings", drainWarnings().isEmpty());
    }

    /**
     * A DECLARED column whose type in the file cannot be read as declared (int for a declared boolean) is a read
     * failure of the whole column in that file: {@code fail_fast} fails naming column, file, both types and
     * {@code [error_mode]}; {@code null_field} nulls the column and warns; {@code skip_row} drops every row of the
     * file, charged to the budget once from the stripe row counts.
     */
    public void testDeclaredUncoercibleColumnFollowsErrorMode() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("flag", TypeDescription.createInt())
            .addField("id", TypeDescription.createInt());
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            LongColumnVector flag = (LongColumnVector) batch.cols[0];
            LongColumnVector id = (LongColumnVector) batch.cols[1];
            flag.vector[0] = 1;
            flag.vector[1] = 0;
            id.vector[0] = 1;
            id.vector[1] = 2;
        });
        OrcFormatReader reader = declaredReader("flag");
        List<DatasetField> plannerSchema = List.of(
            datasetColumn("flag", DataType.BOOLEAN, false),
            datasetColumn("id", DataType.INTEGER, false)
        );
        String location = createStorageObject(orcData).path().objectName();

        Exception e = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = reader.readRange(
                    createStorageObject(orcData),
                    new RangeReadContext(List.of("flag", "id"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(
            e.getMessage(),
            containsString("column [flag] in [" + location + "] is [integer] in the file and cannot be read as its declared type [boolean]")
        );

        List<String> warnings = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("flag", "id"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.PERMISSIVE, warnings::add)
            )
        ) {
            Page page = it.next();
            assertEquals(2, page.getPositionCount());
            assertTrue(page.getBlock(0).isNull(0));
            assertTrue(page.getBlock(0).isNull(1));
            assertEquals(2, ((IntBlock) page.getBlock(1)).getInt(1));
            page.releaseBlocks();
        }
        assertEquals(
            List.of(
                DeclaredTypeCoercions.uncoercibleColumnsNullSummary(location),
                "column [flag]: [integer] in the file, [boolean] in the query"
            ),
            warnings
        );

        warnings.clear();
        ErrorPolicy skipRow = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 10, 0.0, false);
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(orcData),
                new RangeReadContext(List.of("flag", "id"), 10, 0, orcData.length, plannerSchema, skipRow, warnings::add)
            )
        ) {
            int rows = 0;
            while (it.hasNext()) {
                Page page = it.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            assertEquals("every row of the file is dropped", 0, rows);
        }
        assertEquals(
            List.of(
                DeclaredTypeCoercions.uncoercibleColumnsDropSummary(location),
                "column [flag]: [integer] in the file, [boolean] in the query"
            ),
            warnings
        );

        ErrorPolicy tight = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, 1, 0.0, false);
        Exception budget = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = reader.readRange(
                    createStorageObject(orcData),
                    new RangeReadContext(List.of("flag", "id"), 10, 0, orcData.length, plannerSchema, tight, warnings::add)
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(budget.getMessage(), containsString("column [flag]: [integer] in the file, [boolean] in the query"));
    }

    /**
     * The {@code skip_row} whole-file drop of a declared uncoercible column charges the budget with the rows of the
     * stripes a split covers, not the whole file's: a split over one 100-row stripe stays within {@code max_errors}
     * 100 and exceeds 99.
     */
    public void testDeclaredUncoercibleColumnSkipRowChargesOnlyTheRangeRows() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("flag", TypeDescription.createInt())
            .addField("id", TypeDescription.createInt());
        int rowsPerStripe = 100;
        byte[] orcData = createMultiStripeOrcFile(schema, 3, stripe -> {
            VectorizedRowBatch batch = schema.createRowBatch();
            batch.size = rowsPerStripe;
            LongColumnVector flag = (LongColumnVector) batch.cols[0];
            LongColumnVector id = (LongColumnVector) batch.cols[1];
            for (int i = 0; i < rowsPerStripe; i++) {
                flag.vector[i] = i % 2;
                id.vector[i] = stripe * rowsPerStripe + i;
            }
            return batch;
        });
        OrcFormatReader reader = declaredReader("flag");
        StorageObject storageObject = createStorageObject(orcData);
        List<SplitRange> ranges = reader.discoverSplitRanges(storageObject);
        assertTrue("the fixture must span several stripes", ranges.size() >= 2);
        SplitRange first = ranges.get(0);
        List<DatasetField> plannerSchema = List.of(
            datasetColumn("flag", DataType.BOOLEAN, false),
            datasetColumn("id", DataType.INTEGER, false)
        );
        List<String> warnings = new ArrayList<>();

        ErrorPolicy withinBudget = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, rowsPerStripe, 0.0, false);
        try (
            CloseableIterator<Page> it = reader.readRange(
                storageObject,
                new RangeReadContext(
                    List.of("flag", "id"),
                    1024,
                    first.offset(),
                    first.offset() + first.length(),
                    plannerSchema,
                    withinBudget,
                    warnings::add
                )
            )
        ) {
            assertFalse("every row of the split is dropped", it.hasNext());
        }

        ErrorPolicy overBudget = new ErrorPolicy(ErrorPolicy.Mode.SKIP_ROW, rowsPerStripe - 1, 0.0, false);
        Exception e = expectThrows(Exception.class, () -> {
            try (
                CloseableIterator<Page> it = reader.readRange(
                    storageObject,
                    new RangeReadContext(
                        List.of("flag", "id"),
                        1024,
                        first.offset(),
                        first.offset() + first.length(),
                        plannerSchema,
                        overBudget,
                        warnings::add
                    )
                )
            ) {
                while (it.hasNext()) {
                    it.next().releaseBlocks();
                }
            }
        });
        assertThat(e.getMessage(), containsString("[" + rowsPerStripe + "]"));
    }

    public void testListDatetimeNullElementSkippedNotEpochZero() throws Exception {
        // A [value, null] timestamp list reads as the single-element [value] — null elements are
        // skipped, never decoded as epoch 0 — and an all-null list is a null position. The
        // Parquet suite pins the identical expectation
        // (ParquetFormatReaderTests#testListDatetimeNullElementSkippedNotEpochZero) so the two
        // columnar readers agree on the shape. Covers the timestamp child arm; the long and
        // string child arms share the same null-skip in createListDatetimeBlock.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("events", TypeDescription.createList(TypeDescription.createTimestampInstant()));
        long ts = 971211336000L;
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            ListColumnVector eventsCol = (ListColumnVector) batch.cols[0];
            eventsCol.childCount = 3;
            TimestampColumnVector child = (TimestampColumnVector) eventsCol.child;
            child.ensureSize(3, false);
            child.noNulls = false;
            // Row 0: [ts, null]
            eventsCol.offsets[0] = 0;
            eventsCol.lengths[0] = 2;
            child.time[0] = ts;
            child.nanos[0] = 0;
            child.isNull[1] = true;
            // Row 1: [null]
            eventsCol.offsets[1] = 2;
            eventsCol.lengths[1] = 1;
            child.isNull[2] = true;
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());
            LongBlock longs = (LongBlock) page.getBlock(0);
            assertEquals("null element is dropped, not decoded as epoch 0", 1, longs.getValueCount(0));
            assertEquals(ts, longs.getLong(longs.getFirstValueIndex(0)));
            assertTrue("an all-null list is a null position", longs.isNull(1));
        });
    }

    public void testListPrimitiveNullElementSkippedNotZeroFilled() throws Exception {
        // Twin of testListDatetimeNullElementSkippedNotEpochZero for the five primitive list arms
        // (int/long/double/boolean/string). A [value, null] list reads as the single-element
        // [value] — a null child element is skipped, never emitted as a phantom 0 / 0.0 / false /
        // "" — and an all-null list is a null position, matching the Parquet list decode.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("ints", TypeDescription.createList(TypeDescription.createInt()))
            .addField("longs", TypeDescription.createList(TypeDescription.createLong()))
            .addField("dbls", TypeDescription.createList(TypeDescription.createDouble()))
            .addField("flags", TypeDescription.createList(TypeDescription.createBoolean()))
            .addField("tags", TypeDescription.createList(TypeDescription.createString()));
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 2;
            for (int c = 0; c < 5; c++) {
                ListColumnVector listCol = (ListColumnVector) batch.cols[c];
                listCol.childCount = 3;
                listCol.child.ensureSize(3, false);
                listCol.child.noNulls = false;
                // Row 0: [value, null]; Row 1: [null]
                listCol.offsets[0] = 0;
                listCol.lengths[0] = 2;
                listCol.child.isNull[1] = true;
                listCol.offsets[1] = 2;
                listCol.lengths[1] = 1;
                listCol.child.isNull[2] = true;
            }
            ((LongColumnVector) ((ListColumnVector) batch.cols[0]).child).vector[0] = 42L;
            ((LongColumnVector) ((ListColumnVector) batch.cols[1]).child).vector[0] = 42L;
            ((DoubleColumnVector) ((ListColumnVector) batch.cols[2]).child).vector[0] = 4.5;
            ((LongColumnVector) ((ListColumnVector) batch.cols[3]).child).vector[0] = 1L; // true
            ((BytesColumnVector) ((ListColumnVector) batch.cols[4]).child).setVal(0, "a".getBytes(StandardCharsets.UTF_8));
        });
        StorageObject storageObject = createStorageObject(orcData);
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        readFirstPage(reader, storageObject, null, page -> {
            assertEquals(2, page.getPositionCount());

            IntBlock ints = (IntBlock) page.getBlock(0);
            assertEquals("null element dropped, not 0", 1, ints.getValueCount(0));
            assertEquals(42, ints.getInt(ints.getFirstValueIndex(0)));
            assertTrue("all-null list is a null position", ints.isNull(1));

            LongBlock longs = (LongBlock) page.getBlock(1);
            assertEquals(1, longs.getValueCount(0));
            assertEquals(42L, longs.getLong(longs.getFirstValueIndex(0)));
            assertTrue(longs.isNull(1));

            DoubleBlock dbls = (DoubleBlock) page.getBlock(2);
            assertEquals(1, dbls.getValueCount(0));
            assertEquals(4.5, dbls.getDouble(dbls.getFirstValueIndex(0)), 0.0);
            assertTrue(dbls.isNull(1));

            BooleanBlock flags = (BooleanBlock) page.getBlock(3);
            assertEquals("null element dropped, not false", 1, flags.getValueCount(0));
            assertTrue(flags.getBoolean(flags.getFirstValueIndex(0)));
            assertTrue(flags.isNull(1));

            BytesRefBlock tags = (BytesRefBlock) page.getBlock(4);
            assertEquals("null element dropped, not empty string", 1, tags.getValueCount(0));
            assertEquals(new BytesRef("a"), tags.getBytesRef(tags.getFirstValueIndex(0), new BytesRef()));
            assertTrue(tags.isNull(1));
        });
    }

    /**
     * Guard: every {@code DeclaredTypeCoercions.fusedInDecode} pair must decode NATIVELY in this
     * reader — a fused pair is never routed through {@code castBlock}, so a pair wired into only
     * the Parquet decode loops would fall through {@code createDatetimeBlock}'s
     * {@code newConstantNullBlock} tail (or a sibling default arm) and silent-null here.
     * Enumerates the fused matrix mechanically; a NEW fused pair without a mapping fails loudly
     * so its author must wire the native arm (in BOTH readers — the Parquet suite carries the
     * twin of this guard) and extend the mapping.
     */
    public void testEveryFusedInDecodePairDecodesNatively() throws Exception {
        for (DataType from : DataType.values()) {
            for (DataType to : DataType.values()) {
                if (from == to || DeclaredTypeCoercions.fusedInDecode(from, to) == false) {
                    continue;
                }
                if (from == DataType.TEXT) {
                    continue; // no ORC leaf type maps to TEXT; the pair is unreachable from a file
                }
                if (from == DataType.DATE_NANOS) {
                    // convertOrcTypeToEsql has no arm producing DATE_NANOS, so no ORC column can arrive as that
                    // source type. Remove this skip if one ever does.
                    continue;
                }
                TypeDescription schema = TypeDescription.createStruct();
                BatchPopulator populator;
                switch (from) {
                    case INTEGER -> {
                        schema.addField("x", TypeDescription.createInt());
                        populator = batch -> {
                            batch.size = 1;
                            ((LongColumnVector) batch.cols[0]).vector[0] = 41L;
                        };
                    }
                    case LONG -> {
                        schema.addField("x", TypeDescription.createLong());
                        populator = batch -> {
                            batch.size = 1;
                            ((LongColumnVector) batch.cols[0]).vector[0] = 971211336000L;
                        };
                    }
                    case KEYWORD -> {
                        schema.addField("x", TypeDescription.createString());
                        String token = to == DataType.DATETIME ? "2000-10-10T20:55:36Z" : "hello";
                        populator = batch -> {
                            batch.size = 1;
                            ((BytesColumnVector) batch.cols[0]).setVal(0, token.getBytes(StandardCharsets.UTF_8));
                        };
                    }
                    default -> throw new AssertionError(
                        "fused pair "
                            + from.typeName()
                            + "->"
                            + to.typeName()
                            + " has no native-coverage mapping; wire it into the ORC decode arms and this guard"
                    );
                }
                byte[] orcData = createOrcFile(schema, populator);
                List<DatasetField> plannerSchema = List.of(datasetColumn("x", to, false));
                OrcFormatReader reader = declaredReader("x");
                try (
                    CloseableIterator<Page> it = reader.readRange(
                        createStorageObject(orcData),
                        new RangeReadContext(List.of("x"), 10, 0, orcData.length, plannerSchema, ErrorPolicy.STRICT)
                    )
                ) {
                    Page page = it.next();
                    String pair = from.typeName() + "->" + to.typeName();
                    assertEquals(1, page.getPositionCount());
                    assertFalse("fused pair " + pair + " must decode natively, not silent-null", page.getBlock(0).isNull(0));
                    switch (to) {
                        case LONG -> assertEquals(pair, 41L, ((LongBlock) page.getBlock(0)).getLong(0));
                        // bigint source reinterprets the raw epoch millis; string source ISO-parses to the same instant
                        case DATETIME -> assertEquals(pair, 971211336000L, ((LongBlock) page.getBlock(0)).getLong(0));
                        case KEYWORD, TEXT -> assertEquals(
                            pair,
                            new BytesRef("hello"),
                            ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef())
                        );
                        default -> throw new AssertionError("fused pair " + pair + " has no expected-value arm in this guard");
                    }
                    page.releaseBlocks();
                }
            }
        }
        assertTrue("native fused decodes must not warn", drainWarnings().isEmpty());
    }

    private List<String> drainWarnings() {
        List<String> raw = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
        List<String> messages = raw.stream().map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false)).toList();
        threadContext.stashContext();
        return messages;
    }

    /**
     * Coercion tests emit response Warning headers; drop any accumulated ones so the parent
     * {@code ensureNoWarnings} post-check passes. Tests that assert on them call
     * {@link #drainWarnings()} from inside the test method.
     */
    @After
    public void clearWarningHeaders() {
        if (threadContext != null) {
            threadContext.stashContext();
        }
    }

    private byte[] createOrcFile(TypeDescription schema, BatchPopulator populator) throws IOException {
        var tempFile = createTempFile();
        Files.delete(tempFile);
        Path orcPath = new Path(tempFile.toUri());

        Configuration conf = new Configuration(false);
        conf.set("orc.key.provider", "memory");
        NoPermissionLocalFileSystem localFs = new NoPermissionLocalFileSystem();
        localFs.setConf(conf);
        OrcFile.WriterOptions writerOptions = OrcFile.writerOptions(conf)
            .setSchema(schema)
            .fileSystem(localFs)
            .compress(CompressionKind.NONE);

        try (Writer writer = OrcFile.createWriter(orcPath, writerOptions)) {
            VectorizedRowBatch batch = schema.createRowBatch();
            populator.populate(batch);
            writer.addRowBatch(batch);
        }

        return Files.readAllBytes(tempFile);
    }

    /** Sets one row's values at {@code slot} of a write batch. */
    private interface RowWriter {
        void write(VectorizedRowBatch batch, int row, int slot);
    }

    /** Writes {@code rows} rows into one stripe, in write batches of the ORC default size. */
    private byte[] createSingleStripeOrcFile(TypeDescription schema, int rows, RowWriter rowWriter) throws IOException {
        var tempFile = createTempFile();
        Files.delete(tempFile);
        Path orcPath = new Path(tempFile.toUri());

        Configuration conf = new Configuration(false);
        conf.set("orc.key.provider", "memory");
        NoPermissionLocalFileSystem localFs = new NoPermissionLocalFileSystem();
        localFs.setConf(conf);
        OrcFile.WriterOptions writerOptions = OrcFile.writerOptions(conf)
            .setSchema(schema)
            .fileSystem(localFs)
            .compress(CompressionKind.NONE);

        try (Writer writer = OrcFile.createWriter(orcPath, writerOptions)) {
            VectorizedRowBatch batch = schema.createRowBatch();
            for (int row = 0; row < rows; row++) {
                rowWriter.write(batch, row, batch.size++);
                if (batch.size == batch.getMaxSize()) {
                    writer.addRowBatch(batch);
                    batch.reset();
                }
            }
            if (batch.size > 0) {
                writer.addRowBatch(batch);
            }
        }

        return Files.readAllBytes(tempFile);
    }

    private byte[] createMultiStripeOrcFile(TypeDescription schema, int stripeCount, StripeBatchProducer producer) throws IOException {
        var tempFile = createTempFile();
        Files.delete(tempFile);
        Path orcPath = new Path(tempFile.toUri());

        Configuration conf = new Configuration(false);
        conf.set("orc.key.provider", "memory");
        NoPermissionLocalFileSystem localFs = new NoPermissionLocalFileSystem();
        localFs.setConf(conf);
        OrcFile.WriterOptions writerOptions = OrcFile.writerOptions(conf)
            .setSchema(schema)
            .fileSystem(localFs)
            .compress(CompressionKind.NONE)
            .stripeSize(512);

        try (Writer writer = OrcFile.createWriter(orcPath, writerOptions)) {
            for (int s = 0; s < stripeCount; s++) {
                VectorizedRowBatch batch = producer.produce(s);
                writer.addRowBatch(batch);
                writer.writeIntermediateFooter();
            }
        }

        return Files.readAllBytes(tempFile);
    }

    /**
     * A minimal local FileSystem that avoids Hadoop's {@code Shell} class entirely.
     * {@code Shell.<clinit>} tries to start a process ({@code ProcessBuilder.start}) to check
     * for {@code setsid} support, which is blocked by the entitlement system. We override:
     * <ul>
     *   <li>{@code createOutputStreamWithMode} — the default creates a {@code LocalFSFileOutputStream}
     *       whose constructor triggers {@code IOStatisticsContext → StringUtils → Shell.<clinit>};
     *       we return a plain {@link FileOutputStream} instead.</li>
     *   <li>{@code mkOneDirWithMode} — references {@code Shell.WINDOWS}.</li>
     *   <li>{@code setPermission} — shells out for {@code chmod}.</li>
     * </ul>
     */
    private static class NoPermissionLocalFileSystem extends RawLocalFileSystem {
        @Override
        @SuppressForbidden(reason = "Bypass Hadoop's LocalFSFileOutputStream to avoid Shell.<clinit>")
        protected OutputStream createOutputStreamWithMode(Path p, boolean append, FsPermission permission) throws IOException {
            return new FileOutputStream(pathToFile(p), append);
        }

        @Override
        public void setPermission(Path p, FsPermission permission) {
            // no-op: skip chmod calls that would trigger Shell
        }

        @Override
        @SuppressForbidden(reason = "Hadoop API requires java.io.File in method signature")
        protected boolean mkOneDirWithMode(Path p, File p2f, FsPermission permission) throws IOException {
            return p2f.mkdir() || p2f.isDirectory();
        }
    }

    // --- Nested STRUCT subfield projection tests ---

    public void testNestedStructFlatteningOrc() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField(
                "event",
                TypeDescription.createStruct()
                    .addField("action", TypeDescription.createString())
                    .addField("outcome", TypeDescription.createString())
                    .addField("tags", TypeDescription.createList(TypeDescription.createString()))
            );
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((LongColumnVector) batch.cols[0]).vector[0] = 1L;
            var ev = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[1];
            ((BytesColumnVector) ev.fields[0]).setVal(0, "login".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) ev.fields[1]).setVal(0, "success".getBytes(StandardCharsets.UTF_8));
            ListColumnVector tags = (ListColumnVector) ev.fields[2];
            tags.offsets[0] = 0;
            tags.lengths[0] = 2;
            tags.child.ensureSize(2, false);
            ((BytesColumnVector) tags.child).setVal(0, "x".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) tags.child).setVal(1, "y".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(orcData));
        List<DatasetField> attrs = metadata.schema();
        assertEquals(4, attrs.size());
        assertEquals("id", attrs.get(0).name());
        assertEquals(DataType.LONG, attrs.get(0).dataType());
        assertEquals("event.action", attrs.get(1).name());
        assertEquals(DataType.KEYWORD, attrs.get(1).dataType());
        assertEquals("event.outcome", attrs.get(2).name());
        assertEquals(DataType.KEYWORD, attrs.get(2).dataType());
        assertEquals("event.tags", attrs.get(3).name());
        assertEquals(DataType.KEYWORD, attrs.get(3).dataType());
    }

    public void testReadNestedStructSingleSubfield() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("event", TypeDescription.createStruct().addField("action", TypeDescription.createString()));
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            var ev = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[0];
            ((BytesColumnVector) ev.fields[0]).setVal(0, "login".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), List.of("event.action"), 10)) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertEquals(1, page.getBlockCount());
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertEquals(new BytesRef("login"), block.getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testReadNestedStructTwoSubfieldsSameParent() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField(
                "event",
                TypeDescription.createStruct()
                    .addField("action", TypeDescription.createString())
                    .addField("outcome", TypeDescription.createString())
            );
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            var ev = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[0];
            ((BytesColumnVector) ev.fields[0]).setVal(0, "login".getBytes(StandardCharsets.UTF_8));
            ((BytesColumnVector) ev.fields[1]).setVal(0, "success".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), List.of("event.action", "event.outcome"), 10)) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertEquals(2, page.getBlockCount());
            assertEquals(new BytesRef("login"), ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()));
            assertEquals(new BytesRef("success"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testReadNestedStructMixedTopLevelAndNested() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("event", TypeDescription.createStruct().addField("action", TypeDescription.createString()));
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            ((LongColumnVector) batch.cols[0]).vector[0] = 7L;
            var ev = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[1];
            ((BytesColumnVector) ev.fields[0]).setVal(0, "logout".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), List.of("id", "event.action"), 10)) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertEquals(2, page.getBlockCount());
            assertEquals(7L, ((LongBlock) page.getBlock(0)).getLong(0));
            assertEquals(new BytesRef("logout"), ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()));
            page.releaseBlocks();
        }
    }

    public void testReadNestedStructDeepNesting() throws Exception {
        // a.b.c.d
        TypeDescription schema = TypeDescription.createStruct()
            .addField(
                "a",
                TypeDescription.createStruct()
                    .addField(
                        "b",
                        TypeDescription.createStruct()
                            .addField("c", TypeDescription.createStruct().addField("d", TypeDescription.createLong()))
                    )
            );
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 1;
            var a = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[0];
            var b = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) a.fields[0];
            var c = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) b.fields[0];
            ((LongColumnVector) c.fields[0]).vector[0] = 999L;
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), List.of("a.b.c.d"), 10)) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            assertEquals(999L, ((LongBlock) page.getBlock(0)).getLong(0));
            page.releaseBlocks();
        }
    }

    /**
     * Repeating string leaf below per-row ancestor nulls. ORC's reader sets
     * {@code child.isRepeating = true} when every value in the batch is equal; combined with
     * a parent struct that is null on some rows this exercises the per-row expansion path —
     * without it the conversion would either produce a constant non-null block (losing parent
     * nulls) or a constant-null block (losing all real values).
     */
    public void testReadNestedStructAncestorNullPropagationRepeatingStringChild() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("event", TypeDescription.createStruct().addField("action", TypeDescription.createString()));
        int rows = 200;
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = rows;
            var ev = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[0];
            BytesColumnVector action = (BytesColumnVector) ev.fields[0];
            ev.noNulls = false;
            byte[] sameValue = "same".getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i < rows; i++) {
                ev.isNull[i] = (i % 3 == 0); // every 3rd parent is null
                action.setVal(i, sameValue);
            }
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), List.of("event.action"), 1024)) {
            int seen = 0;
            BytesRef scratch = new BytesRef();
            while (iter.hasNext()) {
                Page page = iter.next();
                BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
                for (int i = 0; i < block.getPositionCount(); i++, seen++) {
                    if (seen % 3 == 0) {
                        assertTrue("row " + seen + " parent null -> leaf null", block.isNull(i));
                    } else {
                        assertFalse("row " + seen + " parent non-null -> leaf non-null", block.isNull(i));
                        assertEquals(new BytesRef("same"), block.getBytesRef(block.getFirstValueIndex(i), scratch));
                    }
                }
                page.releaseBlocks();
            }
            assertEquals(rows, seen);
        }
    }

    /**
     * Repeating numeric leaf below per-row ancestor nulls. Covers the
     * {@code ColumnBlockConversions.longColumn} path that iterates {@code values[0..rowCount-1]}
     * in its non-repeating branch — without value-array expansion, positions {@code >0} would
     * read stale slots under ORC's repeating contract.
     */
    public void testReadNestedStructAncestorNullPropagationRepeatingLongChild() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("event", TypeDescription.createStruct().addField("timestamp_ms", TypeDescription.createLong()));
        int rows = 200;
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = rows;
            var ev = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[0];
            LongColumnVector ts = (LongColumnVector) ev.fields[0];
            ev.noNulls = false;
            for (int i = 0; i < rows; i++) {
                ev.isNull[i] = (i % 3 == 0);
                ts.vector[i] = 1_700_000_000L; // identical at every slot
            }
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), List.of("event.timestamp_ms"), 1024)) {
            int seen = 0;
            while (iter.hasNext()) {
                Page page = iter.next();
                LongBlock block = (LongBlock) page.getBlock(0);
                for (int i = 0; i < block.getPositionCount(); i++, seen++) {
                    if (seen % 3 == 0) {
                        assertTrue("row " + seen + " parent null -> leaf null", block.isNull(i));
                    } else {
                        assertFalse("row " + seen + " parent non-null -> leaf non-null", block.isNull(i));
                        assertEquals(1_700_000_000L, block.getLong(block.getFirstValueIndex(i)));
                    }
                }
                page.releaseBlocks();
            }
            assertEquals(rows, seen);
        }
    }

    public void testNestedStructFilterPushdownPrunesStripes() throws Exception {
        // Two stripes with disjoint event.id ranges. Pushing event.id > 999 must prune the
        // first stripe via SearchArgument-based stripe statistics; the surviving row count
        // must be strictly less than the total.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("event", TypeDescription.createStruct().addField("id", TypeDescription.createLong()));

        byte[] orcData = createMultiStripeOrcFile(schema, 2, stripe -> {
            VectorizedRowBatch batch = schema.createRowBatch(100);
            batch.size = 100;
            long base = stripe == 0 ? 0L : 1000L;
            org.apache.hadoop.hive.ql.exec.vector.StructColumnVector ev =
                (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[0];
            LongColumnVector evId = (LongColumnVector) ev.fields[0];
            for (int i = 0; i < 100; i++) {
                evId.vector[i] = base + i;
            }
            return batch;
        });

        // Sanity: without pushdown, all 200 rows survive.
        OrcFormatReader baseline = new OrcFormatReader(blockFactory);
        StorageObject storageObject = createStorageObject(orcData);
        int totalRows = countRows(baseline, storageObject, List.of("event.id"), 1024);
        assertEquals(200, totalRows);

        // Push event.id > 999 — first stripe (max=99) is fully prunable.
        org.elasticsearch.xpack.esql.core.expression.Expression filter =
            new org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan(
                org.elasticsearch.xpack.esql.core.tree.Source.EMPTY,
                new org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute(
                    org.elasticsearch.xpack.esql.core.tree.Source.EMPTY,
                    "event.id",
                    DataType.LONG
                ),
                new org.elasticsearch.xpack.esql.core.expression.Literal(
                    org.elasticsearch.xpack.esql.core.tree.Source.EMPTY,
                    999L,
                    DataType.LONG
                )
            );
        OrcPushedExpressions pushed = new OrcPushedExpressions(List.of(filter));
        OrcFormatReader filtered = (OrcFormatReader) new OrcFormatReader(blockFactory).withPushedFilter(pushed);
        int survived = countRows(filtered, storageObject, List.of("event.id"), 1024);
        assertTrue("expected pruning to drop the first stripe (100 rows). survived=" + survived, survived <= 100 && survived < totalRows);
    }

    public void testNestedColumnStatistics() throws Exception {
        // Two stripes with disjoint event.id ranges; assert per-leaf stats are published with
        // the dotted name, matching the ESQL attribute names the planner sees. Mirrors the
        // Parquet-side testNestedColumnStatistics.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField(
                "event",
                TypeDescription.createStruct()
                    .addField("id", TypeDescription.createLong())
                    .addField("action", TypeDescription.createString())
            );
        byte[] orcData = createMultiStripeOrcFile(schema, 2, stripe -> {
            VectorizedRowBatch batch = schema.createRowBatch(50);
            batch.size = 50;
            long base = stripe == 0 ? 0L : 1000L;
            String action = stripe == 0 ? "login" : "logout";
            byte[] actionBytes = action.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            LongColumnVector topId = (LongColumnVector) batch.cols[0];
            org.apache.hadoop.hive.ql.exec.vector.StructColumnVector ev =
                (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[1];
            LongColumnVector evId = (LongColumnVector) ev.fields[0];
            BytesColumnVector evAction = (BytesColumnVector) ev.fields[1];
            for (int i = 0; i < 50; i++) {
                topId.vector[i] = base + i;
                evId.vector[i] = base + i;
                evAction.setVal(i, actionBytes);
            }
            return batch;
        });

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        SourceMetadata metadata = reader.metadata(createStorageObject(orcData));
        assertTrue("expected source statistics", metadata.statistics().isPresent());
        assertEquals("two stripes", 2L, metadata.statistics().get().readableUnitCount().orElse(-1));
        var optColStats = metadata.statistics().get().columnStatistics();
        assertTrue("expected per-column statistics", optColStats.isPresent());
        var colStats = optColStats.get();

        // Nested leaves present at dotted names.
        assertTrue("event.id stats must be published", colStats.containsKey("event.id"));
        assertTrue("event.action stats must be published", colStats.containsKey("event.action"));
        // Top-level still present (no regression).
        assertTrue("top-level id stats still present", colStats.containsKey("id"));
        // STRUCT parent should NOT publish stats — collectStatistics descends into STRUCT
        // children without adding the parent path itself.
        assertFalse("STRUCT parent must not appear as a stats column", colStats.containsKey("event"));

        // event.id ranges across the two stripes are aggregated by ORC into [0, 1049].
        var evIdStats = colStats.get("event.id");
        assertEquals(java.util.Optional.of(0L), evIdStats.minValue());
        assertEquals(java.util.Optional.of(1049L), evIdStats.maxValue());
        assertEquals(OptionalLong.of(0L), evIdStats.nullCount());
        assertEquals("primitive nested leaf value_count equals rowCount", OptionalLong.of(100L), evIdStats.valueCount());

        // event.action min/max are STRING; just assert presence rather than exact value.
        var evActionStats = colStats.get("event.action");
        assertTrue("event.action min must be present", evActionStats.minValue().isPresent());
        assertTrue("event.action max must be present", evActionStats.maxValue().isPresent());

        // Top-level id covers the same range.
        var topIdStats = colStats.get("id");
        assertEquals(java.util.Optional.of(0L), topIdStats.minValue());
        assertEquals(java.util.Optional.of(1049L), topIdStats.maxValue());
        assertEquals(OptionalLong.of(100L), topIdStats.valueCount());
    }

    /**
     * Primitive ORC leaves publish {@code valueCount == getNumberOfValues()}. LIST/MAP leaves
     * withhold it — {@code getNumberOfValues()} is element-level and is not a row-level COUNT.
     */
    public void testPrimitiveValueCountHarvestedAtFileAndStripeGrain() throws Exception {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("rare", TypeDescription.createDouble())
            .addField("tags", TypeDescription.createList(TypeDescription.createLong()));

        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 10;
            LongColumnVector idCol = (LongColumnVector) batch.cols[0];
            DoubleColumnVector rareCol = (DoubleColumnVector) batch.cols[1];
            ListColumnVector tagsCol = (ListColumnVector) batch.cols[2];
            LongColumnVector tagsChild = (LongColumnVector) tagsCol.child;
            tagsChild.ensureSize(16, false);
            rareCol.noNulls = false;
            int tagSlot = 0;
            for (int i = 0; i < 10; i++) {
                idCol.vector[i] = i;
                if (i < 4) {
                    rareCol.vector[i] = i;
                } else {
                    rareCol.isNull[i] = true;
                }
                tagsCol.offsets[i] = tagSlot;
                tagsCol.lengths[i] = 2;
                tagsChild.vector[tagSlot++] = i;
                tagsChild.vector[tagSlot++] = i + 100;
            }
            tagsCol.childCount = tagSlot;
        });

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        StorageObject so = createStorageObject(orcData);
        SourceMetadata metadata = reader.metadata(so);
        var colStats = metadata.statistics().get().columnStatistics().orElseThrow();
        assertEquals("no-null primitive: value_count == rowCount", OptionalLong.of(10L), colStats.get("id").valueCount());
        assertEquals("primitive with nulls: value_count == numberOfValues", OptionalLong.of(4L), colStats.get("rare").valueCount());
        assertEquals("LIST leaf must not publish value_count", OptionalLong.empty(), colStats.get("tags").valueCount());

        List<SplitRange> ranges = reader.discoverSplitRanges(so);
        assertFalse(ranges.isEmpty());
        for (SplitRange range : ranges) {
            Map<String, Object> stats = range.statistics();
            assertEquals(10L, stats.get("_stats.columns.id.value_count"));
            assertEquals(4L, stats.get("_stats.columns.rare.value_count"));
            assertFalse("LIST stripe stats must not publish value_count", stats.containsKey("_stats.columns.tags.value_count"));
        }
    }

    public void testReadNestedStructAncestorNullPropagation() throws Exception {
        // Rows: (a) parent struct null, (b) parent non-null + child null, (c) both non-null.
        TypeDescription schema = TypeDescription.createStruct()
            .addField("event", TypeDescription.createStruct().addField("action", TypeDescription.createString()));
        byte[] orcData = createOrcFile(schema, batch -> {
            batch.size = 3;
            var ev = (org.apache.hadoop.hive.ql.exec.vector.StructColumnVector) batch.cols[0];
            BytesColumnVector action = (BytesColumnVector) ev.fields[0];
            // (a) parent null at row 0
            ev.noNulls = false;
            ev.isNull[0] = true;
            // stale child value at the same slot — must NOT leak through
            action.setVal(0, "stale".getBytes(StandardCharsets.UTF_8));
            // (b) parent non-null, child null
            ev.isNull[1] = false;
            action.noNulls = false;
            action.isNull[1] = true;
            // (c) both non-null
            ev.isNull[2] = false;
            action.isNull[2] = false;
            action.setVal(2, "real".getBytes(StandardCharsets.UTF_8));
        });
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        try (CloseableIterator<Page> iter = reader.read(createStorageObject(orcData), List.of("event.action"), 10)) {
            assertTrue(iter.hasNext());
            Page page = iter.next();
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            assertTrue("row 0 (parent null) -> child null", block.isNull(0));
            assertTrue("row 1 (parent non-null, child null) -> child null", block.isNull(1));
            assertFalse("row 2 (both non-null) -> non-null", block.isNull(2));
            assertEquals(new BytesRef("real"), block.getBytesRef(block.getFirstValueIndex(2), new BytesRef()));
            page.releaseBlocks();
        }
    }

    /**
     * An object overwritten in place with a file of the same length keeps its {@code (path, length)} footer key. The second
     * read must return the new file's rows, not the rows of the footer cached for the first file. See elastic/esql-planning#2094.
     */
    public void testSameLengthOverwriteReadsNewFileRows() throws Exception {
        TypeDescription schema = TypeDescription.createStruct().addField("s", TypeDescription.createString());
        byte[] before = createOrcFile(schema, batch -> fillFixedWidthStrings(batch, "a"));
        byte[] after = createOrcFile(schema, batch -> fillFixedWidthStrings(batch, "b"));
        assertEquals("the overwrite must keep the file length", before.length, after.length);

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        assertEquals(new BytesRef("a00000"), firstStringValue(reader, createStorageObject(before, "v1")));
        assertEquals(
            "the second read must return the new file's rows",
            new BytesRef("b00000"),
            firstStringValue(reader, createStorageObject(after, "v2"))
        );
    }

    private static void fillFixedWidthStrings(VectorizedRowBatch batch, String prefix) {
        batch.size = 100;
        BytesColumnVector column = (BytesColumnVector) batch.cols[0];
        for (int i = 0; i < batch.size; i++) {
            column.setVal(i, String.format(Locale.ROOT, "%s%05d", prefix, i).getBytes(StandardCharsets.UTF_8));
        }
    }

    private BytesRef firstStringValue(OrcFormatReader reader, StorageObject object) throws Exception {
        BytesRef[] value = new BytesRef[1];
        readFirstPage(reader, object, List.of("s"), page -> {
            BytesRefBlock block = (BytesRefBlock) page.getBlock(0);
            value[0] = BytesRef.deepCopyOf(block.getBytesRef(block.getFirstValueIndex(0), new BytesRef()));
            page.releaseBlocks();
        });
        return value[0];
    }

    private StorageObject createStorageObject(byte[] data) {
        return createStorageObject(data, "v1");
    }

    private StorageObject createStorageObject(byte[] data, String version) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return version;
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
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
                return StoragePath.of("memory://test.orc");
            }
        };
    }

    /**
     * Request-counting test verifying that reading a multi-stripe, multi-column ORC file
     * performs no eager whole-file {@code newStream()} or ranged {@code newStream(pos, len)}
     * calls, and instead routes positional reads through {@code startReadBytesAsync}.
     */
    public void testMultiStripeReadUsesAsyncReadsNotStreams() throws Exception {
        byte[] orcData = createMultiStripeThreeColumnOrc(3, 5);
        AtomicInteger wholeFileStreams = new AtomicInteger();
        AtomicInteger rangedStreams = new AtomicInteger();
        AtomicInteger asyncReads = new AtomicInteger();
        StorageObject delegate = createStorageObject(orcData);
        StorageObject counting = new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                delegate.attachMetrics(metrics, scheme);
            }

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                wholeFileStreams.incrementAndGet();
                return delegate.newStream();
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                rangedStreams.incrementAndGet();
                return delegate.newStream(position, length);
            }

            @Override
            public int readBytes(long position, ByteBuffer destination) throws IOException {
                int pos = (int) position;
                int len = Math.min(destination.remaining(), orcData.length - pos);
                if (len <= 0) {
                    return -1;
                }
                destination.put(orcData, pos, len);
                return len;
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                asyncReads.incrementAndGet();
                return delegate.startReadBytesAsync(position, length, factory, executor, listener);
            }

            @Override
            public boolean readBytesAsyncReleasesExecutor() {
                return false;
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }
        };

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        long totalRows = 0;
        try (CloseableIterator<Page> it = reader.read(counting, FormatReadContext.of(List.of("id", "val", "tag"), 100))) {
            while (it.hasNext()) {
                totalRows += it.next().getPositionCount();
            }
        }
        assertEquals(15L, totalRows);
        assertEquals("ORC must not open an eager whole-file stream", 0, wholeFileStreams.get());
        assertEquals("ORC positional reads must not use ranged newStream(pos, len)", 0, rangedStreams.get());
        assertThat("ORC positional reads must route through startReadBytesAsync", asyncReads.get(), greaterThan(0));
    }

    /**
     * Regression test for the S3A permit self-deadlock: {@code QueryBudgetedStorageObject} holds
     * a permit for the entire lifetime of any open {@code InputStream}, while
     * {@code startReadBytesAsync} releases its permit on completion. With {@code maxPermits = 1}
     * and an eager {@code newStream()} inside {@code StorageObjectInputStream}, opening a split
     * self-deadlocks as soon as ORC reads the footer or stripe footer via {@code readFully}.
     *
     * <p>Uses a local {@link Semaphore}-backed mirror because {@code QueryBudgetedStorageObject}
     * and {@code QueryConcurrencyBudget} are package-private in {@code x-pack/plugin/esql}.
     */
    public void testMultiStripeReadWithSinglePermitDoesNotSelfDeadlock() throws Exception {
        byte[] orcData = createMultiStripeThreeColumnOrc(3, 4);
        StorageObject delegate = createStorageObject(orcData);
        Semaphore permits = new Semaphore(1);
        long acquireTimeoutMs = 200L;

        StorageObject permitBudgeted = new StorageObject() {
            private void acquire() {
                try {
                    if (permits.tryAcquire(acquireTimeoutMs, TimeUnit.MILLISECONDS) == false) {
                        throw new EsRejectedExecutionException(
                            "Failed to acquire permit: timed out after [" + acquireTimeoutMs + "]ms (max permits [1])",
                            false
                        );
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new EsRejectedExecutionException("Interrupted waiting for permit", false);
                }
            }

            private InputStream wrapStream(InputStream in) {
                AtomicBoolean released = new AtomicBoolean();
                return new FilterInputStream(in) {
                    @Override
                    public void close() throws IOException {
                        try {
                            super.close();
                        } finally {
                            if (released.compareAndSet(false, true)) {
                                permits.release();
                            }
                        }
                    }
                };
            }

            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                delegate.attachMetrics(metrics, scheme);
            }

            @Override
            public String version() {
                return delegate.version();
            }

            @Override
            public StorageIdentity storageIdentity() {
                return delegate.storageIdentity();
            }

            @Override
            public InputStream newStream() throws IOException {
                acquire();
                try {
                    return wrapStream(delegate.newStream());
                } catch (Throwable t) {
                    permits.release();
                    throw t;
                }
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                acquire();
                try {
                    return wrapStream(delegate.newStream(position, length));
                } catch (Throwable t) {
                    permits.release();
                    throw t;
                }
            }

            @Override
            public int readBytes(long position, ByteBuffer destination) throws IOException {
                int pos = (int) position;
                int len = Math.min(destination.remaining(), orcData.length - pos);
                if (len <= 0) {
                    return -1;
                }
                destination.put(orcData, pos, len);
                return len;
            }

            @Override
            public Releasable startReadBytesAsync(
                long position,
                long length,
                DirectBufferFactory factory,
                Executor executor,
                ActionListener<DirectReadBuffer> listener
            ) {
                acquire();
                AtomicBoolean released = new AtomicBoolean();
                Runnable releaseOnce = () -> {
                    if (released.compareAndSet(false, true)) {
                        permits.release();
                    }
                };
                try {
                    return StorageObject.super.startReadBytesAsync(position, length, factory, executor, new ActionListener<>() {
                        @Override
                        public void onResponse(DirectReadBuffer result) {
                            releaseOnce.run();
                            listener.onResponse(result);
                        }

                        @Override
                        public void onFailure(Exception e) {
                            releaseOnce.run();
                            listener.onFailure(e);
                        }
                    });
                } catch (Throwable t) {
                    releaseOnce.run();
                    throw t;
                }
            }

            @Override
            public boolean readBytesAsyncReleasesExecutor() {
                return false;
            }

            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public Instant lastModified() throws IOException {
                return delegate.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return delegate.exists();
            }

            @Override
            public StoragePath path() {
                return delegate.path();
            }
        };

        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        long totalRows = 0;
        try (CloseableIterator<Page> it = reader.read(permitBudgeted, FormatReadContext.of(List.of("id", "val", "tag"), 100))) {
            while (it.hasNext()) {
                totalRows += it.next().getPositionCount();
            }
        }
        assertEquals(12L, totalRows);
        assertEquals("permit must not leak after close", 1, permits.availablePermits());
    }

    private byte[] createMultiStripeThreeColumnOrc(int stripeCount, int rowsPerStripe) throws IOException {
        TypeDescription schema = TypeDescription.createStruct()
            .addField("id", TypeDescription.createLong())
            .addField("val", TypeDescription.createDouble())
            .addField("tag", TypeDescription.createString());
        return createMultiStripeOrcFile(schema, stripeCount, s -> {
            VectorizedRowBatch batch = schema.createRowBatch(rowsPerStripe);
            batch.size = rowsPerStripe;
            LongColumnVector ids = (LongColumnVector) batch.cols[0];
            DoubleColumnVector vals = (DoubleColumnVector) batch.cols[1];
            BytesColumnVector tags = (BytesColumnVector) batch.cols[2];
            for (int i = 0; i < rowsPerStripe; i++) {
                long rowId = (long) s * rowsPerStripe + i;
                ids.vector[i] = rowId;
                vals.vector[i] = rowId * 1.5;
                byte[] tagBytes = ("tag-" + rowId).getBytes(StandardCharsets.UTF_8);
                tags.setRef(i, tagBytes, 0, tagBytes.length);
            }
            return batch;
        });
    }
}
