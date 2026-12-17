/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.NanoTime;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.AbstractBlockRefCounted;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.IntFunction;

import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Compares the optimized {@link PageColumnReader} path against the baseline row-at-a-time
 * {@code ColumnReader} path to verify they produce identical results.
 * <p>
 * For each test, an in-memory Parquet file is written and read by two readers:
 * the default (optimized) reader and a {@link ParquetFormatReader#withBaselinePath() baseline}
 * reader. Pages from both are compared block-by-block, position-by-position.
 * <p>
 * Explicit tests cover the V1/V2 x compression matrix. A randomized test generates schemas
 * with random column counts and null patterns, catching edge cases in buffer management
 * and encoding dispatch that fixed schemas cannot cover.
 */
public class PageColumnReaderCorrectnessTests extends ESTestCase {

    /**
     * Footer byte cache handed to every adapter this test constructs. In production the owning
     * format reader supplies its instance; a fresh per-test-class cache gives the same sharing
     * within a test and automatic isolation between tests.
     */
    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);

    private static final int NUM_ROWS = 500;
    private static final int BATCH_SIZE = 1000;

    private static final MessageType SCHEMA = Types.buildMessage()
        .required(INT32)
        .named("id")
        .required(INT64)
        .named("big_id")
        .required(DOUBLE)
        .named("score")
        .required(FLOAT)
        .named("weight")
        .required(BOOLEAN)
        .named("flag")
        .required(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("name")
        .required(INT64)
        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
        .named("ts")
        .optional(INT32)
        .named("opt_int")
        .optional(INT64)
        .named("opt_long")
        .optional(DOUBLE)
        .named("opt_double")
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("opt_str")
        .named("correctness_test");

    private static final List<String> COLUMNS = SCHEMA.getFields().stream().map(Type::getName).toList();

    private BlockFactory blockFactory;
    private PlainCompressionCodecFactory codecFactory;

    @Before
    public void initCodec() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        codecFactory = new PlainCompressionCodecFactory();
        // Every test in this class writes to the same in-memory path ("memory://correctness_test.parquet")
        // with a different file body. Footer caches are per reader instance and each test constructs
        // its own readers, so no cross-test stale-footer clearing is needed.
    }

    @After
    public void releaseCodecFactory() {
        codecFactory.release();
    }

    // --- Explicit V1/V2 x compression matrix ---

    public void testV1Uncompressed() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_1_0, CompressionCodecName.UNCOMPRESSED);
    }

    public void testV1Snappy() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_1_0, CompressionCodecName.SNAPPY);
    }

    public void testV1Zstd() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_1_0, CompressionCodecName.ZSTD);
    }

    public void testV1Gzip() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_1_0, CompressionCodecName.GZIP);
    }

    public void testV1Lz4Raw() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_1_0, CompressionCodecName.LZ4_RAW);
    }

    public void testV1Lz4HadoopFramed() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_1_0, CompressionCodecName.LZ4);
    }

    public void testV2Uncompressed() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_2_0, CompressionCodecName.UNCOMPRESSED);
    }

    public void testV2Snappy() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_2_0, CompressionCodecName.SNAPPY);
    }

    public void testV2Zstd() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_2_0, CompressionCodecName.ZSTD);
    }

    public void testV2Gzip() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_2_0, CompressionCodecName.GZIP);
    }

    public void testV2Lz4Raw() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_2_0, CompressionCodecName.LZ4_RAW);
    }

    public void testV2Lz4HadoopFramed() throws IOException {
        assertReadersMatch(ParquetProperties.WriterVersion.PARQUET_2_0, CompressionCodecName.LZ4);
    }

    // --- filterBlock tests ---

    public void testFilterBlockLong() {
        long[] values = { 10, 20, 30, 40, 50 };
        Block source = blockFactory.newLongArrayVector(values, values.length).asBlock();
        int[] positions = { 1, 3 };
        Block result = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
        try {
            assertEquals(2, result.getPositionCount());
            LongBlock lb = (LongBlock) result;
            assertEquals(20L, lb.getLong(0));
            assertEquals(40L, lb.getLong(1));
        } finally {
            result.close();
        }
    }

    public void testFilterBlockInt() {
        int[] values = { 1, 2, 3, 4 };
        Block source = blockFactory.newIntArrayVector(values, values.length).asBlock();
        int[] positions = { 0, 2, 3 };
        Block result = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
        try {
            assertEquals(3, result.getPositionCount());
            IntBlock ib = (IntBlock) result;
            assertEquals(1, ib.getInt(0));
            assertEquals(3, ib.getInt(1));
            assertEquals(4, ib.getInt(2));
        } finally {
            result.close();
        }
    }

    public void testFilterBlockDouble() {
        double[] values = { 1.1, 2.2, 3.3, 4.4 };
        Block source = blockFactory.newDoubleArrayVector(values, values.length).asBlock();
        int[] positions = { 0, 3 };
        Block result = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
        try {
            assertEquals(2, result.getPositionCount());
            DoubleBlock db = (DoubleBlock) result;
            assertEquals(1.1, db.getDouble(0), 0.0);
            assertEquals(4.4, db.getDouble(1), 0.0);
        } finally {
            result.close();
        }
    }

    public void testFilterBlockBoolean() {
        boolean[] values = { true, false, true, false, true };
        Block source = blockFactory.newBooleanArrayVector(values, values.length).asBlock();
        int[] positions = { 1, 2, 4 };
        Block result = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
        try {
            assertEquals(3, result.getPositionCount());
            BooleanBlock bb = (BooleanBlock) result;
            assertFalse(bb.getBoolean(0));
            assertTrue(bb.getBoolean(1));
            assertTrue(bb.getBoolean(2));
        } finally {
            result.close();
        }
    }

    public void testFilterBlockBytesRef() {
        try (var builder = blockFactory.newBytesRefBlockBuilder(4)) {
            builder.appendBytesRef(new BytesRef("alpha"));
            builder.appendBytesRef(new BytesRef("beta"));
            builder.appendBytesRef(new BytesRef("gamma"));
            builder.appendBytesRef(new BytesRef("delta"));
            Block source = builder.build();
            int[] positions = { 1, 3 };
            Block result = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
            try {
                assertEquals(2, result.getPositionCount());
                BytesRefBlock brb = (BytesRefBlock) result;
                assertEquals(new BytesRef("beta"), brb.getBytesRef(0, new BytesRef()));
                assertEquals(new BytesRef("delta"), brb.getBytesRef(1, new BytesRef()));
            } finally {
                result.close();
            }
        }
    }

    public void testFilterBlockWithNulls() {
        try (var builder = blockFactory.newLongBlockBuilder(5)) {
            builder.appendLong(10);
            builder.appendNull();
            builder.appendLong(30);
            builder.appendNull();
            builder.appendLong(50);
            Block source = builder.build();
            int[] positions = { 0, 1, 3 };
            Block result = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
            try {
                assertEquals(3, result.getPositionCount());
                assertFalse(result.isNull(0));
                assertTrue(result.isNull(1));
                assertTrue(result.isNull(2));
                LongBlock lb = (LongBlock) result;
                assertEquals(10L, lb.getLong(0));
            } finally {
                result.close();
            }
        }
    }

    public void testFilterBlockAllPositions() {
        long[] values = { 10, 20, 30 };
        Block source = blockFactory.newLongArrayVector(values, values.length).asBlock();
        int[] positions = { 0, 1, 2 };
        Block result = PageColumnReader.filterBlock(source, positions, positions.length, blockFactory);
        try {
            // when all positions are selected, filterBlock returns the source directly
            assertSame(source, result);
            assertEquals(3, result.getPositionCount());
        } finally {
            result.close();
        }
    }

    public void testFilterBlockNoPositions() {
        long[] values = { 10, 20, 30 };
        Block source = blockFactory.newLongArrayVector(values, values.length).asBlock();
        int[] positions = {};
        Block result = PageColumnReader.filterBlock(source, positions, 0, blockFactory);
        try {
            assertEquals(0, result.getPositionCount());
        } finally {
            result.close();
        }
    }

    public void testFilterAndReleaseCloseErrorAndFailureCleanupAvoidVarargs() {
        LimitedBreaker breaker = new LimitedBreaker("filter-close-error", ByteSizeValue.ofMb(1));
        BlockFactory tracking = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        Block source = tracking.newLongArrayVector(new long[] { 10, 20, 30, 40 }, 4).asBlock();
        AtomicBoolean sourceCloseNoVarargs = new AtomicBoolean();
        ((AbstractBlockRefCounted) source).attachReleasable(() -> {
            sourceCloseNoVarargs.set(hasNoParquetReadFailuresVarargsOnStack());
            throw new AssertionError("source close boom");
        });
        AssertionError err = expectThrows(
            AssertionError.class,
            () -> PageColumnReader.filterAndRelease(source, new int[] { 0, 2 }, 2, tracking)
        );
        assertEquals("source close boom", err.getMessage());
        assertTrue("source close must not allocate ParquetReadFailures varargs array", sourceCloseNoVarargs.get());
        assertEquals("no double-release failure may be suppressed", 0, err.getSuppressed().length);
        assertTrue("source must stay released", ((AbstractBlockRefCounted) source).isReleased());
        assertEquals("filtered replacement block must be closed on source release failure", 0L, breaker.getUsed());

        LimitedBreaker oomBreaker = new LimitedBreaker("filter-oom-error", ByteSizeValue.ofMb(1)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (bytes > 0
                    && StackWalker.getInstance()
                        .walk(
                            frames -> frames.anyMatch(
                                f -> f.getClassName().endsWith("PageColumnReader") && f.getMethodName().equals("filterBlockKeepSource")
                            )
                        )) {
                    throw new OutOfMemoryError("filter OOM");
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        BlockFactory oomFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(oomBreaker).build();
        Block oomSource = oomFactory.newLongArrayVector(new long[] { 10, 20, 30, 40 }, 4).asBlock();
        AtomicBoolean oomCloseNoVarargs = new AtomicBoolean();
        ((AbstractBlockRefCounted) oomSource).attachReleasable(() -> oomCloseNoVarargs.set(hasNoParquetReadFailuresVarargsOnStack()));
        OutOfMemoryError oom = expectThrows(
            OutOfMemoryError.class,
            () -> PageColumnReader.filterAndRelease(oomSource, new int[] { 0, 2 }, 2, oomFactory)
        );
        assertEquals("filter OOM", oom.getMessage());
        assertTrue("filter failure cleanup must not allocate ParquetReadFailures varargs array", oomCloseNoVarargs.get());
        assertEquals("no callback failure may be suppressed on OOM", 0, oom.getSuppressed().length);
        assertEquals("source must be closed on Error without leaking", 0L, oomBreaker.getUsed());

        AtomicBoolean replacementCloseViaCloseOne = new AtomicBoolean();
        Releasable replacement = () -> replacementCloseViaCloseOne.set(isImmediateCloseOneWithoutCloseAll());
        Releasable failingInput = () -> { throw new AssertionError("input close boom"); };
        AssertionError multiErr = expectThrows(
            AssertionError.class,
            () -> ParquetReadFailures.closeConsumedOrReleaseReplacement(replacement, new Releasable[] { failingInput })
        );
        assertEquals("input close boom", multiErr.getMessage());
        assertTrue("grouped replacement cleanup must call closeOne without closeAll", replacementCloseViaCloseOne.get());
        assertEquals("no callback failure may be suppressed on grouped replacement cleanup", 0, multiErr.getSuppressed().length);
    }

    static boolean hasNoParquetReadFailuresVarargsOnStack() {
        return StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE)
            .walk(
                frames -> frames.filter(f -> f.getDeclaringClass() == ParquetReadFailures.class)
                    .noneMatch(f -> Arrays.stream(f.getMethodType().parameterArray()).anyMatch(Class::isArray))
            );
    }

    private static boolean isImmediateCloseOneWithoutCloseAll() {
        List<StackWalker.StackFrame> parquetReadFailuresFrames = StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE)
            .walk(frames -> frames.filter(f -> f.getDeclaringClass() == ParquetReadFailures.class).toList());
        return parquetReadFailuresFrames.isEmpty() == false
            && parquetReadFailuresFrames.get(0).getMethodName().equals("closeOne")
            && Arrays.stream(parquetReadFailuresFrames.get(0).getMethodType().parameterArray()).noneMatch(Class::isArray)
            && parquetReadFailuresFrames.stream().noneMatch(f -> f.getMethodName().equals("closeAll"));
    }

    public void testConcatSnapshotOomDoesNotLeakReplacement() {
        LimitedBreaker breaker = new LimitedBreaker("concat-snapshot-oom", ByteSizeValue.ofMb(1));
        BlockFactory tracking = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        Block chunk0 = tracking.newLongArrayVector(new long[] { 1L, 2L }, 2).asBlock();
        Block chunk1 = tracking.newLongArrayVector(new long[] { 3L, 4L }, 2).asBlock();
        List<Block> chunks = new ArrayList<>(List.of(chunk0, chunk1)) {
            @Override
            public <T> T[] toArray(IntFunction<T[]> generator) {
                throw new OutOfMemoryError("snapshot OOM");
            }
        };
        OutOfMemoryError err = expectThrows(OutOfMemoryError.class, () -> PageColumnReader.concatAndRelease(chunks, tracking));
        assertEquals("snapshot OOM", err.getMessage());
        Releasables.closeExpectNoException(chunk0, chunk1);
        assertEquals("snapshot OOM must not leak replacement block", 0L, breaker.getUsed());
    }

    static LimitedBreaker concatErrorBreaker(AtomicBoolean threwConcatError, String message) {
        return new LimitedBreaker("concat-error", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (bytes > 0
                    && threwConcatError.get() == false
                    && StackWalker.getInstance()
                        .walk(
                            frames -> frames.anyMatch(
                                f -> f.getClassName().endsWith("BlockChunks") && f.getMethodName().equals("concatKeepInputs")
                            )
                        )
                    && threwConcatError.compareAndSet(false, true)) {
                    throw new OutOfMemoryError(message);
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
    }

    public void testReadBatchSparseConcatErrorReleasesInputChunks() throws IOException {
        byte[] data = sparseFile();
        AtomicBoolean threwConcatError = new AtomicBoolean();
        LimitedBreaker concatErrorBreaker = concatErrorBreaker(threwConcatError, "concat OOM");
        BlockFactory tracking = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(concatErrorBreaker).build();
        OutOfMemoryError err = expectThrows(
            OutOfMemoryError.class,
            () -> sparseRead(data, "opt_int", DataType.INTEGER, new int[] { 1, 3 }, tracking)
        );
        assertEquals("concat OOM", err.getMessage());
        assertTrue("expected concat allocation Error to fire", threwConcatError.get());
        assertEquals("all sparse input chunks must be released on Error", 0L, concatErrorBreaker.getUsed());
    }

    private void assertReadersMatch(ParquetProperties.WriterVersion version, CompressionCodecName codec) throws IOException {
        byte[] data = writeTestFile(version, codec, SCHEMA, NUM_ROWS, PageColumnReaderCorrectnessTests::populateFixedRow);
        assertOptimizedMatchesBaseline(data, COLUMNS);
    }

    // --- readBatchSparse null-leading / interleaved run coverage (#152592) ---

    private static final int SPARSE_ROWS = 20;
    // Nullable columns: null at rows 0 and 9, values elsewhere. A survivor run starting at row 0
    // therefore decodes to a ConstantNullBlock, which — before the concat fix — poisoned the
    // builder when a later non-null run was appended.
    private static final Set<Integer> SPARSE_NULL_ROWS = Set.of(0, 9);

    private static final MessageType SPARSE_SCHEMA = Types.buildMessage()
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("opt_str")
        .optional(INT32)
        .named("opt_int")
        .named("nullable_sparse_test");

    /**
     * {@link PageColumnReader#readBatchSparse} with a null-leading run followed by a value run for a
     * BytesRef column: survivors {0, 5} produce a ConstantNullBlock chunk then a BytesRef chunk.
     * The three-run case {0, 5, 9} additionally trails with a null run. Reproduces #152592 (threw
     * "can't append non-null values to a null block" pre-fix).
     */
    public void testReadBatchSparseNullLeadingBytesRef() throws IOException {
        byte[] data = sparseFile();
        try (Block b = sparseRead(data, "opt_str", DataType.KEYWORD, new int[] { 0, 5 })) {
            assertEquals(2, b.getPositionCount());
            assertTrue(b.isNull(0));
            assertBytesRefAt(b, 1, "s_5");
        }
        try (Block b = sparseRead(data, "opt_str", DataType.KEYWORD, new int[] { 0, 5, 9 })) {
            assertEquals(3, b.getPositionCount());
            assertTrue(b.isNull(0));
            assertBytesRefAt(b, 1, "s_5");
            assertTrue(b.isNull(2));
        }
    }

    /** Same null-leading / interleaved run shapes for a numeric (INT32) column. */
    public void testReadBatchSparseNullLeadingInt() throws IOException {
        byte[] data = sparseFile();
        try (Block b = sparseRead(data, "opt_int", DataType.INTEGER, new int[] { 0, 5 })) {
            assertEquals(2, b.getPositionCount());
            assertTrue(b.isNull(0));
            assertIntAt(b, 1, 5 * 7);
        }
        try (Block b = sparseRead(data, "opt_int", DataType.INTEGER, new int[] { 0, 5, 9 })) {
            assertEquals(3, b.getPositionCount());
            assertTrue(b.isNull(0));
            assertIntAt(b, 1, 5 * 7);
            assertTrue(b.isNull(2));
        }
    }

    private byte[] sparseFile() throws IOException {
        return writeTestFile(
            ParquetProperties.WriterVersion.PARQUET_1_0,
            CompressionCodecName.UNCOMPRESSED,
            SPARSE_SCHEMA,
            SPARSE_ROWS,
            (g, r) -> {
                if (SPARSE_NULL_ROWS.contains(r) == false) {
                    g.append("opt_str", "s_" + r);
                    g.append("opt_int", r * 7);
                }
            }
        );
    }

    /**
     * Opens a fresh reader over {@code data} and drives {@link PageColumnReader#readBatchSparse} for
     * a single flat column, so each survivor set starts from a clean cursor. The caller owns and
     * closes the returned block.
     */
    private Block sparseRead(byte[] data, String column, DataType dataType, int[] survivors) throws IOException {
        return sparseRead(data, column, dataType, survivors, blockFactory);
    }

    private Block sparseRead(byte[] data, String column, DataType dataType, int[] survivors, BlockFactory factory) throws IOException {
        try (ParquetFileReader reader = openReader(data)) {
            BlockMetaData block = reader.getRowGroups().getFirst();
            MessageType schema = reader.getFileMetaData().getSchema();
            ColumnDescriptor desc = schema.getColumnDescription(new String[] { column });
            ColumnInfo info = new ColumnInfo(
                desc,
                desc.getPrimitiveType().getPrimitiveTypeName(),
                dataType,
                desc.getMaxDefinitionLevel(),
                desc.getMaxRepetitionLevel(),
                desc.getPrimitiveType().getLogicalTypeAnnotation()
            );
            PageReadStore store = reader.readNextRowGroup();
            assertNotNull(store);
            int rgRows = Math.toIntExact(block.getRowCount());
            try (PageColumnReader pcr = new PageColumnReader(store.getPageReader(desc), desc, info, RowRanges.all(rgRows))) {
                return pcr.readBatchSparse(rgRows, factory, survivors, survivors.length);
            }
        }
    }

    private ParquetFileReader openReader(byte[] data) throws IOException {
        return ParquetFileReader.open(
            new ParquetStorageObjectAdapter(storageObject(data), footerByteCache, blockFactory.breaker()),
            PlainParquetReadOptions.builder(codecFactory).build()
        );
    }

    private static void assertBytesRefAt(Block block, int position, String expected) {
        assertFalse("position " + position + " must be non-null", block.isNull(position));
        BytesRefBlock brb = (BytesRefBlock) block;
        assertEquals(new BytesRef(expected), brb.getBytesRef(brb.getFirstValueIndex(position), new BytesRef()));
    }

    private static void assertIntAt(Block block, int position, int expected) {
        assertFalse("position " + position + " must be non-null", block.isNull(position));
        IntBlock ib = (IntBlock) block;
        assertEquals(expected, ib.getInt(ib.getFirstValueIndex(position)));
    }

    // --- Two-phase page-filtered skip overshoot (skipRows) ---

    private static final MessageType SKIP_OVERSHOOT_SCHEMA = Types.buildMessage().required(INT64).named("v").named("skip_overshoot_repro");

    /**
     * Exercises the two-phase page-filtered skip overshoot in {@link PageColumnReader#skipRows}.
     *
     * <p>When a projection reader carries a survivor {@link RowRanges} that EXCLUDES an early data
     * page (zero survivors on that page) and survivors sit on a later page, {@code loadNextPage}
     * skips the whole excluded page, jumping the physical cursor PAST the caller's skip target. If
     * that overshoot is discarded, the reader is silently ahead of where the caller thinks it is and
     * every later skip/read consumes real survivor rows.
     *
     * <p>The invariant asserted here is coordinate-space-exact and codec/geometry independent: two
     * skip calls that together cover exactly the excluded first page must leave the reader on the
     * first survivor row (source row == first-row-index of page 1), whose value equals its
     * source-row index. With the overshoot bug the first skip jumps to the page boundary and
     * discards the surplus, so the second skip eats into page 1 and the subsequent read returns a
     * survivor row too far along.
     */
    public void testSkipCoveringExcludedPageLandsAtNextPageStart() throws IOException {
        byte[] data = writeTwoPageFile();
        try (ParquetFileReader reader = openReader(data)) {
            BlockMetaData rg = reader.getRowGroups().getFirst();
            long totalRows = rg.getRowCount();
            OffsetIndex oi = reader.readOffsetIndex(rg.getColumns().getFirst());
            assertNotNull("column must have an offset index", oi);
            assertTrue("need at least two pages to reproduce", oi.getPageCount() >= 2);

            // page 0 spans [0, firstPageRows); page 1 starts at firstPageRows.
            int firstPageRows = Math.toIntExact(oi.getFirstRowIndex(1));
            assertTrue(firstPageRows >= 2);

            // Survivor RowRanges cover only page 1 onward, so page 0 is excluded (zero survivors)
            // and survivors sit strictly after it, triggering the skip overshoot.
            RowRanges survivorRanges = RowRanges.of(firstPageRows, totalRows, totalRows);

            ColumnDescriptor desc = SKIP_OVERSHOOT_SCHEMA.getColumns().getFirst();
            ColumnInfo info = new ColumnInfo(
                desc,
                desc.getPrimitiveType().getPrimitiveTypeName(),
                DataType.LONG,
                desc.getMaxDefinitionLevel(),
                desc.getMaxRepetitionLevel(),
                desc.getPrimitiveType().getLogicalTypeAnnotation()
            );

            PageReadStore store = reader.readNextRowGroup();
            assertNotNull(store);

            try (PageColumnReader pcr = new PageColumnReader(store.getPageReader(desc), desc, info, survivorRanges)) {
                // The two-phase caller drains the fully-filtered leading batches with skipRows in
                // source-row coordinates. Split the excluded page into two skips so the first one
                // stops short of the page boundary (count < firstPageRows) and triggers the jump.
                int firstSkip = firstPageRows / 2;
                assertTrue(firstSkip > 0 && firstSkip < firstPageRows);
                pcr.skipRows(firstSkip);
                pcr.skipRows(firstPageRows - firstSkip);

                // We have now skipped exactly the source rows of page 0. The next read must start
                // at the first survivor row, whose value equals its source-row index.
                LongBlock block = (LongBlock) pcr.readBatch(1, blockFactory);
                try {
                    assertEquals(1, block.getPositionCount());
                    assertEquals(
                        "reader must sit on the first survivor row after skipping the excluded page",
                        (long) firstPageRows,
                        block.getLong(0)
                    );
                } finally {
                    block.close();
                }
            }
        }
    }

    /**
     * Writes a single-column {@code {v: long}} file over one row group with plain (dictionary-disabled)
     * encoding and a tiny page size, so {@code v} spans several small data pages. {@code v} is unique
     * per row and equals its source-row index, so a decoded value pins the reader's position.
     */
    private byte[] writeTwoPageFile() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(SKIP_OVERSHOOT_SCHEMA);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(codecFactory)
                .withType(SKIP_OVERSHOOT_SCHEMA)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                // Plain encoding + a tiny page size forces several small pages within one row group.
                .withDictionaryEncoding(false)
                .withRowGroupSize(64L * 1024 * 1024)
                .withPageSize(1024)
                .build()
        ) {
            for (int i = 0; i < 4000; i++) {
                writer.write(factory.newGroup().append("v", (long) i));
            }
        }
        return out.toByteArray();
    }

    // --- Randomized test ---

    public void testRandomSchema() throws IOException {
        int numIntCols = between(1, 4);
        int numLongCols = between(1, 4);
        int numDoubleCols = between(1, 3);
        int numBoolCols = between(0, 2);
        int numStrCols = between(1, 3);
        int numRows = between(100, 2000);

        Types.MessageTypeBuilder builder = Types.buildMessage();
        List<ColSpec> specs = new ArrayList<>();

        addColumns(builder, specs, "i", INT32, null, numIntCols);
        addColumns(builder, specs, "l", INT64, null, numLongCols);
        addColumns(builder, specs, "d", DOUBLE, null, numDoubleCols);
        addColumns(builder, specs, "b", BOOLEAN, null, numBoolCols);
        addColumns(builder, specs, "s", BINARY, LogicalTypeAnnotation.stringType(), numStrCols);

        MessageType schema = builder.named("random_test");
        List<String> columns = schema.getFields().stream().map(Type::getName).toList();

        ParquetProperties.WriterVersion version = randomFrom(
            ParquetProperties.WriterVersion.PARQUET_1_0,
            ParquetProperties.WriterVersion.PARQUET_2_0
        );
        CompressionCodecName codec = randomFrom(
            CompressionCodecName.UNCOMPRESSED,
            CompressionCodecName.SNAPPY,
            CompressionCodecName.ZSTD,
            CompressionCodecName.GZIP,
            CompressionCodecName.LZ4_RAW,
            CompressionCodecName.LZ4
        );

        byte[] data = writeTestFile(version, codec, schema, numRows, (group, row) -> {
            for (ColSpec spec : specs) {
                if (spec.optional && row % spec.nullFreq == 0) {
                    continue;
                }
                switch (spec.type) {
                    case INT32 -> group.append(spec.name, row * spec.seed);
                    case INT64 -> group.append(spec.name, (long) row * spec.seed);
                    case DOUBLE -> group.append(spec.name, row * spec.seed * 0.1);
                    case BOOLEAN -> group.append(spec.name, (row + spec.seed) % 3 == 0);
                    case BINARY -> group.append(spec.name, spec.name + "_" + row);
                    default -> throw new IllegalStateException("unexpected type: " + spec.type);
                }
            }
        });

        assertOptimizedMatchesBaseline(data, columns);
    }

    public void testCompressedUniqueStringsAcrossPages() throws IOException {
        // PARQUET_1_0 PLAIN aliases the reused dest. Fixed-width values keep page uncompressed
        // sizes equal so dest is reused rather than grown (a grow would leave the old array
        // alive and hide a missing copy-out). PARQUET_2_0 DELTA_BYTE_ARRAY copies the page in
        // initDecoders, so it would not catch a missing copy-out. Loop every dest-reuse codec:
        // a destLen vs dest.length bug is codec-specific (Zstd).
        for (CompressionCodecName codec : new CompressionCodecName[] {
            CompressionCodecName.SNAPPY,
            CompressionCodecName.ZSTD,
            CompressionCodecName.GZIP,
            CompressionCodecName.LZ4_RAW }) {
            assertCompressedUniqueStringsAcrossPages(codec);
        }
    }

    private void assertCompressedUniqueStringsAcrossPages(CompressionCodecName codec) throws IOException {
        int rows = 200;
        int batchSize = 128;
        MessageType schema = Types.buildMessage()
            .required(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("req")
            .optional(BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("opt")
            .named("unique_str_reuse");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(codecFactory)
                .withType(schema)
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
                .withCompressionCodec(codec)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64L * 1024 * 1024)
                .withPageSize(64)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = groupFactory.newGroup().append("req", String.format(Locale.ROOT, "req_%05d", i));
                if (i % 7 != 0) {
                    g.append("opt", String.format(Locale.ROOT, "opt_%05d", i));
                }
                writer.write(g);
            }
        }
        byte[] data = out.toByteArray();
        try (ParquetFileReader parquetReader = openReader(data)) {
            OffsetIndex oi = parquetReader.readOffsetIndex(parquetReader.getRowGroups().getFirst().getColumns().getFirst());
            assertNotNull(codec + " column must have an offset index", oi);
            assertTrue(codec + " need ≥2 data pages so dest reuse can clobber", oi.getPageCount() >= 2);
            assertTrue(codec + " batch must span page 0", batchSize > oi.getFirstRowIndex(1));
        }
        List<String> columns = List.of("req", "opt");
        List<Page> pages = readAll(new ParquetFormatReader(blockFactory), data, columns, batchSize);
        try {
            assertEquals(codec + " first batch", batchSize, pages.getFirst().getPositionCount());
            int pos = 0;
            for (Page page : pages) {
                BytesRefBlock req = (BytesRefBlock) page.getBlock(0);
                BytesRefBlock opt = (BytesRefBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    assertBytesRefAt(req, i, String.format(Locale.ROOT, "req_%05d", pos));
                    if (pos % 7 == 0) {
                        assertTrue(codec + " opt null@" + pos, opt.isNull(i));
                    } else {
                        assertBytesRefAt(opt, i, String.format(Locale.ROOT, "opt_%05d", pos));
                    }
                    pos++;
                }
            }
            assertEquals(codec + " rows", rows, pos);
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
        assertOptimizedMatchesBaseline(data, columns);
    }

    // --- Column spec for randomized tests ---

    private record ColSpec(
        String name,
        org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName type,
        boolean optional,
        int nullFreq,
        int seed
    ) {}

    private void addColumns(
        Types.MessageTypeBuilder builder,
        List<ColSpec> specs,
        String prefix,
        org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName type,
        LogicalTypeAnnotation logicalType,
        int count
    ) {
        for (int i = 0; i < count; i++) {
            boolean optional = randomBoolean();
            String name = prefix + "_" + i;
            var col = optional ? Types.optional(type) : Types.required(type);
            if (logicalType != null) {
                col.as(logicalType);
            }
            builder.addField(col.named(name));
            specs.add(new ColSpec(name, type, optional, optional ? between(2, 7) : 0, between(1, 100)));
        }
    }

    // --- Core comparison logic ---

    private void assertOptimizedMatchesBaseline(byte[] data, List<String> columns) throws IOException {
        List<Page> optimized = readAll(new ParquetFormatReader(blockFactory), data, columns);
        List<Page> baseline = readAll(new ParquetFormatReader(blockFactory).withBaselinePath(), data, columns);

        try {
            assertEquals("page count", baseline.size(), optimized.size());

            int totalRows = 0;
            for (int p = 0; p < baseline.size(); p++) {
                Page opt = optimized.get(p);
                Page base = baseline.get(p);
                assertEquals("position count at page " + p, base.getPositionCount(), opt.getPositionCount());
                assertEquals("block count at page " + p, base.getBlockCount(), opt.getBlockCount());

                for (int col = 0; col < base.getBlockCount(); col++) {
                    assertBlocksEqual(columns.get(col), p, opt.getBlock(col), base.getBlock(col));
                }
                totalRows += opt.getPositionCount();
            }
            assertTrue("expected rows > 0", totalRows > 0);
        } finally {
            optimized.forEach(Page::releaseBlocks);
            baseline.forEach(Page::releaseBlocks);
        }
    }

    // --- Block comparison ---

    private static void assertBlocksEqual(String column, int pageIdx, Block actual, Block expected) {
        String ctx = "[" + column + "] page " + pageIdx;
        assertEquals(ctx + " positions", expected.getPositionCount(), actual.getPositionCount());

        for (int pos = 0; pos < expected.getPositionCount(); pos++) {
            boolean expNull = expected.isNull(pos);
            assertEquals(ctx + " null@" + pos, expNull, actual.isNull(pos));
            if (expNull) continue;

            switch (expected) {
                case IntBlock ei when actual instanceof IntBlock ai -> assertEquals(ctx + "@" + pos, ei.getInt(pos), ai.getInt(pos));
                case LongBlock el when actual instanceof LongBlock al -> assertEquals(ctx + "@" + pos, el.getLong(pos), al.getLong(pos));
                case DoubleBlock ed when actual instanceof DoubleBlock ad -> assertEquals(
                    ctx + "@" + pos,
                    ed.getDouble(pos),
                    ad.getDouble(pos),
                    0.0
                );
                case BooleanBlock eb when actual instanceof BooleanBlock ab -> assertEquals(
                    ctx + "@" + pos,
                    eb.getBoolean(pos),
                    ab.getBoolean(pos)
                );
                case BytesRefBlock exb when actual instanceof BytesRefBlock acb -> assertEquals(
                    ctx + "@" + pos,
                    exb.getBytesRef(pos, new BytesRef()),
                    acb.getBytesRef(pos, new BytesRef())
                );
                default -> fail(
                    ctx + " type mismatch: " + expected.getClass().getSimpleName() + " vs " + actual.getClass().getSimpleName()
                );
            }
        }
    }

    // --- Read helpers ---

    private List<Page> readAll(ParquetFormatReader reader, byte[] data, List<String> columns) throws IOException {
        return readAll(reader, data, columns, BATCH_SIZE);
    }

    private List<Page> readAll(ParquetFormatReader reader, byte[] data, List<String> columns, int batchSize) throws IOException {
        StorageObject so = storageObject(data);
        List<Page> pages = new ArrayList<>();
        try (CloseableIterator<Page> iter = reader.read(so, FormatReadContext.of(columns, batchSize))) {
            while (iter.hasNext()) {
                pages.add(iter.next());
            }
        }
        return pages;
    }

    // --- Fixed row population for the explicit schema ---

    private static void populateFixedRow(Group g, int i) {
        g.append("id", i)
            .append("big_id", (long) i * 100_000L)
            .append("score", i * 1.5)
            .append("weight", (float) (i * 0.1))
            .append("flag", i % 3 == 0)
            .append("name", "row_" + i)
            .append("ts", 1_700_000_000_000L + i * 60_000L);
        if (i % 5 != 0) g.append("opt_int", i * 7);
        if (i % 4 != 0) g.append("opt_long", (long) i * 31);
        if (i % 3 != 0) g.append("opt_double", i * 2.7);
        if (i % 6 != 0) g.append("opt_str", "val_" + (i % 100));
    }

    // --- Parquet file writing ---

    /**
     * At least one cell for every decode arm, because each writes its kept values differently and so leaves the
     * position it skips differently. Not a bijection: the long and double arms each serve two cells, since an
     * unsigned long and a float reach them by a different route.
     */
    private static final MessageType NULLABLE_TYPES_SCHEMA = Types.buildMessage()
        .optional(BOOLEAN)
        .named("opt_bool")
        .optional(INT32)
        .named("opt_int")
        .optional(INT64)
        .named("opt_long")
        .optional(DOUBLE)
        .named("opt_double")
        // An unsigned column sign-flip-encodes or widens each value it keeps, so its write loop is not the one
        // the signed cells above exercise; the slot it leaves for a null is the same slot.
        .optional(INT64)
        .as(LogicalTypeAnnotation.intType(64, false))
        .named("opt_ulong")
        .optional(INT32)
        .as(LogicalTypeAnnotation.intType(32, false))
        .named("opt_uint")
        .optional(FLOAT)
        .named("opt_float")
        .optional(INT64)
        .as(LogicalTypeAnnotation.decimalType(4, 18))
        .named("opt_decimal")
        .optional(INT64)
        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
        .named("opt_datetime")
        .optional(INT64)
        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
        .named("opt_datenanos")
        .optional(BINARY)
        .as(LogicalTypeAnnotation.stringType())
        .named("opt_str")
        .optional(FIXED_LEN_BYTE_ARRAY)
        .length(2)
        .as(LogicalTypeAnnotation.float16Type())
        .named("opt_f16")
        .optional(INT96)
        .named("opt_i96")
        .named("nullable_types_test");

    private static final int DETERMINISM_ROWS = 1024;
    private static final int DETERMINISM_READS = 400;

    /**
     * Reading the same nullable column twice must produce identical bytes. A value array filled only at the
     * positions carrying a value leaves masked positions holding prior memory, which is serialized even though
     * every consumer honours the mask and the results are correct. Asserting on bytes catches that for every
     * element type, not just boolean, where deserialization happens to reject a non-canonical byte. Repeated
     * because any single pair of reads can coincide.
     */
    public void testNullableColumnSerializesDeterministically() throws IOException {
        UninitializedArrays.ensureUnsafeEnabled();
        byte[] data = writeTestFile(
            ParquetProperties.WriterVersion.PARQUET_1_0,
            CompressionCodecName.UNCOMPRESSED,
            NULLABLE_TYPES_SCHEMA,
            DETERMINISM_ROWS,
            (g, r) -> {
                if (r % 5 != 0) {
                    g.append("opt_bool", r % 4 == 0);
                    g.append("opt_int", r);
                    g.append("opt_long", (long) r);
                    g.append("opt_double", r * 1.5);
                    // Values above the signed maxima, so a dropped sign-flip or a sign-extension is visible too.
                    g.append("opt_ulong", Long.MIN_VALUE + r);
                    g.append("opt_uint", Integer.MIN_VALUE + r);
                    g.append("opt_float", r * 0.25f);
                    g.append("opt_decimal", (long) r * 101);
                    g.append("opt_datetime", 1_700_000_000_000L + r);
                    g.append("opt_datenanos", 1_700_000_000_000_000L + r);
                    // Few enough distinct entries that the keyword arm takes its dictionary/ordinals path.
                    g.append("opt_str", "v" + (r % 16));
                    g.append("opt_f16", Binary.fromConstantByteArray(toFloat16Bytes(r * 0.25f)));
                    g.append("opt_i96", new NanoTime(2_451_545, 43_200_000_000_000L + r));
                }
            }
        );
        assertColumnSerializesDeterministically(data, "opt_bool", DataType.BOOLEAN);
        assertColumnSerializesDeterministically(data, "opt_int", DataType.INTEGER);
        assertColumnSerializesDeterministically(data, "opt_long", DataType.LONG);
        assertColumnSerializesDeterministically(data, "opt_double", DataType.DOUBLE);
        assertColumnSerializesDeterministically(data, "opt_ulong", DataType.UNSIGNED_LONG);
        assertColumnSerializesDeterministically(data, "opt_uint", DataType.LONG);
        assertColumnSerializesDeterministically(data, "opt_float", DataType.DOUBLE);
        assertColumnSerializesDeterministically(data, "opt_decimal", DataType.DOUBLE);
        assertColumnSerializesDeterministically(data, "opt_datetime", DataType.DATETIME);
        assertColumnSerializesDeterministically(data, "opt_datenanos", DataType.DATE_NANOS);
        assertColumnSerializesDeterministically(data, "opt_str", DataType.KEYWORD);
        assertColumnSerializesDeterministically(data, "opt_f16", DataType.DOUBLE);
        assertColumnSerializesDeterministically(data, "opt_i96", DataType.DATETIME);
    }

    private void assertColumnSerializesDeterministically(byte[] data, String column, DataType dataType) throws IOException {
        byte[] expected = null;
        for (int read = 0; read < DETERMINISM_READS; read++) {
            try (Block block = fullRead(data, column, dataType)) {
                // One batch is one data page, not the row group; a fresh reader starts at row 0, so position p is row p.
                int positions = block.getPositionCount();
                assertThat(column + " read nothing", positions, greaterThan(0));
                for (int p = 0; p < positions; p++) {
                    boolean isNull = p % 5 == 0;
                    assertEquals(column + " null at " + p, isNull, block.isNull(p));
                    if (isNull) {
                        // Comparing reads can only false-pass: memory that happens to be reproducible agrees
                        // with itself. Read the masked element itself, which is deterministic when zeroed.
                        assertMaskedPositionIsDefined(column, dataType, block, p);
                    }
                }
                byte[] actual = serializedBytes(block);
                if (expected == null) {
                    expected = actual;
                } else {
                    assertArrayEquals(column + " serialized form changed on read " + read, expected, actual);
                }
            }
        }
    }

    /**
     * The backing element at a masked position, read directly. Single-valued here, so the position indexes the
     * array. A bytes column keeps its values in a {@link org.apache.lucene.util.BytesRef} array rather than a
     * primitive one, so there is no slot to read and the byte comparison is the only oracle for it.
     */
    private static void assertMaskedPositionIsDefined(String column, DataType dataType, Block block, int p) {
        String where = column + " masked position " + p;
        assertEquals(where + " must index the array directly", p, block.getFirstValueIndex(p));
        if (block instanceof BooleanBlock b) {
            assertFalse(where, b.getBoolean(p));
        } else if (block instanceof IntBlock b) {
            assertEquals(where, 0, b.getInt(p));
        } else if (block instanceof LongBlock b) {
            // An unsigned column sign-flip-encodes its whole batch after decoding, masked positions included,
            // so a defined zero arrives here as the encoding of zero rather than as zero.
            long expected = dataType == DataType.UNSIGNED_LONG ? ParquetColumnDecoding.encodeUnsignedLong(0L) : 0L;
            assertEquals(where, expected, b.getLong(p));
        } else if (block instanceof DoubleBlock b) {
            assertEquals(where, 0.0, b.getDouble(p), 0.0);
        }
    }

    /** Little-endian IEEE half, the layout a Parquet FLOAT16 column stores. */
    private static byte[] toFloat16Bytes(float value) {
        short half = Float.floatToFloat16(value);
        return new byte[] { (byte) (half & 0xFF), (byte) ((half >> 8) & 0xFF) };
    }

    /** Serialized bytes, copied out before close returns the stream's pages to the recycler. */
    private static byte[] serializedBytes(Block block) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            Block.writeTypedBlock(block, out);
            return BytesReference.toBytes(out.bytes());
        }
    }

    /** Reads {@code column} as a single full batch through a fresh reader. The caller owns the block. */
    private Block fullRead(byte[] data, String column, DataType dataType) throws IOException {
        try (ParquetFileReader reader = openReader(data)) {
            BlockMetaData block = reader.getRowGroups().getFirst();
            MessageType schema = reader.getFileMetaData().getSchema();
            ColumnDescriptor desc = schema.getColumnDescription(new String[] { column });
            ColumnInfo info = new ColumnInfo(
                desc,
                desc.getPrimitiveType().getPrimitiveTypeName(),
                dataType,
                desc.getMaxDefinitionLevel(),
                desc.getMaxRepetitionLevel(),
                desc.getPrimitiveType().getLogicalTypeAnnotation()
            );
            PageReadStore store = reader.readNextRowGroup();
            assertNotNull(store);
            int rgRows = Math.toIntExact(block.getRowCount());
            try (PageColumnReader pcr = new PageColumnReader(store.getPageReader(desc), desc, info, RowRanges.all(rgRows))) {
                return pcr.readBatch(rgRows, blockFactory);
            }
        }
    }

    private byte[] writeTestFile(
        ParquetProperties.WriterVersion version,
        CompressionCodecName codec,
        MessageType schema,
        int numRows,
        BiConsumer<Group, Integer> rowPopulator
    ) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(LegacyLz4HadoopFramedCodecFactory.forCodec(codec))
                .withType(schema)
                .withWriterVersion(version)
                .withCompressionCodec(codec)
                .withRowGroupSize(4096)
                .withPageSize(512)
                .build()
        ) {
            for (int i = 0; i < numRows; i++) {
                Group g = factory.newGroup();
                rowPopulator.accept(g, i);
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    // --- In-memory Parquet infrastructure ---

    private static StorageObject storageObject(byte[] data) {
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
                return StoragePath.of("memory://correctness_test.parquet");
            }
        };
    }

    private static OutputFile outputFile(ByteArrayOutputStream out) {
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
                return "memory://correctness_test.parquet";
            }
        };
    }
}
