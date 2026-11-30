/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedRead;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A dataset's nested reads through the operator factory: refused before any file is opened by a reader, or a source, that
 * cannot honour them, and otherwise handed to the reader and carried out of the source on every read path.
 */
public class AsyncExternalSourceOperatorFactoryNestedReadTests extends ESTestCase {

    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    private static final List<NestedRead> ITEMS = List.of(new NestedRead("items", List.of(new NestedRead.Leaf("sku", DataType.KEYWORD))));

    /** A reader that does not say it honours nested reads would return pages without their blocks, so it is refused. */
    public void testReaderWithoutNestedReadsRefused() {
        FormatReader reader = reader("csv", false);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder(reader).nestedReads(ITEMS).build());
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND over a dataset is not supported for the [csv] format"));
        // The same reader serves a read without them
        builder(reader).build();
        builder(reader("parquet", true)).nestedReads(ITEMS).build();
    }

    /**
     * The compression wrapper hands the read context to the reader it wraps unchanged, so it honours nested reads exactly
     * when that reader does.
     */
    public void testCompressionWrapperAnswersAsItsReader() {
        for (boolean supports : new boolean[] { true, false }) {
            FormatReader wrapped = new CompressionDelegatingFormatReader(reader("inner", supports), new GzipDecompressionCodec());
            assertThat(wrapped.supportsNestedRead(), equalTo(supports));
        }
    }

    /** Only the file source hands nested reads to a format reader; any other source is refused them. */
    public void testNonFileSourceRefused() {
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(Map.of(), Map.of("legacy", context -> null), Runnable::run);
        SourceOperatorContext context = SourceOperatorContext.builder()
            .sourceType("legacy")
            .path(StoragePath.of("s3://bucket/data.parquet"))
            .batchSize(10)
            .executor(Runnable::run)
            .nestedReads(ITEMS)
            .build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> registry.factory(context));
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND over a dataset cannot be read through the [legacy] source"));
    }

    /** Every read path the factory can take for a file source. */
    private enum ReadPath {
        /** One object, no list of files nor splits, read on the executor. */
        SINGLE_OBJECT_SYNC,
        /** One object, read through the reader's own asynchronous read. */
        SINGLE_OBJECT_NATIVE_ASYNC,
        /** A resolved list of files, each read whole. */
        MULTI_FILE,
        /** Splits, each read whole by a reader that cannot read a range. */
        SLICE_QUEUE,
        /** Splits, each read as a range by a range-aware reader, which could also batch them. */
        SLICE_QUEUE_RANGE
    }

    /**
     * On every read path the reader is handed the nested reads, and the blocks it emits for them come out of the source
     * after the columns, through the schema adapter where the path has one and through the partition-column injector.
     * The range-aware reader also offers a batch read, which would take no nested reads, so it must not be used.
     */
    public void testEveryReadPathCarriesNestedReads() throws Exception {
        for (ReadPath readPath : ReadPath.values()) {
            RecordingReader reader = readPath == ReadPath.SLICE_QUEUE_RANGE
                ? new RecordingRangeReader()
                : new RecordingReader(readPath == ReadPath.SINGLE_OBJECT_NATIVE_ASYNC);
            StoragePath path = StoragePath.of("s3://bucket/data/f1.parquet");
            Attribute a = new FieldAttribute(
                Source.EMPTY,
                "a",
                new EsField("a", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
            );
            Attribute year = new ReferenceAttribute(Source.EMPTY, "year", DataType.INTEGER);
            Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
                path,
                new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(a)), new ColumnMapping(new int[] { 0 }, null), null)
            );
            AsyncExternalSourceOperatorFactory.Builder builder = AsyncExternalSourceOperatorFactory.builder(
                new StubStorageProvider(),
                reader,
                path,
                List.of(a, year),
                100,
                10,
                Runnable::run
            ).partitionColumnNames(Set.of("year")).partitionValues(Map.of("year", 2024)).nestedReads(ITEMS);
            switch (readPath) {
                case MULTI_FILE -> builder.fileList(
                    GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://bucket/data/*.parquet")
                ).schemaMap(schemaMap);
                case SLICE_QUEUE, SLICE_QUEUE_RANGE -> builder.sliceQueue(
                    new ExternalSliceQueue(
                        List.of(new FileSplit("test", path, 0, 100, "parquet", Map.of(FileSplitProvider.LAST_SPLIT_KEY, "true"), Map.of()))
                    )
                ).schemaMap(schemaMap);
                default -> {
                }
            }
            AsyncExternalSourceOperatorFactory factory = builder.build();
            DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null);
            List<Page> pages = new ArrayList<>();
            try (SourceOperator operator = factory.get(driverContext)) {
                while (operator.isFinished() == false) {
                    Page page = operator.getOutput();
                    if (page != null) {
                        pages.add(page);
                    }
                }
                assertThat(readPath.toString(), reader.seen, equalTo(List.of(ITEMS)));
                assertThat(readPath.toString(), pages.size(), equalTo(1));
                Page page = pages.getFirst();
                assertThat(readPath.toString(), page.getBlockCount(), equalTo(2 + NestedRead.blocks(ITEMS)));
                assertThat(readPath.toString(), ((IntBlock) page.getBlock(0)).getInt(1), equalTo(101));
                for (int b = 2; b < page.getBlockCount(); b++) {
                    assertThat(readPath + " block " + b, ((IntBlock) page.getBlock(b)).getInt(1), equalTo(1000 * (b - 1) + 1));
                }
            } finally {
                for (Page page : pages) {
                    page.releaseBlocks();
                }
            }
        }
    }

    /**
     * Emits one page of two rows: an IntBlock {@code 100+i} per projected column, then, for the nested reads, one
     * IntBlock per block they take, {@code 1000*k+i} for the k-th. Records the nested reads each read was handed.
     */
    private static class RecordingReader implements NoConfigFormatReader {
        final List<List<NestedRead>> seen = Collections.synchronizedList(new ArrayList<>());
        private final boolean nativeAsync;

        RecordingReader(boolean nativeAsync) {
            this.nativeAsync = nativeAsync;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            return page(context.projectedColumns(), context.nestedReads());
        }

        CloseableIterator<Page> page(List<String> projected, List<NestedRead> reads) {
            seen.add(reads);
            int nested = NestedRead.blocks(reads);
            Block[] blocks = new Block[projected.size() + nested];
            for (int b = 0; b < blocks.length; b++) {
                int base = b < projected.size() ? 100 : 1000 * (b - projected.size() + 1);
                blocks[b] = BLOCK_FACTORY.newIntArrayVector(new int[] { base, base + 1 }, 2).asBlock();
            }
            Iterator<Page> pages = List.of(new Page(2, blocks)).iterator();
            return new CloseableIterator<>() {
                @Override
                public boolean hasNext() {
                    return pages.hasNext();
                }

                @Override
                public Page next() {
                    return pages.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public boolean supportsNestedRead() {
            return true;
        }

        @Override
        public boolean supportsNativeAsync() {
            return nativeAsync;
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String formatName() {
            return "recording";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".parquet");
        }

        @Override
        public void close() {}
    }

    /** As {@link RecordingReader}, reading ranges, and offering a batch read that must not be taken. */
    private static final class RecordingRangeReader extends RecordingReader implements RangeAwareFormatReader {
        RecordingRangeReader() {
            super(false);
        }

        @Override
        public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
            return page(context.projectedColumns(), context.nestedReads());
        }

        @Override
        public List<SplitRange> discoverSplitRanges(StorageObject object) {
            return List.of();
        }

        @Override
        public boolean supportsBatchRead() {
            return true;
        }

        @Override
        public CloseableIterator<Page> readAll(List<SplitRef> splits, List<String> projectedColumns, int batchSize) {
            throw new AssertionError("the batch read takes no nested reads");
        }
    }

    /** Fabricates an object for any path. */
    private static final class StubStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new StubStorageObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new StubStorageObject(path);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(StoragePath path) {
            return true;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    private static final class StubStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;

        StubStorageObject(StoragePath path) {
            this.path = path;
        }

        @Override
        public InputStream newStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long length() {
            return 100;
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
            return path;
        }
    }

    private static FormatReader reader(String name, boolean supportsNestedRead) {
        FormatReader reader = mock(FormatReader.class);
        when(reader.formatName()).thenReturn(name);
        when(reader.defaultErrorPolicy()).thenReturn(ErrorPolicy.STRICT);
        when(reader.supportsNestedRead()).thenReturn(supportsNestedRead);
        return reader;
    }

    private static AsyncExternalSourceOperatorFactory.Builder builder(FormatReader reader) {
        List<Attribute> attributes = List.of(new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG));
        return AsyncExternalSourceOperatorFactory.builder(
            mock(StorageProvider.class),
            reader,
            StoragePath.of("s3://bucket/data.parquet"),
            attributes,
            100,
            10,
            Runnable::run
        );
    }
}
