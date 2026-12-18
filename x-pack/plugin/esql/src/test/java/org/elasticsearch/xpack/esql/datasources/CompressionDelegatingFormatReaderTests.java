/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import net.jpountz.lz4.LZ4FrameOutputStream;

import com.github.luben.zstd.ZstdOutputStream;

import org.apache.commons.compress.compressors.bzip2.BZip2CompressorOutputStream;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.brotli.BrotliDecompressionCodec;
import org.elasticsearch.xpack.esql.datasource.bzip2.Bzip2DecompressionCodec;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDecompressionCodec;
import org.elasticsearch.xpack.esql.datasource.lz4.Lz4DecompressionCodec;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonFormatReader;
import org.elasticsearch.xpack.esql.datasource.snappy.SnappyDecompressionCodec;
import org.elasticsearch.xpack.esql.datasource.zstd.ZstdDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedFilter;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.hamcrest.Matchers;
import org.junit.Before;
import org.xerial.snappy.SnappyFramedOutputStream;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.zip.GZIPOutputStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.itemsWithQty;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Unit tests for {@link CompressionDelegatingFormatReader}.
 */
public class CompressionDelegatingFormatReaderTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void setUpBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    private static final byte[] CSV_CONTENT = "a:keyword,b:integer\nfoo,1\nbar,2".getBytes(StandardCharsets.UTF_8);

    // printf 'a:keyword,b:integer\nfoo,1\nbar,2' | brotli -1 | base64
    private static final String CSV_CONTENT_BROTLI_BASE64 = "Dw+AYTprZXl3b3JkLGI6aW50ZWdlcgpmb28sMQpiYXIsMgM=";

    public void testDelegatesMetadataAndReadGzip() throws IOException {
        assertDelegatesMetadataAndRead(gzip(CSV_CONTENT), "file:///data.csv.gz", new GzipDecompressionCodec());
    }

    public void testDelegatesMetadataAndReadZstd() throws IOException {
        assertDelegatesMetadataAndRead(zstd(CSV_CONTENT), "file:///data.csv.zst", new ZstdDecompressionCodec());
    }

    public void testDelegatesMetadataAndReadBzip2() throws IOException {
        assertDelegatesMetadataAndRead(
            bzip2(CSV_CONTENT),
            "file:///data.csv.bz2",
            new Bzip2DecompressionCodec(EsExecutors.DIRECT_EXECUTOR_SERVICE)
        );
    }

    public void testDelegatesMetadataAndReadLz4() throws IOException {
        assertDelegatesMetadataAndRead(lz4(CSV_CONTENT), "file:///data.csv.lz4", new Lz4DecompressionCodec());
    }

    public void testDelegatesMetadataAndReadSnappy() throws IOException {
        assertDelegatesMetadataAndRead(snappy(CSV_CONTENT), "file:///data.csv.snappy", new SnappyDecompressionCodec());
    }

    public void testDelegatesMetadataAndReadBrotli() throws IOException {
        byte[] brotliCompressed = Base64.getDecoder().decode(CSV_CONTENT_BROTLI_BASE64);
        BrotliDecompressionCodec codec = new BrotliDecompressionCodec();
        try (InputStream decompressed = codec.decompress(new ByteArrayInputStream(brotliCompressed))) {
            assertArrayEquals("pre-compressed brotli blob is stale", CSV_CONTENT, decompressed.readAllBytes());
        }
        assertDelegatesMetadataAndRead(brotliCompressed, "file:///data.csv.br", codec);
    }

    /**
     * Public #158214: gzip NDJSON {@code FROM x | LIMIT 5} closes the iterator after a few rows.
     * That close must abort the raw GET rather than drain it.
     */
    public void testGzipNdJsonRowLimitCloseDoesNotDrain() throws IOException {
        StringBuilder ndjson = new StringBuilder();
        for (int i = 0; i < 200_000; i++) {
            ndjson.append("{\"id\":").append(i).append(",\"name\":\"n_").append(i).append("\"}\n");
        }
        byte[] compressed = gzip(ndjson.toString().getBytes(StandardCharsets.UTF_8));
        assertThat(compressed.length, Matchers.greaterThan(100_000));

        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(compressed, tracking, StoragePath.of("s3://bucket/data.ndjson.gz"));

        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("name", DataType.KEYWORD, false));
        FormatReader reader = new CompressionDelegatingFormatReader(
            new NdJsonFormatReader(Settings.EMPTY, blockFactory, schema),
            new GzipDecompressionCodec()
        );
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(List.of("id", "name"))
            .batchSize(100)
            .rowLimit(5)
            .readSchema(schema)
            .errorPolicy(ErrorPolicy.STRICT)
            .build();

        try (CloseableIterator<Page> it = reader.read(object, context)) {
            assertTrue(it.hasNext());
            Page page = it.next();
            try {
                assertThat(page.getPositionCount(), Matchers.greaterThan(0));
            } finally {
                page.releaseBlocks();
            }
        }

        assertTrue("gzip NDJSON LIMIT close must abort the raw GET", tracking.aborted.get());
        assertThat(
            "LIMIT close must not drain the gzip GET; consumed " + tracking.bytesConsumed.get() + " of " + compressed.length,
            tracking.bytesConsumed.get(),
            Matchers.lessThan((long) compressed.length / 2)
        );
    }

    /**
     * The header binding of a mixed-version cluster reaches the wrapped reader: a compressed headered file binds an
     * inferred schema by position exactly like the plain file, not by name.
     */
    public void testHeaderBindingByProvenanceReachesTheWrappedReader() throws IOException {
        byte[] compressed = gzip("b,a\n2,1\n".getBytes(StandardCharsets.UTF_8));
        StorageObject object = DrainSimulatingStorageObject.create(
            compressed,
            new DrainSimulatingStorageObject.Tracking(),
            StoragePath.of("s3://bucket/data.csv.gz")
        );
        List<DatasetField> schema = List.of(datasetColumn("a", DataType.KEYWORD, false), datasetColumn("b", DataType.KEYWORD, false));
        FormatReader reader = new CompressionDelegatingFormatReader(new CsvFormatReader(blockFactory), new GzipDecompressionCodec())
            .withHeaderBindingByProvenance(true);
        assertThat(reader, Matchers.instanceOf(CompressionDelegatingFormatReader.class));

        try (CloseableIterator<Page> it = reader.read(object, FormatReadContext.builder().batchSize(10).readSchema(schema).build())) {
            Page page = it.next();
            try {
                assertEquals("2", ((BytesRefBlock) page.getBlock(0)).getBytesRef(0, new BytesRef()).utf8ToString());
                assertEquals("1", ((BytesRefBlock) page.getBlock(1)).getBytesRef(0, new BytesRef()).utf8ToString());
            } finally {
                page.releaseBlocks();
            }
        }
    }

    /**
     * Same drain contract as NDJSON: CSV gzip iterator close after a small {@code rowLimit}
     * must abort, not drain, the compressed GET.
     */
    public void testGzipCsvRowLimitCloseDoesNotDrain() throws IOException {
        StringBuilder csv = new StringBuilder("id:long,name:keyword\n");
        for (int i = 0; i < 200_000; i++) {
            csv.append(i).append(",n_").append(i).append('\n');
        }
        byte[] compressed = gzip(csv.toString().getBytes(StandardCharsets.UTF_8));
        assertThat(compressed.length, Matchers.greaterThan(100_000));

        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(compressed, tracking, StoragePath.of("s3://bucket/data.csv.gz"));

        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("name", DataType.KEYWORD, false));
        FormatReader reader = new CompressionDelegatingFormatReader(new CsvFormatReader(blockFactory), new GzipDecompressionCodec());
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(List.of("id", "name"))
            .batchSize(100)
            .rowLimit(5)
            .readSchema(schema)
            .errorPolicy(ErrorPolicy.STRICT)
            .build();

        try (CloseableIterator<Page> it = reader.read(object, context)) {
            assertTrue(it.hasNext());
            Page page = it.next();
            try {
                assertThat(page.getPositionCount(), Matchers.greaterThan(0));
            } finally {
                page.releaseBlocks();
            }
        }

        assertTrue("gzip CSV LIMIT close must abort the raw GET", tracking.aborted.get());
        assertThat(
            "LIMIT close must not drain the gzip GET; consumed " + tracking.bytesConsumed.get() + " of " + compressed.length,
            tracking.bytesConsumed.get(),
            Matchers.lessThan((long) compressed.length / 2)
        );
    }

    public void testUncompressedNdJsonRowLimitCloseDoesNotDrain() throws IOException {
        // NdJsonPageIterator slurps objects whose length() is at most 16 MiB. Advertise a length
        // above that so LIMIT close still has leftover GET bytes, without a 16 MiB test blob.
        byte[] payload = repeatingNdJson(DecompressingStorageObject.MAX_TRAILING_DRAIN_BYTES * 4);
        assertUncompressedRowLimitDoesNotDrain(
            payload,
            StoragePath.of("s3://bucket/data.ndjson"),
            new NdJsonFormatReader(Settings.EMPTY, blockFactory, idNameSchema()),
            16 * 1024 * 1024 + 1L
        );
    }

    public void testUncompressedCsvRowLimitCloseDoesNotDrain() throws IOException {
        assertUncompressedRowLimitDoesNotDrain(
            largeCsvOrTsv(','),
            StoragePath.of("s3://bucket/data.csv"),
            new CsvFormatReader(blockFactory)
        );
    }

    public void testUncompressedTsvRowLimitCloseDoesNotDrain() throws IOException {
        assertUncompressedRowLimitDoesNotDrain(
            largeCsvOrTsv('\t'),
            StoragePath.of("s3://bucket/data.tsv"),
            new CsvFormatReader(blockFactory).withConfig(Map.of("delimiter", "\t"))
        );
    }

    private void assertUncompressedRowLimitDoesNotDrain(byte[] payload, StoragePath path, FormatReader reader) throws IOException {
        assertUncompressedRowLimitDoesNotDrain(payload, path, reader, payload.length);
    }

    private void assertUncompressedRowLimitDoesNotDrain(byte[] payload, StoragePath path, FormatReader reader, long advertisedLength)
        throws IOException {
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = productionStack(DrainSimulatingStorageObject.create(payload, tracking, path), advertisedLength);
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(List.of("id", "name"))
            .batchSize(100)
            .rowLimit(5)
            .readSchema(idNameSchema())
            .errorPolicy(ErrorPolicy.STRICT)
            .build();

        try (CloseableIterator<Page> it = reader.read(object, context)) {
            assertTrue(it.hasNext());
            Page page = it.next();
            try {
                assertThat(page.getPositionCount(), Matchers.greaterThan(0));
            } finally {
                page.releaseBlocks();
            }
        }

        assertTrue("uncompressed LIMIT close must abort the raw GET", tracking.aborted.get());
        assertThat(
            "LIMIT close must not drain the GET; consumed " + tracking.bytesConsumed.get() + " of " + payload.length,
            tracking.bytesConsumed.get(),
            Matchers.lessThan((long) payload.length / 2)
        );
    }

    private static List<DatasetField> idNameSchema() {
        return List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("name", DataType.KEYWORD, false));
    }

    private static byte[] largeCsvOrTsv(char delimiter) {
        StringBuilder body = new StringBuilder("id:long");
        body.append(delimiter).append("name:keyword\n");
        for (int i = 0; i < 200_000; i++) {
            body.append(i).append(delimiter).append('n').append('_').append(i).append('\n');
        }
        byte[] payload = body.toString().getBytes(StandardCharsets.UTF_8);
        assertThat(payload.length, Matchers.greaterThan(100_000));
        return payload;
    }

    /**
     * Repeating one-line NDJSON until {@code length} bytes.
     */
    private static byte[] repeatingNdJson(int length) {
        byte[] line = "{\"id\":1,\"name\":\"n\"}\n".getBytes(StandardCharsets.UTF_8);
        byte[] payload = new byte[length];
        for (int i = 0; i < payload.length; i += line.length) {
            System.arraycopy(line, 0, payload, i, Math.min(line.length, payload.length - i));
        }
        return payload;
    }

    private static StorageObject productionStack(StorageObject fixture, long length) {
        return new QueryBudgetedStorageObject(
            new ConcurrencyLimitedStorageObject(
                new RetryableStorageObject(new RangeStorageObject(fixture, 0, length), new RetryPolicy(3, 1, 10)),
                new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(4, false))
            ),
            new QueryConcurrencyBudget(4, 60_000L, null)
        );
    }

    /**
     * A later split of a compressed headered file gets its header columns from the decompressed bytes: the wrapper
     * hands the inner reader the file decompressed from its first byte, whether the codec streams or splits.
     */
    public void testFileHeaderColumnsAreReadThroughTheCodec() throws IOException {
        byte[] csv = "id,city,name\n3,tokyo,bob\n".getBytes(StandardCharsets.UTF_8);
        FormatReader gz = new CompressionDelegatingFormatReader(new CsvFormatReader(blockFactory), new GzipDecompressionCodec());
        assertEquals(
            List.of("id", "city", "name"),
            gz.fileHeaderColumns(new BytesStorageObject(gzip(csv), StoragePath.of("file:///a.csv.gz")))
        );
        FormatReader bz2 = new CompressionDelegatingFormatReader(
            new CsvFormatReader(blockFactory),
            new Bzip2DecompressionCodec(EsExecutors.DIRECT_EXECUTOR_SERVICE)
        );
        assertEquals(
            List.of("id", "city", "name"),
            bz2.fileHeaderColumns(new BytesStorageObject(bzip2(csv), StoragePath.of("file:///a.csv.bz2")))
        );
        assertTrue("the header setting is forwarded", gz.readsHeaderLine());
        FormatReader headerless = new CompressionDelegatingFormatReader(
            new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", false)),
            new GzipDecompressionCodec()
        );
        assertFalse(headerless.readsHeaderLine());
        assertNull(
            "a headerless file has no header line to deliver",
            headerless.fileHeaderColumns(new BytesStorageObject(gzip(csv), StoragePath.of("file:///a.csv.gz")))
        );
    }

    /** Reading the header of a large compressed file aborts the raw GET instead of draining it. */
    public void testFileHeaderColumnsDoesNotDrainACompressedFile() throws IOException {
        StringBuilder csv = new StringBuilder("id,name\n");
        for (int i = 0; i < 200_000; i++) {
            csv.append(i).append(",n_").append(i).append('\n');
        }
        byte[] compressed = gzip(csv.toString().getBytes(StandardCharsets.UTF_8));
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(compressed, tracking, StoragePath.of("s3://bucket/data.csv.gz"));
        FormatReader reader = new CompressionDelegatingFormatReader(new CsvFormatReader(blockFactory), new GzipDecompressionCodec());

        assertEquals(List.of("id", "name"), reader.fileHeaderColumns(object));
        assertTrue("reading the header must abort the raw GET", tracking.aborted.get());
        assertThat(
            "reading the header must not drain the GET; consumed " + tracking.bytesConsumed.get() + " of " + compressed.length,
            tracking.bytesConsumed.get(),
            Matchers.lessThan((long) compressed.length / 2)
        );
    }

    private void assertDelegatesMetadataAndRead(byte[] compressed, String path, DecompressionCodec codec) throws IOException {
        StorageObject rawObject = new BytesStorageObject(compressed, StoragePath.of(path));

        FormatReader innerReader = new CapturingFormatReader();
        FormatReader delegating = new CompressionDelegatingFormatReader(innerReader, codec);

        SourceMetadata meta = delegating.metadata(rawObject);
        assertNotNull(meta);
        assertTrue(((CapturingFormatReader) innerReader).metadataCalled);

        try (CloseableIterator<Page> it = delegating.read(rawObject, List.of("a", "b"), 100)) {
            assertFalse(it.hasNext());
        }
        assertTrue(((CapturingFormatReader) innerReader).readCalled);
    }

    public void testFormatNameAndExtensionsDelegated() {
        FormatReader innerReader = new NoConfigFormatReader() {

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return emptyIterator();
            }

            @Override
            public String formatName() {
                return "csv";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".csv", ".tsv");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
        DecompressionCodec codec = mockCodec();
        FormatReader delegating = new CompressionDelegatingFormatReader(innerReader, codec);

        assertEquals("csv", delegating.formatName());
        assertEquals(List.of(".csv", ".tsv"), delegating.fileExtensions());
    }

    public void testNullInnerThrows() {
        DecompressionCodec codec = mockCodec();
        expectThrows(QlIllegalArgumentException.class, () -> new CompressionDelegatingFormatReader(null, codec));
    }

    public void testNullCodecThrows() {
        FormatReader inner = new CapturingFormatReader();
        expectThrows(QlIllegalArgumentException.class, () -> new CompressionDelegatingFormatReader(inner, null));
    }

    public void testCloseDoesNotCloseInnerReader() throws Exception {
        CountingCloseReader inner = new CountingCloseReader();
        FormatReader delegating = new CompressionDelegatingFormatReader(inner, mockCodec());
        delegating.close();
        assertEquals(0, inner.closes);
        delegating.close();
        assertEquals(0, inner.closes);
    }

    public void testUnwrapReturnsInnerReader() {
        FormatReader inner = new CapturingFormatReader();
        DecompressionCodec codec = mockCodec();
        CompressionDelegatingFormatReader delegating = new CompressionDelegatingFormatReader(inner, codec);

        assertSame(inner, delegating.unwrap());
        assertSame(codec, delegating.codec());
    }

    public void testUnwrapPreservedThroughWithConfig() {
        FormatReader inner = new CapturingFormatReader();
        DecompressionCodec codec = mockCodec();
        CompressionDelegatingFormatReader delegating = new CompressionDelegatingFormatReader(inner, codec);

        FormatReader configured = delegating.withConfig(Map.of());
        assertSame(delegating, configured);

        if (configured instanceof CompressionDelegatingFormatReader cdr) {
            assertSame(inner, cdr.unwrap());
            assertSame(codec, cdr.codec());
        }
    }

    private static byte[] gzip(byte[] input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {
            gzipOut.write(input);
        }
        return baos.toByteArray();
    }

    private static byte[] zstd(byte[] input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ZstdOutputStream zstdOut = new ZstdOutputStream(baos)) {
            zstdOut.write(input);
        }
        return baos.toByteArray();
    }

    private static byte[] bzip2(byte[] input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (BZip2CompressorOutputStream bz2Out = new BZip2CompressorOutputStream(baos)) {
            bz2Out.write(input);
        }
        return baos.toByteArray();
    }

    private static byte[] lz4(byte[] input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (LZ4FrameOutputStream lz4Out = new LZ4FrameOutputStream(baos)) {
            lz4Out.write(input);
        }
        return baos.toByteArray();
    }

    private static byte[] snappy(byte[] input) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (SnappyFramedOutputStream snappyOut = new SnappyFramedOutputStream(baos)) {
            snappyOut.write(input);
        }
        return baos.toByteArray();
    }

    private static CloseableIterator<Page> emptyIterator() {
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public Page next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {}
        };
    }

    private static DecompressionCodec mockCodec() {
        return new DecompressionCodec() {
            @Override
            public String name() {
                return "mock";
            }

            @Override
            public List<String> extensions() {
                return List.of(".gz");
            }

            @Override
            public InputStream decompress(InputStream raw) {
                return raw;
            }
        };
    }

    private static class CapturingFormatReader implements NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        boolean metadataCalled;
        boolean readCalled;

        @Override
        public SourceMetadata metadata(StorageObject object) throws IOException {
            metadataCalled = true;
            try (InputStream stream = object.newStream()) {
                stream.readAllBytes();
            }
            return new SimpleSourceMetadata(List.of(), "csv", object.path().toString());
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            readCalled = true;
            try (InputStream stream = object.newStream()) {
                stream.readAllBytes();
            }
            return emptyIterator();
        }

        @Override
        public String formatName() {
            return "csv";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".csv", ".tsv");
        }

        @Override
        public void close() {}
    }

    private static final class CountingCloseReader extends CapturingFormatReader {
        int closes;

        @Override
        public void close() {
            closes++;
        }
    }

    private static class BytesStorageObject extends AbstractTestStorageObject {
        private final byte[] data;
        private final StoragePath path;

        BytesStorageObject(byte[] data, StoragePath path) {
            this.data = data;
            this.path = path;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(data, (int) position, (int) length);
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
            return path;
        }
    }

    /**
     * The delegate forwards each wither explicitly, and the SPI defaults return the WRAPPER — so an unforwarded
     * wither is silent: the inner reader is never configured, nothing errors, and only warmth quietly disappears for
     * compressed files. That is exactly how the read-configuration stamp was lost for .csv.gz once. Pin the forward
     * rather than the incident.
     */
    public void testWithReadConfigReachesTheInnerReader() {
        ReadConfigRecordingFormatReader inner = new ReadConfigRecordingFormatReader();
        FormatReader delegating = new CompressionDelegatingFormatReader(inner, new BrotliDecompressionCodec());

        FormatReader configured = delegating.withReadConfig("config-A");

        assertEquals("the inner reader must receive the read configuration", "config-A", inner.lastReadConfig);
        assertThat(
            "and the result must stay wrapped, or the decompression is lost",
            configured,
            instanceOf(CompressionDelegatingFormatReader.class)
        );
        assertNotSame("a configured reader is a new instance, not the original wrapper", delegating, configured);
    }

    public void testWithBlockFactoryReachesTheInnerReader() {
        BlockFactoryRecordingFormatReader inner = new BlockFactoryRecordingFormatReader();
        FormatReader delegating = new CompressionDelegatingFormatReader(inner, new BrotliDecompressionCodec());
        BlockFactory other = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();

        FormatReader configured = delegating.withBlockFactory(other);

        assertNull("the original inner is not mutated; the copy carries the factory", inner.lastFactory);
        assertThat(
            "and the result must stay wrapped, or the decompression is lost",
            configured,
            instanceOf(CompressionDelegatingFormatReader.class)
        );
        assertNotSame("a bound reader is a new instance, not the original wrapper", delegating, configured);
        FormatReader unwrapped = ((CompressionDelegatingFormatReader) configured).unwrap();
        assertThat(unwrapped, instanceOf(BlockFactoryRecordingFormatReader.class));
        assertSame(
            "the wrapper must keep the inner copy, not re-wrap the original node reader",
            other,
            ((BlockFactoryRecordingFormatReader) unwrapped).lastFactory
        );
    }

    public void testWithBlockFactoryIdentityReturnsTheSameWrapper() {
        CsvFormatReader inner = new CsvFormatReader(blockFactory);
        FormatReader delegating = new CompressionDelegatingFormatReader(inner, new BrotliDecompressionCodec());
        assertSame(delegating, delegating.withBlockFactory(null));
        assertSame(delegating, delegating.withBlockFactory(blockFactory));
    }

    public void testSchemaSampleSizeIsForwardedByTheWrapper() {
        FormatReader configured = new CsvFormatReader(blockFactory).withConfig(Map.of("schema_sample_size", 800));
        FormatReader compressed = new CompressionDelegatingFormatReader(configured, new GzipDecompressionCodec());

        assertEquals(200, compressed.withSchemaSampleShare(4).schemaSampleSize());
        assertEquals(
            ExternalSourceSettings.DEFAULT_SCHEMA_SAMPLE_BYTES.getBytes() / 4,
            compressed.withSchemaSampleShare(4).schemaSampleBytes()
        );
    }

    /**
     * Schema inference counts decoded bytes. A small decoded cap on a large .csv.gz ranges the
     * compressed GET and drains that prefix. It does not inflate the rest of the object.
     */
    public void testGzipCsvMetadataStopsAtDecodedByteCap() throws IOException {
        StringBuilder csv = new StringBuilder("id,name,value\n");
        for (int i = 0; i < 200_000; i++) {
            csv.append(i).append(",n_").append(i).append(',').append(i * 1.5).append('\n');
        }
        byte[] plain = csv.toString().getBytes(StandardCharsets.UTF_8);
        byte[] compressed = gzip(plain);
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(compressed, tracking, StoragePath.of("s3://bucket/data.csv.gz"));
        FormatReader reader = new CompressionDelegatingFormatReader(
            new CsvFormatReader(blockFactory).withSchemaSampleBytes(96 * 1024),
            new GzipDecompressionCodec()
        );

        List<DatasetField> compressedSchema = reader.metadata(object).schema();
        List<DatasetField> plainSchema = new CsvFormatReader(blockFactory).withSchemaSampleBytes(96 * 1024)
            .metadata(new ByteArrayStorageObject(StoragePath.of("memory://data.csv"), plain, 0, plain.length))
            .schema();
        assertEquals(plainSchema.size(), compressedSchema.size());
        for (int i = 0; i < plainSchema.size(); i++) {
            assertEquals(plainSchema.get(i).name(), compressedSchema.get(i).name());
            assertEquals(plainSchema.get(i).dataType(), compressedSchema.get(i).dataType());
        }
        assertEquals("a finished gzip sample drains, it does not abort", 0, tracking.abortCalls.get());
        assertTrue(tracking.endOfBodyRead.get());
        assertThat(
            "decoded-byte cap must not read the rest of the gzip; consumed " + tracking.bytesConsumed.get() + " of " + compressed.length,
            tracking.bytesConsumed.get(),
            Matchers.lessThan((long) compressed.length / 2)
        );
    }

    /**
     * Same decoded-byte bound through gzip NDJSON: the compressed GET is a prefix, drained on close.
     */
    public void testGzipNdjsonMetadataStopsAtDecodedByteCap() throws IOException {
        StringBuilder ndjson = new StringBuilder();
        for (int i = 0; i < 200_000; i++) {
            ndjson.append("{\"id\":").append(i).append("}\n");
        }
        byte[] compressed = gzip(ndjson.toString().getBytes(StandardCharsets.UTF_8));
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(compressed, tracking, StoragePath.of("s3://bucket/data.ndjson.gz"));
        FormatReader reader = new CompressionDelegatingFormatReader(
            new NdJsonFormatReader(null, blockFactory, null).withSchemaSampleBytes(96 * 1024),
            new GzipDecompressionCodec()
        );

        reader.metadata(object);
        assertEquals("a finished gzip sample drains, it does not abort", 0, tracking.abortCalls.get());
        assertTrue(tracking.endOfBodyRead.get());
        assertThat(
            "decoded-byte cap must not read the rest of the gzip; consumed " + tracking.bytesConsumed.get() + " of " + compressed.length,
            tracking.bytesConsumed.get(),
            Matchers.lessThan((long) compressed.length / 2)
        );
    }

    /** Records what the wrapper hands down, and returns a distinct instance so the wrapper must re-wrap. */
    private static class ReadConfigRecordingFormatReader implements NoConfigFormatReader {
        String lastReadConfig;

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public FormatReader withReadConfig(String readConfig) {
            ReadConfigRecordingFormatReader configured = new ReadConfigRecordingFormatReader();
            configured.lastReadConfig = readConfig;
            this.lastReadConfig = readConfig;
            return configured;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return new SimpleSourceMetadata(List.of(), "csv", object.path().toString());
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException("not used by this test");
        }

        @Override
        public String formatName() {
            return "csv";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".csv");
        }

        @Override
        public void close() {}
    }

    /** Records the factory the wrapper hands down, and returns a distinct instance so the wrapper must re-wrap. */
    private static class BlockFactoryRecordingFormatReader implements NoConfigFormatReader {
        BlockFactory lastFactory;

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public FormatReader withBlockFactory(BlockFactory blockFactory) {
            BlockFactoryRecordingFormatReader configured = new BlockFactoryRecordingFormatReader();
            configured.lastFactory = blockFactory;
            return configured;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return new SimpleSourceMetadata(List.of(), "csv", object.path().toString());
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException("not used by this test");
        }

        @Override
        public String formatName() {
            return "csv";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".csv");
        }

        @Override
        public void close() {}
    }

    /**
     * The wrapper forwards withExpansion to the reader it wraps. Without that, the interface default would answer and refuse
     * every compressed file of a scan that expands.
     */
    public void testWithExpansionReachesTheInnerReader() {
        ExpansionRecordingFormatReader inner = new ExpansionRecordingFormatReader();
        FormatReader delegating = new CompressionDelegatingFormatReader(inner, new GzipDecompressionCodec());
        DatasetField items = itemsWithQty(DataType.LONG);

        FormatReader configured = delegating.withExpansion(List.of(items));

        assertThat(
            "the result must stay wrapped, or the decompression is lost",
            configured,
            instanceOf(CompressionDelegatingFormatReader.class)
        );
        FormatReader unwrapped = ((CompressionDelegatingFormatReader) configured).unwrap();
        assertEquals(List.of(items), ((ExpansionRecordingFormatReader) unwrapped).columns);
        assertSame("no expansion keeps the wrapper", delegating, delegating.withExpansion(List.of()));
    }

    /** Records the columns to expand on a new instance, so the wrapper has to wrap that instance again. */
    private static class ExpansionRecordingFormatReader implements NoConfigFormatReader {
        List<DatasetField> columns = List.of();

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public FormatReader withExpansion(List<DatasetField> newColumns) {
            if (newColumns.isEmpty()) {
                return this;
            }
            ExpansionRecordingFormatReader configured = new ExpansionRecordingFormatReader();
            configured.columns = newColumns;
            return configured;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return new SimpleSourceMetadata(List.of(), "csv", object.path().toString());
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException("not used by this test");
        }

        @Override
        public String formatName() {
            return "csv";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".csv");
        }

        @Override
        public void close() {}
    }

    /**
     * The class, not the instance. Every {@code with*} on the SPI defaults to returning the reader unchanged, and this
     * wrapper must override each one to hand the call down and re-wrap — otherwise the inner reader is never
     * configured and only warmth quietly disappears for compressed files. That has happened once already, for the
     * read-configuration stamp. A test pinning one wither would not stop the eighth from repeating it, so enumerate
     * them: every default method on {@link FormatReader} returning a {@link FormatReader} must be overridden here.
     */
    @SuppressForbidden(reason = "an OVERRIDE check needs declared methods; getMethod returns the inherited default")
    public void testEveryWitherIsForwardedByTheWrapper() {
        // withConfig is the one legitimate exception: its default is defined in terms of
        // withConfigTrackingConsumedKeys, which this wrapper DOES override, and the SPI states that implementations
        // must override the tracking variant rather than this one. Every other default stands alone.
        Set<String> defaultsDelegatingToAnOverride = Set.of("withConfig");

        List<String> unforwarded = new ArrayList<>();
        for (Method spiMethod : FormatReader.class.getMethods()) {
            if (spiMethod.isDefault() == false || spiMethod.getReturnType() != FormatReader.class) {
                continue;
            }
            if (defaultsDelegatingToAnOverride.contains(spiMethod.getName())) {
                continue;
            }
            try {
                CompressionDelegatingFormatReader.class.getDeclaredMethod(spiMethod.getName(), spiMethod.getParameterTypes());
            } catch (NoSuchMethodException absent) {
                unforwarded.add(spiMethod.getName());
            }
        }
        assertEquals(
            "the compression wrapper must forward every SPI wither and re-wrap the result; an unforwarded one is "
                + "silent — the inner reader is never configured and warmth disappears for compressed files only",
            List.of(),
            unforwarded
        );
    }

    /** The filters are the inner reader's to apply, and the wrapper keeps decompressing for the reader that comes back. */
    public void testNestedFiltersAreHandedToTheInnerReaderAndTheCodecIsKept() {
        FilteringReader inner = new FilteringReader();
        FormatReader delegating = new CompressionDelegatingFormatReader(inner, new GzipDecompressionCodec());
        List<NestedFilter> filters = List.of(nestedFilter());

        FormatReader configured = delegating.withNestedFilters(filters);

        assertNotSame(delegating, configured);
        assertThat(configured, instanceOf(CompressionDelegatingFormatReader.class));
        assertEquals(filters, inner.received);
    }

    public void testEmptyNestedFiltersLeaveTheWrapperAlone() {
        FormatReader delegating = new CompressionDelegatingFormatReader(new FilteringReader(), new GzipDecompressionCodec());

        assertSame(delegating, delegating.withNestedFilters(List.of()));
    }

    private static NestedFilter nestedFilter() {
        Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
        DatasetNestedPredicate predicate = DatasetNestedPredicates.of(
            Source.EMPTY,
            "answers",
            new Equals(Source.EMPTY, ttl, new Literal(Source.EMPTY, 60L, DataType.LONG)),
            List.of(ttl),
            List.of("ttl"),
            EsqlTestUtils.TEST_CFG
        );
        return NestedFilter.of(predicate, false);
    }

    /** An inner reader that records the filters it is given and answers with another reader, as a reader that filters does. */
    private static final class FilteringReader implements NoConfigFormatReader {
        private List<NestedFilter> received;

        @Override
        public FormatReader withNestedFilters(List<NestedFilter> filters) {
            if (filters.isEmpty()) {
                return this;
            }
            FilteringReader configured = new FilteringReader();
            received = filters;
            configured.received = filters;
            return configured;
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
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String formatName() {
            return "csv";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".csv");
        }

        @Override
        public void close() {}
    }
}
