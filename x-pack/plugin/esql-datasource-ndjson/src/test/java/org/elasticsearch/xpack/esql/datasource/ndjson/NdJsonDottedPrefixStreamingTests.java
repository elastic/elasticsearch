/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.containsString;

/**
 * A dotted column name always walks as a nested path, so {@code "languages.long"} fills
 * {@code languages -> long} whether or not a sibling {@code "languages"} column is projected.
 * This drives the real reader through the real streaming coordinator over a multi-chunk stream:
 * the bound dotted-leaf column must still decode to its flat-key value in every chunk.
 */
public class NdJsonDottedPrefixStreamingTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void setUpBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    public void testBoundDottedLeafDecodesFlatKeyAcrossChunks() throws Exception {
        long chunkSize = new NdJsonFormatReader(segmentSize64Kb(), blockFactory).minimumSegmentSize();

        // Flat dotted key "languages.long" beside an independent sibling scalar "languages".
        StringBuilder ndjson = new StringBuilder();
        int rows = 0;
        while (ndjson.length() < chunkSize * 2) {
            ndjson.append("{\"languages\":\"en\",\"languages.long\":").append((long) rows).append("}\n");
            rows++;
        }
        assertTrue("fixture must span more than one chunk", ndjson.length() > chunkSize);

        // The planner-bound schema and the reader's configured schema both project only the dotted leaf,
        // without the "languages" prefix.
        List<DatasetField> bound = List.of(datasetColumn("languages.long", DataType.LONG, false));
        NdJsonFormatReader reader = new NdJsonFormatReader(segmentSize64Kb(), blockFactory).withSchema(bound);

        InputStream stream = new ByteArrayInputStream(ndjson.toString().getBytes(StandardCharsets.UTF_8));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        long seenRows = 0;
        long nulls = 0;
        long sum = 0;
        try (
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                (SegmentableFormatReader) reader,
                stream,
                null,
                List.of("languages.long"),
                1000,
                4, // parallelism must exceed 1 or the serial path reads the whole file as one chunk
                executor,
                ErrorPolicy.STRICT,
                bound,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            )
        ) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        if (block.isNull(i)) {
                            nulls++;
                        } else {
                            sum += block.getLong(i);
                        }
                    }
                    seenRows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals("every row must be read across every chunk", rows, seenRows);
        assertEquals("the bound dotted leaf must decode its flat-key value, not null", 0, nulls);
        assertEquals("sum of languages.long", (long) (rows - 1) * rows / 2, sum);
    }

    private static Settings segmentSize64Kb() {
        return Settings.builder().put("esql.external.ndjson.segment_size", "64kb").build();
    }

    /**
     * Planner-bound NDJSON read must skip {@code metadata()} across chunks while decoding exact values
     * and succeeding even when the first record exceeds {@code schemaSampleBytes}.
     */
    public void testPlannerBoundReadSkipsMetadataAndIgnoresSampleByteBudget() throws Exception {
        long chunkSize = new NdJsonFormatReader(segmentSize64Kb(), blockFactory).minimumSegmentSize();
        String padding = "x".repeat(512);
        StringBuilder ndjson = new StringBuilder();
        int rows = 0;
        while (ndjson.length() < chunkSize + 4096) {
            ndjson.append("{\"id\":").append(rows).append(",\"pad\":\"").append(padding).append("\"}\n");
            rows++;
        }
        byte[] gz = gzip(ndjson.toString().getBytes(StandardCharsets.UTF_8));
        List<DatasetField> bound = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("pad", DataType.KEYWORD, false));
        AtomicInteger metadataCalls = new AtomicInteger();
        NdJsonFormatReader raw = new NdJsonFormatReader(segmentSize64Kb(), blockFactory).withSchemaSampleBytes(128);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        long seenRows = 0;
        long sum = 0;
        try (
            GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(gz));
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                new CountingSegmentableReader(raw, metadataCalls),
                in,
                null,
                List.of("id"),
                1000,
                4,
                executor,
                ErrorPolicy.STRICT,
                bound,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            )
        ) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    LongBlock ids = (LongBlock) page.getBlock(0);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        sum += ids.getLong(i);
                    }
                    seenRows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(rows, seenRows);
        assertEquals((long) rows * (rows - 1) / 2, sum);
        assertEquals("planner-bound NDJSON must never call metadata()", 0, metadataCalls.get());
    }

    /** Binary payload with planner-bound {@code readSchema} and {@code skip_row} is still rejected on first split. */
    public void testBinaryPayloadRejectedWithPlannerBoundReadAndSkipRow() throws Exception {
        byte[] binary = new byte[] { 'P', 'A', 'R', '1', 0, 1, 2, 3, 0, 4, 5, 6, (byte) 0xFF, (byte) 0xFE };
        List<DatasetField> bound = List.of(datasetColumn("id", DataType.LONG, false));
        AtomicInteger metadataCalls = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                new CountingSegmentableReader(
                    (NdJsonFormatReader) new NdJsonFormatReader(segmentSize64Kb(), blockFactory).withConfig(
                        Map.of("error_mode", "skip_row")
                    ),
                    metadataCalls
                ),
                new ByteArrayInputStream(binary),
                null,
                List.of("id"),
                1000,
                4,
                executor,
                ErrorPolicy.LENIENT,
                bound,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            )
        ) {
            ExternalClientException ex = expectThrows(ExternalClientException.class, () -> {
                while (pages.hasNext()) {
                    pages.next().releaseBlocks();
                }
            });
            assertThat(ex.getMessage(), containsString("is not an NDJSON file"));
        } finally {
            executor.shutdownNow();
        }
        assertEquals(0, metadataCalls.get());
    }

    private static byte[] gzip(byte[] raw) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(out)) {
            gz.write(raw);
        }
        return out.toByteArray();
    }

    private static final class CountingSegmentableReader implements SegmentableFormatReader {
        private final SegmentableFormatReader delegate;
        private final AtomicInteger metadataCalls;

        CountingSegmentableReader(SegmentableFormatReader delegate, AtomicInteger metadataCalls) {
            this.delegate = delegate;
            this.metadataCalls = metadataCalls;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) throws IOException {
            metadataCalls.incrementAndGet();
            return delegate.metadata(object);
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            return delegate.read(object, context);
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return delegate.rowPositionStrategy();
        }

        @Override
        public FormatReader withSchema(List<DatasetField> schema) {
            return new CountingSegmentableReader((SegmentableFormatReader) delegate.withSchema(schema), metadataCalls);
        }

        @Override
        public RecordSplitter recordSplitter(int maxRecordBytes) {
            return delegate.recordSplitter(maxRecordBytes);
        }

        @Override
        public long minimumSegmentSize() {
            return delegate.minimumSegmentSize();
        }

        @Override
        public String formatName() {
            return delegate.formatName();
        }

        @Override
        public List<String> fileExtensions() {
            return delegate.fileExtensions();
        }

        @Override
        public FormatReader withConfig(Map<String, Object> config) {
            return new CountingSegmentableReader((SegmentableFormatReader) delegate.withConfig(config), metadataCalls);
        }

        @Override
        public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
            Configured<FormatReader> configured = delegate.withConfigTrackingConsumedKeys(config);
            return new Configured<>(
                new CountingSegmentableReader((SegmentableFormatReader) configured.value(), metadataCalls),
                configured.consumedKeys(),
                configured.identity(),
                configured.secretIdentity()
            );
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
