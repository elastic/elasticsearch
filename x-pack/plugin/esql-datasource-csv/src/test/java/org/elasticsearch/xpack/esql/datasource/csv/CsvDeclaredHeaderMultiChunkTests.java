/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalReadCounters;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.ParallelParsingCoordinator;
import org.elasticsearch.xpack.esql.datasources.StreamingParallelParsingCoordinator;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;

/**
 * A declared schema over a headered CSV binds its columns by name against the header, and only the first
 * chunk of a file can see that header. Every later chunk used to fail outright, so any declared headered
 * file large enough to be read in more than one chunk failed every query that was not limit-pushed —
 * which at a 1 MiB chunk size and default parallelism is every real file.
 *
 * <p>This drives the real reader through the real coordinator over a genuinely multi-chunk stream, which is
 * the closest this layer gets to the failing query. The reader-level halves are pinned in
 * {@link CsvFormatReaderTests}; this pins that the two halves actually meet.
 */
public class CsvDeclaredHeaderMultiChunkTests extends ESTestCase {

    private BlockFactory blockFactory;

    @Before
    public void setUpBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * A declared schema names the columns it reads, so a file wider than the schema-inference cap is still readable:
     * the cap bounds what inference materialises, not what a declaration selects. The file spans several chunks, so
     * chunk 0 binds from its own header and every later chunk from the width and names the coordinator captured through
     * {@code metadata()}, which is the path that would otherwise run inference over the whole header.
     */
    public void testDeclaredSchemaOverFileWiderThanTheCapReadsAcrossChunks() throws Exception {
        int columns = ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS + 201;
        StringBuilder csv = new StringBuilder();
        for (int c = 0; c < columns; c++) {
            csv.append(c == 0 ? "c" : ",c").append(c);
        }
        csv.append('\n');
        long chunkSize = new CsvFormatReader(blockFactory).minimumSegmentSize();
        int rows = 0;
        while (csv.length() < chunkSize * 2) {
            String value = Integer.toString(rows);
            for (int c = 0; c < columns; c++) {
                csv.append(c == 0 ? "" : ",").append(value);
            }
            csv.append('\n');
            rows++;
        }
        List<DatasetField> declared = List.of(datasetColumn("c1100", DataType.LONG, false), datasetColumn("c5", DataType.LONG, false));
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true))
            .withDeclaredProvenanceBinding(true)
            .withSchema(declared);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        long seenRows = 0;
        long sum = 0;
        try (
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                (SegmentableFormatReader) reader,
                new ByteArrayInputStream(csv.toString().getBytes(StandardCharsets.UTF_8)),
                null,
                List.of("c1100", "c5"),
                1000,
                4,
                executor,
                ErrorPolicy.STRICT,
                declared,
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
                    LongBlock wide = (LongBlock) page.getBlock(0);
                    LongBlock narrow = (LongBlock) page.getBlock(1);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        assertEquals("both declared columns hold the row number", wide.getLong(i), narrow.getLong(i));
                        sum += wide.getLong(i) + narrow.getLong(i);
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
        assertEquals((long) (rows - 1) * rows, sum);
    }

    /**
     * A declared read is not capped by the file's width, so every chunk after the first charges the scratch it builds to
     * bind the declaration against the header names chunk 0 passed down, and releases it once bound.
     */
    public void testLaterChunksChargeTheDeclaredHeaderBinding() throws Exception {
        int columns = ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS * 5;
        StringBuilder csv = new StringBuilder();
        for (int c = 0; c < columns; c++) {
            csv.append(c == 0 ? "c" : ",c").append(c);
        }
        csv.append('\n');
        long chunkSize = new CsvFormatReader(blockFactory).minimumSegmentSize();
        int rows = 0;
        while (csv.length() < chunkSize * 3) {
            String value = Integer.toString(rows);
            for (int c = 0; c < columns; c++) {
                csv.append(c == 0 ? "" : ",").append(value);
            }
            csv.append('\n');
            rows++;
        }
        // A later chunk's binding charge is the only csv_header_columns charge of exactly this size; the header split
        // charges in batches of names.
        long headerBindingBytes = (long) columns * (2 * Long.BYTES + CsvFormatReader.HeaderBudget.SET_ENTRY_BYTES);
        AtomicInteger headerBindings = new AtomicInteger();
        LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(256)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                super.addEstimateBytesAndMaybeBreak(bytes, label);
                if (label.equals(CsvFormatReader.HeaderBudget.LABEL) && bytes == headerBindingBytes) {
                    headerBindings.incrementAndGet();
                }
            }
        };
        BlockFactory charged = new BlockFactory(breaker, BigArrays.NON_RECYCLING_INSTANCE);
        List<DatasetField> declared = List.of(datasetColumn("c4000", DataType.LONG, false));
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(charged).withConfig(Map.of("header_row", true))
            .withDeclaredProvenanceBinding(true)
            .withSchema(declared);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        long seenRows = 0;
        try (
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                (SegmentableFormatReader) reader,
                new ByteArrayInputStream(csv.toString().getBytes(StandardCharsets.UTF_8)),
                null,
                List.of("c4000"),
                1000,
                4,
                executor,
                ErrorPolicy.STRICT,
                declared,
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
                    seenRows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals(rows, seenRows);
        assertThat(headerBindings.get(), greaterThan(0));
        assertEquals(0, breaker.getUsed());
    }

    public void testDeclaredHeaderedCsvReadsAcrossChunkBoundaries() throws Exception {
        // The streaming coordinator chunks at the reader's minimum segment size, so the content has to
        // exceed it to produce a second chunk at all — below that the read never leaves chunk 0 and the
        // test would pass without the fix.
        long chunkSize = new CsvFormatReader(blockFactory).minimumSegmentSize();
        StringBuilder csv = new StringBuilder("emp_no,first_name,salary\n");
        int rows = 0;
        while (csv.length() < chunkSize * 2) {
            csv.append(rows).append(",name").append(rows).append(',').append(rows * 2L).append('\n');
            rows++;
        }
        assertTrue("fixture must span more than one chunk to exercise the defect", csv.length() > chunkSize);

        // Declared narrower than the file and in a different order, so a positional bind would be visibly wrong.
        List<DatasetField> declared = List.of(
            datasetColumn("salary", DataType.LONG, false),
            datasetColumn("first_name", DataType.KEYWORD, false)
        );

        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true))
            .withDeclaredProvenanceBinding(true)
            .withSchema(declared);

        InputStream stream = new ByteArrayInputStream(csv.toString().getBytes(StandardCharsets.UTF_8));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        long seenRows = 0;
        long salarySum = 0;
        try (
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                (SegmentableFormatReader) reader,
                stream,
                null,
                List.of("salary", "first_name"),
                1000,
                4, // parallelism must exceed 1 or the serial path reads the whole file as one chunk
                executor,
                ErrorPolicy.STRICT,
                declared,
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
                    LongBlock salary = (LongBlock) page.getBlock(0);
                    BytesRefBlock name = (BytesRefBlock) page.getBlock(1);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        salarySum += salary.getLong(i);
                        assertFalse("name column must not be null", name.isNull(i));
                    }
                    seenRows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals("every data row must be read, across every chunk", rows, seenRows);
        // salary is row*2 — binding by position instead of name would have read emp_no here and halved this.
        assertEquals("salary must bind by name, not position", (long) (rows - 1) * rows, salarySum);
    }

    /**
     * The row-width bound on a chunk after the first comes from the header columns the coordinator read once from
     * chunk 0 and passed down, not from a header this chunk can see. This plants a row wider than the file's header
     * deep enough to land past the first chunk and pins that the real coordinator-supplied width rejects it —
     * the reader-level half is pinned by CsvFormatReaderTests#testDeclaredBindingRowWidthOnNonFirstSplit, which
     * hands the header columns over by hand.
     */
    public void testDeclaredHeaderedCsvAppliesRowWidthBoundOnLaterChunks() throws Exception {
        long chunkSize = new CsvFormatReader(blockFactory).minimumSegmentSize();
        StringBuilder csv = new StringBuilder("emp_no,first_name,salary\n");
        int rows = 0;
        int raggedRowIndex = -1;
        while (csv.length() < chunkSize * 2) {
            // One row carrying a fourth field, planted once the content is already past the first chunk so the
            // bound under test is the carried one rather than chunk 0's own header split.
            if (raggedRowIndex < 0 && csv.length() > chunkSize + chunkSize / 2) {
                csv.append(rows).append(",name").append(rows).append(',').append(rows * 2L).append(",SURPLUS\n");
                raggedRowIndex = rows;
            } else {
                csv.append(rows).append(",name").append(rows).append(',').append(rows * 2L).append('\n');
            }
            rows++;
        }
        assertTrue("the ragged row must land past the first chunk", raggedRowIndex > 0);

        List<DatasetField> declared = List.of(
            datasetColumn("salary", DataType.LONG, false),
            datasetColumn("first_name", DataType.KEYWORD, false)
        );
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true))
            .withDeclaredProvenanceBinding(true)
            .withSchema(declared);

        List<String> warnings = Collections.synchronizedList(new ArrayList<>());
        InputStream stream = new ByteArrayInputStream(csv.toString().getBytes(StandardCharsets.UTF_8));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        long seenRows = 0;
        try (
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                (SegmentableFormatReader) reader,
                stream,
                null,
                List.of("salary", "first_name"),
                1000,
                4,
                executor,
                ErrorPolicy.LENIENT,
                declared,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                new StreamingParallelParsingCoordinator.WarningSinks(null, warnings::add)
            )
        ) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    seenRows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals("exactly the ragged row is dropped", rows - 1L, seenRows);
        assertTrue(
            "expected a header-width warning naming the file's 3 columns, got: " + warnings,
            warnings.stream().anyMatch(w -> w.contains("[4] columns, the header has [3]"))
        );
    }

    /**
     * The seekable coordinator splits a file that owns its first byte into segments, and only segment 0 sees the header.
     * It reads the header once from the object's leading bytes and hands it to segments 1..N, so a pinned schema in a
     * different order than the file binds by name on every segment, not only the first.
     */
    public void testParallelLeaderSplitBindsEverySegmentByHeader() throws Exception {
        long minSegment = new CsvFormatReader(blockFactory).minimumSegmentSize();
        StringBuilder csv = new StringBuilder("emp_no,first_name,salary\n");
        int rows = appendRows(csv, 0, 3 * minSegment);
        List<DatasetField> pinned = salaryThenName();
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true));
        StorageObject object = new BytesObject(csv.toString().getBytes(StandardCharsets.UTF_8));

        long[] counted = readParallel(reader, object, true, pinned, null);

        assertEquals("every data row must be read, across every segment", rows, counted[0]);
        assertEquals("salary must bind by name on every segment", (long) (rows - 1) * rows, counted[1]);
    }

    /**
     * A run of comments longer than segment 0 puts the header in a later segment, which would read it as a data row: only
     * segment 0 steps over the leading rows. The coordinator finds no header in segment 0 and reads the file single-shot.
     */
    public void testParallelLeaderSplitWithTheHeaderPastSegmentZeroReadsTheHeaderOnce() throws Exception {
        long minSegment = new CsvFormatReader(blockFactory).minimumSegmentSize();
        StringBuilder csv = new StringBuilder();
        while (csv.length() < 2 * minSegment) {
            csv.append("# a comment line long enough to fill a segment\n");
        }
        csv.append("emp_no,first_name,salary\n");
        int rows = appendRows(csv, 0, 4 * minSegment);
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true, "comment", "#"));
        StorageObject object = new BytesObject(csv.toString().getBytes(StandardCharsets.UTF_8));

        long[] counted = readParallel(reader, object, true, salaryThenName(), null);
        assertEquals("every data row and no header row", rows, counted[0]);
        assertEquals((long) (rows - 1) * rows, counted[1]);

        counted = readParallel(reader, object, true, salaryThenName(), List.of("emp_no", "first_name", "salary"));
        assertEquals("handed columns do not say where the header ends", rows, counted[0]);
        assertEquals((long) (rows - 1) * rows, counted[1]);
    }

    /**
     * A macro-split that does not start at the file's first byte sees no header at all. Handed the file's header columns
     * it binds every segment by name; without them it fails rather than binding by position.
     */
    public void testParallelNonLeaderSplitBindsByCarriedHeader() throws Exception {
        long minSegment = new CsvFormatReader(blockFactory).minimumSegmentSize();
        StringBuilder csv = new StringBuilder();
        int rows = appendRows(csv, 0, 3 * minSegment);
        List<DatasetField> pinned = salaryThenName();
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true));
        StorageObject object = new BytesObject(csv.toString().getBytes(StandardCharsets.UTF_8));

        long[] counted = readParallel(reader, object, false, pinned, List.of("emp_no", "first_name", "salary"));
        assertEquals("every data row must be read, across every segment", rows, counted[0]);
        assertEquals("salary must bind by name on every segment", (long) (rows - 1) * rows, counted[1]);

        Exception e = expectThrows(Exception.class, () -> readParallel(reader, object, false, pinned, null));
        assertThat(
            "a split with no header and no carried header columns must fail, not bind by position",
            ExceptionsHelper.stackTrace(e),
            containsString("without the file's header columns")
        );
    }

    /**
     * Reads a CSV payload larger than the streaming chunk size with a quoted multiline field exceeding one chunk
     * through {@link StreamingParallelParsingCoordinator} ({@code growUntilRecordBoundary}) and checks exact row
     * parity against a serial {@link CsvFormatReader#read} pass.
     */
    public void testCoordinatorGrowPathWithMultilineFieldLongerThanChunk() throws Exception {
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("note", DataType.KEYWORD, false));
        CsvFormatReader reader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(
            Map.of("header_row", true, "multiline_fields", true)
        ).withDeclaredProvenanceBinding(true).withSchema(schema);
        long chunkSize = reader.minimumSegmentSize();

        StringBuilder csv = new StringBuilder("id,note\n");
        long id = 0;
        for (int i = 0; i < 40; i++) {
            csv.append(id++).append(",\"pre-").append(i).append("\nline2\"\n");
        }
        // Single quoted multiline field longer than one streaming chunk (> chunkSize), forcing growUntilRecordBoundary.
        csv.append(id++).append(",\"");
        StringBuilder bigField = new StringBuilder();
        while (bigField.length() < chunkSize + 32 * 1024) {
            bigField.append("chunk-spanning-\"\"line\"\"-").append(bigField.length()).append('\n');
        }
        csv.append(bigField).append("\"\n");
        for (int i = 0; i < 4000; i++) {
            csv.append(id++).append(",\"post-").append(i).append("\nline2\"\n");
        }
        byte[] csvBytes = csv.toString().getBytes(StandardCharsets.UTF_8);

        List<String> serialRows = new ArrayList<>();
        try (
            CloseableIterator<Page> serialPages = reader.read(
                new BytesObject(csvBytes),
                FormatReadContext.builder()
                    .firstSplit(true)
                    .lastSplit(true)
                    .recordAligned(true)
                    .batchSize(1000)
                    .readSchema(schema)
                    .projectedColumns(List.of("id", "note"))
                    .build()
            )
        ) {
            collectRows(serialPages, serialRows);
        }

        // Cap each read at 8 KiB ending at the last '\n' in that slice so growUntilNewline stops inside the
        // still-open multiline field at an embedded newline before the closing quote.
        InputStream shortGrowStream = new InputStream() {
            private int pos;

            @Override
            public int read() {
                return pos < csvBytes.length ? csvBytes[pos++] & 0xff : -1;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (pos >= csvBytes.length) {
                    return -1;
                }
                int max = Math.min(len, Math.min(8192, csvBytes.length - pos));
                int n = max;
                for (int i = max - 1; i >= 0; i--) {
                    if (csvBytes[pos + i] == '\n') {
                        n = i + 1;
                        break;
                    }
                }
                System.arraycopy(csvBytes, pos, b, off, n);
                pos += n;
                return n;
            }
        };

        List<String> parallelRows = new ArrayList<>();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (
            CloseableIterator<Page> parallelPages = StreamingParallelParsingCoordinator.parallelRead(
                reader,
                shortGrowStream,
                null,
                List.of("id", "note"),
                1000,
                4,
                executor,
                ErrorPolicy.STRICT,
                schema,
                0L,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                null,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                StreamingParallelParsingCoordinator.WarningSinks.NONE
            )
        ) {
            collectRows(parallelPages, parallelRows);
        } finally {
            executor.shutdownNow();
        }

        assertEquals(id, serialRows.size());
        assertEquals(serialRows, parallelRows);
    }

    private static void collectRows(CloseableIterator<Page> pages, List<String> out) {
        BytesRef scratch = new BytesRef();
        while (pages.hasNext()) {
            Page page = pages.next();
            try {
                LongBlock ids = (LongBlock) page.getBlock(0);
                BytesRefBlock notes = (BytesRefBlock) page.getBlock(1);
                for (int i = 0; i < page.getPositionCount(); i++) {
                    out.add(ids.getLong(i) + ":" + notes.getBytesRef(notes.getFirstValueIndex(i), scratch).utf8ToString());
                }
            } finally {
                page.releaseBlocks();
            }
        }
    }

    private static int appendRows(StringBuilder csv, int from, long untilLength) {
        int row = from;
        while (csv.length() < untilLength) {
            csv.append(row).append(",name").append(row).append(',').append(row * 2L).append('\n');
            row++;
        }
        return row - from;
    }

    private static List<DatasetField> salaryThenName() {
        return List.of(datasetColumn("salary", DataType.LONG, false), datasetColumn("first_name", DataType.KEYWORD, false));
    }

    /** Returns {rows read, sum of salary}. */
    private long[] readParallel(
        CsvFormatReader reader,
        StorageObject object,
        boolean splitIncludesFileLeader,
        List<DatasetField> pinned,
        List<String> fileHeaderColumns
    ) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(4);
        long seenRows = 0;
        long salarySum = 0;
        try (
            CloseableIterator<Page> pages = ParallelParsingCoordinator.parallelRead(
                reader,
                object,
                List.of("salary", "first_name"),
                1000,
                4,
                executor,
                ErrorPolicy.STRICT,
                true,
                splitIncludesFileLeader,
                pinned,
                0L,
                4,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                -1L,
                StripeColumnScope.PROJECTED,
                FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES,
                true,
                ExternalSourceMetrics.NOOP,
                null,
                ExternalReadCounters.NOOP,
                null,
                null,
                fileHeaderColumns
            )
        ) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    LongBlock salary = (LongBlock) page.getBlock(0);
                    BytesRefBlock name = (BytesRefBlock) page.getBlock(1);
                    for (int i = 0; i < page.getPositionCount(); i++) {
                        salarySum += salary.getLong(i);
                        assertFalse("name column must not be null", name.isNull(i));
                    }
                    seenRows += page.getPositionCount();
                } finally {
                    page.releaseBlocks();
                }
            }
        } finally {
            executor.shutdownNow();
        }
        return new long[] { seenRows, salarySum };
    }

    /** An in-memory file that serves range reads, which the seekable coordinator's segments use. */
    private static final class BytesObject extends AbstractTestStorageObject {
        private final byte[] bytes;

        BytesObject(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public InputStream newStream(long position, long length) {
            int from = (int) position;
            int len = length < 0 ? bytes.length - from : (int) Math.min(length, bytes.length - position);
            return new ByteArrayInputStream(bytes, from, len);
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(bytes);
        }

        @Override
        public long length() {
            return bytes.length;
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
            return StoragePath.of("memory://multi-segment.csv");
        }
    }

    /**
     * Headerless CSV with a planner-bound {@code readSchema} (including a projected {@code KEEP} subset)
     * must not call {@code metadata()} on any compressed file while preserving exact row and column parity.
     */
    public void testHeaderlessPlannerBoundReadSkipsMetadataAcrossFiles() throws Exception {
        long chunkSize = new CsvFormatReader(blockFactory).minimumSegmentSize();
        StringBuilder csv = new StringBuilder();
        int rows = 0;
        while (csv.length() < chunkSize + 4096) {
            csv.append(rows).append(",tag").append(rows).append(',').append(rows * 10L).append('\n');
            rows++;
        }
        byte[] gz = gzip(csv.toString().getBytes(StandardCharsets.UTF_8));
        List<DatasetField> bound = List.of(
            datasetColumn("col0", DataType.LONG, false),
            datasetColumn("col1", DataType.KEYWORD, false),
            datasetColumn("col2", DataType.LONG, false)
        );
        AtomicInteger metadataCalls = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (boolean declared : new boolean[] { true, false }) {
                for (int file = 0; file < 2; file++) {
                    CsvFormatReader raw = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", false))
                        .withDeclaredProvenanceBinding(declared);
                    CountingSegmentableReader spy = new CountingSegmentableReader(raw, metadataCalls);
                    long seenRows = 0;
                    long sumCol3 = 0;
                    try (
                        GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(gz));
                        CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                            spy,
                            in,
                            null,
                            List.of("col0", "col2"),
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
                                LongBlock col1 = (LongBlock) page.getBlock(0);
                                LongBlock col3 = (LongBlock) page.getBlock(1);
                                for (int i = 0; i < page.getPositionCount(); i++) {
                                    assertFalse(col1.isNull(i));
                                    assertFalse(col3.isNull(i));
                                    assertEquals(col1.getLong(i) * 10L, col3.getLong(i));
                                    sumCol3 += col3.getLong(i);
                                }
                                seenRows += page.getPositionCount();
                            } finally {
                                page.releaseBlocks();
                            }
                        }
                    }
                    assertEquals(rows, seenRows);
                    assertEquals(10L * rows * (rows - 1) / 2, sumCol3);
                }
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals("planner-bound headerless CSV must never call metadata()", 0, metadataCalls.get());
    }

    /**
     * Headered CSV with a planner-bound {@code readSchema} and reordered columns across files must skip
     * {@code metadata()} while still capturing each file's header names for chunks 1..N.
     */
    public void testHeaderedReorderedPlannerBoundReadSkipsMetadata() throws Exception {
        long chunkSize = new CsvFormatReader(blockFactory).minimumSegmentSize();
        List<DatasetField> bound = List.of(datasetColumn("a", DataType.LONG, false), datasetColumn("b", DataType.LONG, false));
        String[] headers = new String[] { "a,b\n", "b,a\n" };
        AtomicInteger metadataCalls = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (boolean declared : new boolean[] { true, false }) {
                for (int f = 0; f < headers.length; f++) {
                    StringBuilder csv = new StringBuilder(headers[f]);
                    int rows = 0;
                    while (csv.length() < chunkSize + 4096) {
                        long a = rows;
                        long b = rows * 100L;
                        if (f == 0) {
                            csv.append(a).append(',').append(b).append('\n');
                        } else {
                            csv.append(b).append(',').append(a).append('\n');
                        }
                        rows++;
                    }
                    byte[] gz = gzip(csv.toString().getBytes(StandardCharsets.UTF_8));
                    CsvFormatReader raw = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true))
                        .withDeclaredProvenanceBinding(declared);
                    CountingSegmentableReader spy = new CountingSegmentableReader(raw, metadataCalls);
                    long seenRows = 0;
                    try (
                        GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(gz));
                        CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                            spy,
                            in,
                            null,
                            List.of("a", "b"),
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
                                LongBlock colA = (LongBlock) page.getBlock(0);
                                LongBlock colB = (LongBlock) page.getBlock(1);
                                for (int i = 0; i < page.getPositionCount(); i++) {
                                    assertEquals(colA.getLong(i) * 100L, colB.getLong(i));
                                }
                                seenRows += page.getPositionCount();
                            } finally {
                                page.releaseBlocks();
                            }
                        }
                    }
                    assertEquals(rows, seenRows);
                }
            }
        } finally {
            executor.shutdownNow();
        }
        assertEquals("planner-bound headered CSV must never call metadata()", 0, metadataCalls.get());
    }

    /**
     * Headered CSV containing only blank and comment lines (non-empty chunk 0 so {@code prepareFromFirstChunk}
     * runs) with a pinned {@code readSchema} reads 0 rows without throwing and skips {@code metadata()}.
     */
    public void testEmptyHeaderedPlannerBoundReadReturnsZeroRows() throws Exception {
        byte[] gz = gzip("\n\n# comment\n# another\n".getBytes(StandardCharsets.UTF_8));
        List<DatasetField> bound = List.of(datasetColumn("a", DataType.LONG, false));
        AtomicInteger metadataCalls = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (
            GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(gz));
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                new CountingSegmentableReader(
                    (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", true, "comment", "#"))
                        .withDeclaredProvenanceBinding(true),
                    metadataCalls
                ),
                in,
                null,
                List.of("a"),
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
            long rows = 0;
            while (pages.hasNext()) {
                Page page = pages.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
            assertEquals(0L, rows);
        } finally {
            executor.shutdownNow();
        }
        assertEquals(0, metadataCalls.get());
    }

    /** Binary payload with pinned {@code readSchema} and {@code skip_row} is still rejected on chunk 0. */
    public void testBinaryPayloadRejectedWithPlannerBoundReadAndSkipRow() throws Exception {
        byte[] binary = new byte[] { 'P', 'A', 'R', '1', 0, 1, 2, 3, 0, 4, 5, 6, (byte) 0xFF, (byte) 0xFE };
        List<DatasetField> bound = List.of(datasetColumn("col1", DataType.KEYWORD, false));
        AtomicInteger metadataCalls = new AtomicInteger();
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try (
            CloseableIterator<Page> pages = StreamingParallelParsingCoordinator.parallelRead(
                new CountingSegmentableReader(
                    (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("header_row", false, "error_mode", "skip_row"))
                        .withDeclaredProvenanceBinding(true),
                    metadataCalls
                ),
                new ByteArrayInputStream(binary),
                null,
                List.of("col1"),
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
            assertThat(ex.getMessage(), containsString("not a CSV"));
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
        public boolean readsHeaderLine() {
            return delegate.readsHeaderLine();
        }

        @Override
        public List<String> fileHeaderColumns(StorageObject object) throws IOException {
            return delegate.fileHeaderColumns(object);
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
