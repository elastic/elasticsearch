/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Tests the public {@link ParquetPositionalReader} facade and its {@link ParquetColumnCursor}, which doc values formats
 * outside ES|QL use to read columns in batches.
 */
public class ParquetPositionalReaderTests extends ESTestCase {

    private static final int ROWS = 600;
    /** A low-cardinality column, which the writer encodes with a dictionary. */
    private static final String[] COLORS = { "red", "green", "blue" };

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    public void testRowCountAndFooter() throws IOException {
        try (ParquetPositionalReader reader = ParquetPositionalReader.open(file(), blockFactory, Settings.EMPTY, null)) {
            assertThat(reader.rowCount(), equalTo((long) ROWS));
            assertTrue("expected several row groups", reader.footer().getBlocks().size() > 1);
        }
    }

    /**
     * A cursor reads the rows it is asked for, sparse or dense, in one call per batch, and moves past them. The group has several
     * pages, so the rows of one read lie in different pages, and the pages between them are skipped.
     */
    public void testCursorReadsAskedRows() throws IOException {
        for (CompressionCodecName codec : new CompressionCodecName[] { CompressionCodecName.UNCOMPRESSED, CompressionCodecName.SNAPPY }) {
            try (
                ParquetPositionalReader reader = ParquetPositionalReader.open(
                    file(codec, 1024L * 1024, 256),
                    blockFactory,
                    Settings.EMPTY,
                    null
                )
            ) {
                try (ParquetColumnCursor ids = reader.openCursor("id", 0, 3); ParquetColumnCursor names = reader.openCursor("name", 0, 3)) {
                    int[] rows = { 3, 4, 40, 299, 300, 301, 550 };
                    try (
                        Block idBlock = ids.read(rows, 0, rows.length, blockFactory);
                        Block nameBlock = names.read(rows, 0, rows.length, blockFactory)
                    ) {
                        assertThat(longs((LongBlock) idBlock), equalTo(expectedIds(rows)));
                        BytesRefBlock strings = (BytesRefBlock) nameBlock;
                        for (int i = 0; i < rows.length; i++) {
                            assertThat(
                                strings.getBytesRef(strings.getFirstValueIndex(i), new BytesRef()).utf8ToString(),
                                equalTo("name-" + rows[i])
                            );
                        }
                    }
                    assertThat(ids.position(), equalTo(551));
                    // a dense read continues where the sparse one ended
                    try (Block rest = ids.readRange(551, ROWS - 551, blockFactory)) {
                        assertThat(longs((LongBlock) rest), equalTo(expectedIds(551, ROWS)));
                    }
                }
            }
        }
    }

    /** A dense read of a range that starts after the cursor skips the rows before it. */
    public void testCursorReadRangeSkipsToItsStart() throws IOException {
        try (
            ParquetPositionalReader reader = ParquetPositionalReader.open(
                file(CompressionCodecName.SNAPPY, 1024L * 1024, 256),
                blockFactory,
                Settings.EMPTY,
                null
            )
        ) {
            try (ParquetColumnCursor ids = reader.openCursor("id", 0, 0)) {
                try (Block first = ids.readRange(10, 5, blockFactory)) {
                    assertThat(longs((LongBlock) first), equalTo(expectedIds(10, 15)));
                }
                try (Block second = ids.readRange(400, 30, blockFactory)) {
                    assertThat(longs((LongBlock) second), equalTo(expectedIds(400, 430)));
                }
            }
        }
    }

    /** Rows before the cursor, or after the group, are refused: a step back needs a new cursor. */
    public void testCursorRefusesRowsOutsideItsRange() throws IOException {
        try (ParquetPositionalReader reader = ParquetPositionalReader.open(file(), blockFactory, Settings.EMPTY, null)) {
            int groupRows = Math.toIntExact(reader.footer().getBlocks().get(0).getRowCount());
            expectThrows(IllegalArgumentException.class, () -> reader.openCursor("id", 0, groupRows));
            try (ParquetColumnCursor ids = reader.openCursor("id", 0, 2)) {
                expectThrows(IllegalArgumentException.class, () -> ids.read(new int[] { 1 }, 0, 1, blockFactory));
                expectThrows(IllegalArgumentException.class, () -> ids.read(new int[] { groupRows }, 0, 1, blockFactory));
                ids.read(new int[] { 2 }, 0, 1, blockFactory).close();
                expectThrows(IllegalArgumentException.class, () -> ids.readRange(2, 1, blockFactory));
            }
        }
    }

    /** A filter returns the rows of the range whose value matches, relative to the start of the range. */
    public void testCursorFilter() throws IOException {
        try (
            ParquetPositionalReader reader = ParquetPositionalReader.open(
                file(CompressionCodecName.SNAPPY, 1024L * 1024, 256),
                blockFactory,
                Settings.EMPTY,
                null
            )
        ) {
            try (ParquetColumnCursor names = reader.openCursor("name", 0, 0)) {
                int[] matches = new int[100];
                int found = names.filter(100, 100, value -> value.utf8ToString().endsWith("7"), matches, blockFactory);
                List<Integer> rows = new ArrayList<>();
                for (int i = 0; i < found; i++) {
                    rows.add(100 + matches[i]);
                }
                List<Integer> expected = new ArrayList<>();
                for (int row = 100; row < 200; row++) {
                    if (row % 10 == 7) {
                        expected.add(row);
                    }
                }
                assertThat(rows, equalTo(expected));
                assertThat(names.position(), equalTo(200));
            }
        }
    }

    /** On a dictionary-encoded column the filter asks the predicate once for each distinct value, not once for each row. */
    public void testCursorFilterEvaluatesADictionaryEntryOnce() throws IOException {
        try (
            ParquetPositionalReader reader = ParquetPositionalReader.open(
                file(CompressionCodecName.SNAPPY, 1024L * 1024, 256),
                blockFactory,
                Settings.EMPTY,
                null
            )
        ) {
            try (ParquetColumnCursor colors = reader.openCursor("color", 0, 0)) {
                int[] matches = new int[ROWS];
                int[] calls = new int[1];
                int found = colors.filter(0, ROWS, value -> {
                    calls[0]++;
                    return value.utf8ToString().equals("green");
                }, matches, blockFactory);
                assertThat(found, equalTo(ROWS / COLORS.length));
                for (int i = 0; i < found; i++) {
                    assertThat(matches[i] % COLORS.length, equalTo(1));
                }
                assertThat("one call for each distinct value of each page", calls[0] <= COLORS.length * 10, equalTo(true));
            }
        }
    }

    private static List<Long> longs(LongBlock block) {
        List<Long> values = new ArrayList<>();
        for (int i = 0; i < block.getPositionCount(); i++) {
            values.add(block.getLong(block.getFirstValueIndex(i)));
        }
        return values;
    }

    private static List<Long> expectedIds(int[] rows) {
        List<Long> ids = new ArrayList<>();
        for (int row : rows) {
            ids.add(row * 7L);
        }
        return ids;
    }

    /**
     * A scan that starts at a row of the group returns that row first and the rest of the group after it, the same values as a scan
     * from the start of the group, whatever the codec and however many pages lie before the row. The group has several pages of a
     * few dozen rows, and the starts include the first row, a page boundary that the pages decide, the last row and the end.
     */
    public void testScanRowGroupFromARowReturnsTheRestOfTheGroup() throws IOException {
        for (CompressionCodecName codec : new CompressionCodecName[] { CompressionCodecName.UNCOMPRESSED, CompressionCodecName.SNAPPY }) {
            try (
                ParquetPositionalReader reader = ParquetPositionalReader.open(
                    file(codec, 1024L * 1024, 256),
                    blockFactory,
                    Settings.EMPTY,
                    null
                )
            ) {
                assertThat("one group, several pages", reader.footer().getBlocks().size(), equalTo(1));
                for (long start : new long[] { 0, 1, 37, 100, 101, 299, ROWS - 1, ROWS }) {
                    assertThat(scanIds(reader, 0, start, 25), equalTo(expectedIds(start, ROWS)));
                }
            }
        }
    }

    /** The same, in a file of several row groups: the row is relative to the group, and the ids carry the file-global row. */
    public void testScanRowGroupFromARowInLaterGroups() throws IOException {
        try (ParquetPositionalReader reader = ParquetPositionalReader.open(file(), blockFactory, Settings.EMPTY, null)) {
            long groupFirstRow = 0;
            for (int group = 0; group < reader.footer().getBlocks().size(); group++) {
                long rows = reader.footer().getBlocks().get(group).getRowCount();
                long start = randomLongBetween(0, rows - 1);
                assertThat(scanIds(reader, group, start, 16), equalTo(expectedIds(groupFirstRow + start, groupFirstRow + rows)));
                groupFirstRow += rows;
            }
            assertThat(groupFirstRow, equalTo((long) ROWS));
        }
    }

    public void testScanRowGroupReadsWhatTheByteRangeOfTheGroupReads() throws IOException {
        StorageObject file = file();
        try (
            ParquetPositionalReader reader = ParquetPositionalReader.open(file, blockFactory, Settings.EMPTY, null);
            ParquetFormatReader formatReader = ParquetPositionalReader.newFormatReader(Settings.EMPTY, blockFactory)
        ) {
            assertTrue("expected several row groups", reader.footer().getBlocks().size() > 1);
            for (int group = 0; group < reader.footer().getBlocks().size(); group++) {
                var block = reader.footer().getBlocks().get(group);
                long start = block.getStartingPos();
                long end = start + block.getCompressedSize();
                for (long startRow : new long[] { 0, randomLongBetween(0, block.getRowCount() - 1) }) {
                    List<Long> byRange = new ArrayList<>();
                    RangeReadContext context = new RangeReadContext(List.of("id"), 16, start, end, List.of(), ErrorPolicy.PERMISSIVE, null);
                    try (CloseableIterator<Page> pages = formatReader.readRange(file, context, startRow)) {
                        while (pages.hasNext()) {
                            Page page = pages.next();
                            try {
                                LongBlock ids = page.getBlock(0);
                                for (int i = 0; i < ids.getPositionCount(); i++) {
                                    byRange.add(ids.getLong(ids.getFirstValueIndex(i)));
                                }
                            } finally {
                                page.releaseBlocks();
                            }
                        }
                    }
                    assertThat("group " + group + " from row " + startRow, scanIds(reader, group, startRow, 16), equalTo(byRange));
                }
            }
        }
    }

    private List<Long> scanIds(ParquetPositionalReader reader, int group, long startRow, int batchSize) throws IOException {
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.scanRowGroup("id", group, startRow, batchSize)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    LongBlock block = page.getBlock(0);
                    for (int i = 0; i < block.getPositionCount(); i++) {
                        ids.add(block.getLong(block.getFirstValueIndex(i)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    /** The ids of the rows {@code [from, to)} of the file: the id of a row is seven times its position. */
    private static List<Long> expectedIds(long from, long to) {
        List<Long> ids = new ArrayList<>();
        for (long row = from; row < to; row++) {
            ids.add(row * 7);
        }
        return ids;
    }

    private static StorageObject file() throws IOException {
        // a tiny row group budget forces several row groups out of 600 rows
        return file(CompressionCodecName.UNCOMPRESSED, 1024L, ParquetWriter.DEFAULT_PAGE_SIZE);
    }

    private static StorageObject file(CompressionCodecName codec, long rowGroupSize, int pageSize) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("name")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("color")
            .named("rows");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(codec)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(pageSize)
                .build()
        ) {
            for (long i = 0; i < ROWS; i++) {
                writer.write(
                    factory.newGroup().append("id", i * 7).append("name", "name-" + i).append("color", COLORS[(int) (i % COLORS.length)])
                );
            }
        }
        byte[] data = out.toByteArray();
        return new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                int pos = (int) position;
                return new ByteArrayInputStream(data, pos, (int) Math.min(length, data.length - position));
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
                return StoragePath.of("memory://test.parquet");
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
                    public void write(int b) {
                        out.write(b);
                        position++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        out.write(b, off, len);
                        position += len;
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
}
