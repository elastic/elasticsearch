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
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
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
 * A row window is a partition of one row group. Concatenating the windows reproduces the unwindowed read,
 * including a pushed filter, and a cut that lands inside a page does not repeat or drop that page's rows.
 */
public class ParquetRowWindowReadTests extends ESTestCase {

    private static final int ROWS = 200;
    private static final int CUT = 37;
    private static final Instant MODIFIED = Instant.EPOCH;

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(new NoopCircuitBreaker(CircuitBreaker.REQUEST))
            .build();
    }

    public void testWindowsConcatenateToTheFullRead() throws Exception {
        byte[] data = writeIds();
        StorageObject object = memory(data, false);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertWindows(reader, object, data.length);
        assertWindows(new ParquetFormatReader(blockFactory).withBaselinePath(), object, data.length);
        assertThat(readIds(reader, object, data.length, -1, -1).size(), equalTo(ROWS));
    }

    public void testFilteredWindowsConcatenateToTheFilteredRead() throws Exception {
        byte[] data = writeIds();
        StorageObject object = memory(data, false);
        ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        var filter = new LessThan(Source.EMPTY, id, new Literal(Source.EMPTY, 50L, DataType.LONG), null);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(new ParquetPushedExpressions(List.of(filter)));
        List<Long> full = readIds(reader, object, data.length, -1, -1);
        List<Long> windows = new ArrayList<>();
        windows.addAll(readIds(reader, object, data.length, 0, CUT));
        windows.addAll(readIds(reader, object, data.length, CUT, ROWS));
        assertThat(windows, equalTo(full));
        assertThat(windows.size(), equalTo(50));
    }

    /**
     * A parquet-mr predicate can leave several page ranges inside a window. Concatenating the
     * windows must still equal the unwindowed read on both the standard path and the baseline.
     */
    public void testPredicateWindowsConcatenateToThePredicateRead() throws Exception {
        byte[] data = writeIds();
        StorageObject object = memory(data, false);
        var filter = FilterCompat.get(
            FilterApi.or(FilterApi.lt(FilterApi.longColumn("id"), 10L), FilterApi.gtEq(FilterApi.longColumn("id"), 180L))
        );
        assertWindows(new ParquetFormatReader(blockFactory).withPushedFilter(filter), object, data.length);
        assertWindows(new ParquetFormatReader(blockFactory, false).withPushedFilter(filter), object, data.length);
    }

    /** An empty projection is read by the count-only iterator, which must count only the window's rows. */
    public void testCountOnlyWindowsCountTheGroupOnce() throws Exception {
        byte[] data = writeIds();
        StorageObject object = memory(data, false);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        assertThat(countRows(reader, object, data.length, 0, CUT), equalTo((long) CUT));
        assertThat(countRows(reader, object, data.length, CUT, ROWS), equalTo((long) ROWS - CUT));
        assertThat(countRows(reader, object, data.length, -1, -1), equalTo((long) ROWS));
    }

    public void testCachedSingleGroupRowCountRefusesRemote() throws Exception {
        byte[] data = writeIds();
        StorageObject local = memory(data, false);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory);
        reader.discoverSplitRanges(local);
        assertThat(reader.cachedSingleRowGroupRows(local, 0, data.length), equalTo((long) ROWS));
        assertThat(reader.cachedSingleRowGroupRows(memory(data, true), 0, data.length), equalTo(-1L));
    }

    private void assertWindows(ParquetFormatReader reader, StorageObject object, int length) throws IOException {
        List<Long> full = readIds(reader, object, length, -1, -1);
        List<Long> windows = new ArrayList<>();
        windows.addAll(readIds(reader, object, length, 0, CUT));
        windows.addAll(readIds(reader, object, length, CUT, ROWS));
        assertThat(windows, equalTo(full));
        assertThat(full.isEmpty(), equalTo(false));
    }

    private long countRows(ParquetFormatReader reader, StorageObject object, int length, long start, long end) throws IOException {
        RangeReadContext context = new RangeReadContext(List.of(), 64, 0, length, List.of(), ErrorPolicy.STRICT).withRowWindow(start, end);
        long rows = 0;
        try (CloseableIterator<Page> pages = reader.readRange(object, context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        return rows;
    }

    private List<Long> readIds(ParquetFormatReader reader, StorageObject object, int length, long start, long end) throws IOException {
        List<Attribute> attributes = List.of(new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG));
        RangeReadContext context = new RangeReadContext(List.of("id"), 64, 0, length, attributes, ErrorPolicy.STRICT).withRowWindow(
            start,
            end
        );
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.readRange(object, context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    for (int i = 0; i < block.getPositionCount(); i++) {
                        ids.add(block.getLong(i));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    private static byte[] writeIds() throws IOException {
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("ids");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(output(out))
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withPageSize(64)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < ROWS; i++) {
                Group row = groups.newGroup();
                row.add("id", (long) i);
                writer.write(row);
            }
        }
        return out.toByteArray();
    }

    private static StorageObject memory(byte[] data, boolean async) {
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
                return MODIFIED;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public boolean supportsNativeAsync() {
                return async;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://window.parquet");
            }
        };
    }

    private static OutputFile output(ByteArrayOutputStream out) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    private long pos;

                    @Override
                    public long getPos() {
                        return pos;
                    }

                    @Override
                    public void write(int b) {
                        out.write(b);
                        pos++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        out.write(b, off, len);
                        pos += len;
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
}
