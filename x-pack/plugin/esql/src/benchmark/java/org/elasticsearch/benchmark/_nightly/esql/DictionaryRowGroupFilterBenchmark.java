/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFormatReader;
import org.elasticsearch.xpack.esql.datasource.parquet.PlainCompressionCodecFactory;
import org.elasticsearch.xpack.esql.datasource.parquet.PlainParquetReadOptions;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Scan cost of a range whose exact min/max already decides the row group, beside a large dictionary.
 *
 * <p>{@code rangeOnLargeDict} is {@code bytes >= N AND action == "a"}. Each row group repeats
 * {@link #DISTINCT} int64s so dictionary-plus-ids stays smaller than the plain page and the writer
 * keeps a pure dictionary. The maximum is a stored value {@code >= N}, so row-group pruning does not
 * fetch that dictionary. {@code bytes} is still projected, so the scan reads the page to decode
 * surviving rows. {@code keywordEquals} is only {@code action == "a"} and does not project
 * {@code bytes}; that run probes the {@code action} dictionary.
 */
@Fork(2)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 8, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class DictionaryRowGroupFilterBenchmark {

    static final int ROWS_PER_GROUP = 50_000;
    static final int GROUPS = 4;
    /**
     * Cardinality of {@code bytes}. Repeated across the row group so dictionary-plus-ids stays smaller
     * than the plain page; unique values would fall back to plain encoding. Row-group pruning skips
     * the page when the exact maximum is {@code >= N}. A scan that projects {@code bytes} still reads it.
     */
    static final int DISTINCT = 20_000;
    private static final int DICTIONARY_PAGE_BYTES = 4 * 1024 * 1024;
    private static final int PAGE_BYTES = 8 * 1024 * 1024;

    private static final ReferenceAttribute BYTES = new ReferenceAttribute(Source.EMPTY, "bytes", DataType.LONG);
    private static final ReferenceAttribute ACTION = new ReferenceAttribute(Source.EMPTY, "action", DataType.KEYWORD);

    /** Measured run uses {@link #ROWS_PER_GROUP}; the self-test shrinks it. */
    int rowsPerGroup = ROWS_PER_GROUP;
    int groups = GROUPS;

    @Param({ "rangeOnLargeDict", "keywordEquals" })
    public String mode;

    private BlockFactory blockFactory;
    private StorageObject storageObject;
    private Object pushedFilter;
    private ExpressionEvaluator retainedFilter;
    private List<String> projected;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        BenchmarkLogging.configure();
        blockFactory = DatasourceBenchmarks.newBlockFactory();
        Expression predicate = switch (mode) {
            case "rangeOnLargeDict" -> new And(
                Source.EMPTY,
                new GreaterThanOrEqual(Source.EMPTY, BYTES, new Literal(Source.EMPTY, (long) (distinct() / 2), DataType.LONG), null),
                new Equals(Source.EMPTY, ACTION, new Literal(Source.EMPTY, new BytesRef("a"), DataType.KEYWORD), null)
            );
            case "keywordEquals" -> new Equals(Source.EMPTY, ACTION, new Literal(Source.EMPTY, new BytesRef("a"), DataType.KEYWORD), null);
            default -> throw new IllegalArgumentException("unknown mode: " + mode);
        };
        pushedFilter = new ParquetFilterPushdownSupport().pushFilters(List.of(predicate)).pushedFilter();
        if (pushedFilter == null) {
            throw new IllegalStateException("[" + mode + "] did not push");
        }
        byte[] file = write();
        if (rowsPerGroup >= ROWS_PER_GROUP) {
            assertLargePureDictionary(file);
        }
        storageObject = DatasourceBenchmarks.inMemoryStorageObject(file, "memory://dict-filter-bench.parquet");
        projected = "keywordEquals".equals(mode) ? List.of("action") : List.of("bytes", "action");
        driverContext(predicate);
    }

    private DriverContext driverContext;

    private void driverContext(Expression predicate) {
        driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
        Layout.Builder layout = new Layout.Builder();
        for (String name : projected) {
            layout.append(List.of("bytes".equals(name) ? BYTES : ACTION));
        }
        retainedFilter = EvalMapper.toEvaluator(FoldContext.small(), predicate, layout.build()).get(driverContext);
    }

    @Benchmark
    public int filteredScan() throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(pushedFilter);
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(projected)
            .batchSize(4096)
            .rowLimit(FormatReader.NO_LIMIT)
            .build();
        int survivors = 0;
        try (CloseableIterator<Page> iter = reader.read(storageObject, ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                survivors += countSurvivors(page);
                page.releaseBlocks();
            }
        }
        return survivors;
    }

    static void selfTest() {
        DictionaryRowGroupFilterBenchmark bench = new DictionaryRowGroupFilterBenchmark();
        bench.rowsPerGroup = 2_000;
        bench.groups = 1;
        for (String mode : new String[] { "rangeOnLargeDict", "keywordEquals" }) {
            bench.mode = mode;
            try {
                bench.setup();
                int actual = bench.filteredScan();
                int expected = expected(mode, bench.rowsPerGroup, bench.groups);
                if (actual != expected) {
                    throw new AssertionError("DictionaryRowGroupFilterBenchmark[" + mode + "] kept " + actual + ", expected " + expected);
                }
            } catch (IOException e) {
                throw new AssertionError("DictionaryRowGroupFilterBenchmark[" + mode + "] failed", e);
            }
        }
    }

    /** Fewer distinct values than rows, so each value repeats and the dictionary stays smaller than plain. */
    private int distinct() {
        return Math.min(DISTINCT, rowsPerGroup);
    }

    private static int expected(String mode, int rowsPerGroup, int groups) {
        int distinct = Math.min(DISTINCT, rowsPerGroup);
        int perGroup = 0;
        for (int i = 0; i < rowsPerGroup; i++) {
            boolean keep = switch (mode) {
                case "rangeOnLargeDict" -> (i % distinct) >= distinct / 2 && i % 2 == 0;
                case "keywordEquals" -> i % 2 == 0;
                default -> throw new IllegalArgumentException("unknown mode: " + mode);
            };
            if (keep) {
                perGroup++;
            }
        }
        return perGroup * groups;
    }

    private byte[] write() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("bytes")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("action")
            .named("row");
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory rows = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(DatasourceBenchmarks.byteArrayOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(64L * 1024 * 1024)
                .withPageSize(PAGE_BYTES)
                // The default page holds 20k rows. That first page is all distinct, so the writer rejects
                // the dictionary. One page per row group lets the repeats win the size check.
                .withPageRowCountLimit(rowsPerGroup)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withDictionaryPageSize(DICTIONARY_PAGE_BYTES)
                .withDictionaryEncoding(true)
                .build()
        ) {
            int distinct = distinct();
            for (int g = 0; g < groups; g++) {
                for (int i = 0; i < rowsPerGroup; i++) {
                    writer.write(rows.newGroup().append("bytes", (long) (i % distinct)).append("action", i % 2 == 0 ? "a" : "b"));
                }
            }
        }
        return out.toByteArray();
    }

    /** The measured fixture must keep a pure dictionary of {@link #DISTINCT} int64s, larger than 64KiB. */
    private void assertLargePureDictionary(byte[] file) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (ParquetFileReader reader = new ParquetFileReader(new ByteArrayInputFile(file), options)) {
            if (reader.getRowGroups().size() != groups) {
                throw new IllegalStateException("row groups " + reader.getRowGroups().size() + ", expected " + groups);
            }
            for (BlockMetaData block : reader.getRowGroups()) {
                ColumnChunkMetaData bytes = null;
                for (ColumnChunkMetaData column : block.getColumns()) {
                    if (column.getPath().toDotString().equals("bytes")) {
                        bytes = column;
                        break;
                    }
                }
                if (bytes == null) {
                    throw new IllegalStateException("bytes column missing");
                }
                long dictStart = bytes.getDictionaryPageOffset() > 0 ? bytes.getDictionaryPageOffset() : bytes.getStartingPos();
                long dictBytes = bytes.getFirstDataPageOffset() - dictStart;
                boolean plain = bytes.getEncodingStats() != null && bytes.getEncodingStats().hasNonDictionaryEncodedPages();
                if (plain || dictBytes < 64L * 1024) {
                    throw new IllegalStateException(
                        "bytes dictionary is not a large pure dictionary: plain="
                            + plain
                            + " bytes="
                            + dictBytes
                            + " encodings="
                            + bytes.getEncodings()
                    );
                }
            }
        }
    }

    private int countSurvivors(Page page) {
        try (Block result = retainedFilter.eval(page)) {
            BooleanBlock kept = (BooleanBlock) result;
            int n = 0;
            for (int i = 0; i < kept.getPositionCount(); i++) {
                if (kept.isNull(i) == false && kept.getValueCount(i) == 1 && kept.getBoolean(kept.getFirstValueIndex(i))) {
                    n++;
                }
            }
            return n;
        }
    }

    private static final class ByteArrayInputFile implements InputFile {
        private final byte[] data;

        ByteArrayInputFile(byte[] data) {
            this.data = data;
        }

        @Override
        public long getLength() {
            return data.length;
        }

        @Override
        public SeekableInputStream newStream() {
            return new ByteArraySeekable(data);
        }
    }

    private static final class ByteArraySeekable extends SeekableInputStream {
        private final byte[] data;
        private int pos;

        ByteArraySeekable(byte[] data) {
            this.data = data;
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public void seek(long newPos) {
            pos = (int) newPos;
        }

        @Override
        public int read() {
            return pos >= data.length ? -1 : data[pos++] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (pos >= data.length) {
                return -1;
            }
            int n = Math.min(len, data.length - pos);
            System.arraycopy(data, pos, b, off, n);
            pos += n;
            return n;
        }

        @Override
        public int read(ByteBuffer buf) {
            if (pos >= data.length) {
                return -1;
            }
            int n = Math.min(buf.remaining(), data.length - pos);
            buf.put(data, pos, n);
            pos += n;
            return n;
        }

        @Override
        public void readFully(byte[] bytes) throws IOException {
            readFully(bytes, 0, bytes.length);
        }

        @Override
        public void readFully(byte[] bytes, int start, int len) throws IOException {
            if (pos + len > data.length) {
                throw new EOFException();
            }
            System.arraycopy(data, pos, bytes, start, len);
            pos += len;
        }

        @Override
        public void readFully(ByteBuffer buf) throws IOException {
            int len = buf.remaining();
            if (pos + len > data.length) {
                throw new EOFException();
            }
            buf.put(data, pos, len);
            pos += len;
        }
    }

    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }
}
