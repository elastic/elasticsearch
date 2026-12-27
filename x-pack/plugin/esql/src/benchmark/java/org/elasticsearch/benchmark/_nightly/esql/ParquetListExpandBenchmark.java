/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.benchmark.ExtraParam;
import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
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
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Reads a list of structs from a Parquet file as rows. The {@code flat} layout is a file that already holds those rows, so it
 * also repeats the other columns. Every file gives about the same number of rows, however many elements a list has.
 * The repeated string column has no dictionary.
 * <p>
 * The file is in memory, so this shows nothing of what a read from a remote store costs. Compare reads or rows per second:
 * the files are padded, so bytes per second mean nothing.
 */
@Fork(1)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class ParquetListExpandBenchmark {

    private static final int OUTPUT_ROWS = 100_000;
    private static final int LIMIT = 100;
    private static final int SMALL_PAGE_ELEMENTS = 500;
    /** The reader fetches a file of up to 4 MB whole, so every file is made larger by a column that is not projected. */
    private static final int PADDING = 5 * 1024 * 1024;

    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    /** Rows read after expanding. */
    int outputRows = OUTPUT_ROWS;

    @Param({ "list", "flat" })
    public String layout;

    @Param({ "1", "10", "100" })
    @ExtraParam({ "3" })
    public int elements;

    @Param({ "long", "plain" })
    @ExtraParam({ "dictionary" })
    public String child;

    @Param({ "default" })
    @ExtraParam({ "small" })
    public String pageSize;

    @Param({ "all", "filter1pct", "filter50pct", "limit100" })
    public String query;

    private BlockFactory blockFactory;
    private StorageObject storageObject;
    private long fixtureBytes;
    private List<String> projection;
    /** One reader for every read, so that the footer is parsed once and a read measures the pages. */
    private FormatReader reader;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        setup(fixture());
    }

    private void setup(byte[] bytes) {
        BenchmarkLogging.configure();
        blockFactory = DatasourceBenchmarks.newBlockFactory();
        fixtureBytes = bytes.length;
        storageObject = DatasourceBenchmarks.inMemoryStorageObject(bytes, "memory://list-expand.parquet", "1");
        projection = List.of("bucket", "name", isList() ? "items.x" : "x");
        Object pushedFilter = switch (query) {
            case "filter1pct" -> bucketBelow(1);
            case "filter50pct" -> bucketBelow(50);
            case "all", "limit100" -> null;
            default -> throw new IllegalArgumentException("unknown query: " + query);
        };
        FormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(pushedFilter);
        if (isList()) {
            DatasetField x = DatasetField.value("x", "long".equals(child) ? DataType.LONG : DataType.KEYWORD, true);
            DatasetField items = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("x", x)));
            reader = reader.withExpansion(List.of(items));
        }
        this.reader = reader;
    }

    @Benchmark
    public int read(ReadMetrics metrics) throws IOException {
        int rows = 0;
        try (CloseableIterator<Page> pages = pages()) {
            while (pages.hasNext()) {
                Page page = pages.next();
                rows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        metrics.record(rows, fixtureBytes);
        return rows;
    }

    private CloseableIterator<Page> pages() throws IOException {
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(projection)
            .batchSize(1000)
            .rowLimit("limit100".equals(query) ? LIMIT : FormatReader.NO_LIMIT)
            .build();
        return reader.read(storageObject, context);
    }

    static void selfTest() {
        for (String layout : Utils.possibleValues(ParquetListExpandBenchmark.class, "layout")) {
            for (String elements : Utils.possibleValues(ParquetListExpandBenchmark.class, "elements")) {
                for (String child : Utils.possibleValues(ParquetListExpandBenchmark.class, "child")) {
                    for (String pageSize : Utils.possibleValues(ParquetListExpandBenchmark.class, "pageSize")) {
                        // The file does not depend on the query, so the queries share one.
                        byte[] file = null;
                        for (String query : Utils.possibleValues(ParquetListExpandBenchmark.class, "query")) {
                            file = selfTest(layout, Integer.parseInt(elements), child, pageSize, query, file);
                        }
                    }
                }
            }
        }
    }

    /** @param file the file of an earlier query of this cell, or {@code null} to write it; returned for the next */
    private static byte[] selfTest(String layout, int elements, String child, String pageSize, String query, byte[] file) {
        ParquetListExpandBenchmark bench = new ParquetListExpandBenchmark();
        // A hundred lists of a hundred elements, so that each bucket has a row.
        bench.outputRows = 10_000;
        bench.layout = layout;
        bench.elements = elements;
        bench.child = child;
        bench.pageSize = pageSize;
        bench.query = query;
        int fileRows = bench.outputRows / elements;
        int expected = switch (query) {
            case "filter1pct" -> elements * survivors(fileRows, 1);
            case "filter50pct" -> elements * survivors(fileRows, 50);
            case "limit100" -> LIMIT;
            case "all" -> elements * fileRows;
            default -> throw new IllegalArgumentException("unknown query: " + query);
        };
        String cell = "ParquetListExpandBenchmark[" + String.join("/", layout, Integer.toString(elements), child, pageSize, query) + "]";
        try {
            if (file == null) {
                file = bench.fixture();
            }
            bench.setup(file);
            // The first read has no footer cached, so the content is checked on it.
            // A child that the reader cannot resolve reads as null, with the right number of rows.
            // And the repeated column, which a row count does not show: where every row is read, each output row has the name of its
            // file row. With a filter or a limit the rows that are read are not known here, so the names are not compared.
            boolean readsNames = query.equals("all");
            int row = 0;
            int actual = 0;
            BytesRef scratch = new BytesRef();
            try (CloseableIterator<Page> pages = bench.pages()) {
                while (pages.hasNext()) {
                    Page page = pages.next();
                    try {
                        int rows = page.getPositionCount();
                        actual += rows;
                        if (rows > 0 && page.getBlock(2).mayHaveNulls()) {
                            throw new AssertionError(cell + " read a null child");
                        }
                        BytesRefBlock names = page.getBlock(1);
                        for (int p = 0; p < rows && readsNames; p++, row++) {
                            String name = names.getBytesRef(names.getFirstValueIndex(p), scratch).utf8ToString();
                            String expectedName = "the name of row " + row / elements;
                            if (expectedName.equals(name) == false) {
                                throw new AssertionError(cell + " read [" + name + "] in row " + row + ", expected [" + expectedName + "]");
                            }
                        }
                    } finally {
                        page.releaseBlocks();
                    }
                }
            }
            if (actual != expected) {
                throw new AssertionError(cell + " read " + actual + " rows, expected " + expected);
            }
            // And a read that finds the footer cached, which is what the benchmark measures.
            int warm = bench.read(new ReadMetrics());
            if (warm != expected) {
                throw new AssertionError(cell + " read " + warm + " rows, expected " + expected);
            }
            return file;
        } catch (IOException e) {
            throw new AssertionError(cell + " failed", e);
        }
    }

    private static int survivors(int rows, int below) {
        return rows / 100 * below + Math.min(rows % 100, below);
    }

    private boolean isList() {
        return switch (layout) {
            case "list" -> true;
            case "flat" -> false;
            default -> throw new IllegalArgumentException("unknown layout: " + layout);
        };
    }

    private static Object bucketBelow(int bound) {
        ReferenceAttribute bucket = new ReferenceAttribute(Source.EMPTY, "bucket", DataType.INTEGER);
        LessThan filter = new LessThan(Source.EMPTY, bucket, new Literal(Source.EMPTY, bound, DataType.INTEGER), null);
        return new ParquetFilterPushdownSupport().pushFilters(List.of(filter)).pushedFilter();
    }

    private byte[] fixture() throws IOException {
        String x = "long".equals(child) ? "optional int64 x;" : "optional binary x (STRING);";
        MessageType schema = MessageTypeParser.parseMessageType(
            "message m { required int32 bucket; required binary name (STRING); "
                + (isList() ? "optional group items (LIST) { repeated group list { optional group element { " + x + " } } }" : x)
                + " optional binary padding; }"
        );
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(DatasourceBenchmarks.byteArrayOutputFile(out))
            .withConf(new PlainParquetConfiguration())
            .withType(schema)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
            .withDictionaryEncoding("name", false)
            .withDictionaryEncoding("padding", false)
            .withDictionaryEncoding(childPath(), "dictionary".equals(child));
        if (hasSmallPages()) {
            // The writer looks at the row limit only when it checks the page size, by default not before 100 rows.
            builder.withPageRowCountLimit(isList() ? SMALL_PAGE_ELEMENTS / elements : SMALL_PAGE_ELEMENTS)
                .withMinRowCountForPageSizeCheck(1);
        }
        ParquetWriter<Group> writer = builder.build();
        try (writer) {
            for (int row = 0; row < outputRows / elements; row++) {
                if (isList()) {
                    Group group = newRow(groups, row, row == 0);
                    Group items = group.addGroup("items");
                    for (int e = 0; e < elements; e++) {
                        addChild(items.addGroup("list").addGroup("element"), row * elements + e);
                    }
                    writer.write(group);
                } else {
                    for (int e = 0; e < elements; e++) {
                        Group group = newRow(groups, row, row + e == 0);
                        addChild(group, row * elements + e);
                        writer.write(group);
                    }
                }
            }
        }
        checkPages(writer.getFooter());
        return out.toByteArray();
    }

    private String childPath() {
        return isList() ? "items.list.element.x" : "x";
    }

    private boolean hasSmallPages() {
        return switch (pageSize) {
            case "small" -> true;
            case "default" -> false;
            default -> throw new IllegalArgumentException("unknown page size: " + pageSize);
        };
    }

    /** The writer can fall back from a dictionary and has its own idea of when a page ends, so look at what it wrote. */
    private void checkPages(ParquetMetadata footer) {
        for (BlockMetaData rowGroup : footer.getBlocks()) {
            for (ColumnChunkMetaData chunk : rowGroup.getColumns()) {
                if (chunk.getPath().toDotString().equals(childPath()) == false) {
                    continue;
                }
                EncodingStats pages = chunk.getEncodingStats();
                boolean dictionary = "dictionary".equals(child);
                if (pages.hasDictionaryEncodedPages() != dictionary || pages.hasNonDictionaryEncodedPages() == dictionary) {
                    throw new AssertionError("wrong encoding for [" + child + "]: " + pages);
                }
                int count = pages.getDataEncodings().stream().mapToInt(pages::getNumDataPagesEncodedAs).sum();
                long perPage = chunk.getValueCount() / count;
                if (hasSmallPages() && (perPage < SMALL_PAGE_ELEMENTS / 2 || perPage > SMALL_PAGE_ELEMENTS)) {
                    throw new AssertionError("[" + count + "] pages for [" + chunk.getValueCount() + "] elements");
                }
            }
        }
    }

    private static Group newRow(SimpleGroupFactory groups, int row, boolean padded) {
        Group group = groups.newGroup().append("bucket", row % 100).append("name", "the name of row " + row);
        return padded ? group.append("padding", Binary.fromConstantByteArray(new byte[PADDING])) : group;
    }

    private void addChild(Group group, int value) {
        switch (child) {
            case "long" -> group.add("x", (long) value);
            // The same strings, so that only the encoding differs.
            case "dictionary", "plain" -> group.add("x", "the value of element " + value % 50);
            default -> throw new IllegalArgumentException("unknown child: " + child);
        }
    }
}
