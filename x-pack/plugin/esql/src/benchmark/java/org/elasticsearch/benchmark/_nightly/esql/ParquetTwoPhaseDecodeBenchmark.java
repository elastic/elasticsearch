/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Two-phase projection decode, bulk versus per-run, across survivor density.
 *
 * <p>The reader is given a pushed {@code keep == 0} filter, native-async storage, a narrow predicate
 * column and wide payload columns, so the scan takes the two-phase path. {@code selectivity} is the
 * share of rows that survive. {@code clustered} lays those survivors in one run per
 * {@value #BATCH}-row batch. {@code shuffled} scatters them.
 *
 * <p>With the row group pinned at {@value #ROW_GROUP_ROWS} rows ({@code 8} batches) and pages at
 * {@value #PAGE_ROWS} rows:
 * <ul>
 *   <li>shuffled has many more than 32 runs per row group, so phase 2 fetches every page. At 1%
 *       the batch stays under the 10% bulk threshold and decodes per run. At 10% and above each
 *       batch has the same survivor count, just over the threshold, and bulk-decodes. That is the
 *       always-bulk number for those cells.</li>
 *   <li>clustered has one run per batch. At 75% and below that is at most 8 runs and under 80%
 *       density, so page filtering stays on and the per-run arm runs. At 90% page filtering turns
 *       off on density, and the single run still keeps the per-run fast path.</li>
 * </ul>
 *
 * The original pipeline's {@code COUNT(*) BY} tail does the same work once a page exists, for either
 * decode, so the timed section stops at the reader.
 */
@Fork(2)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 8, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class ParquetTwoPhaseDecodeBenchmark {

    /** Matches the pages the bulk-versus-per-run choice was measured on. */
    static final int BATCH = 4_096;

    /** Eight batches, so a clustered group stays within the 32-run page-filter cap below 80% density. */
    static final int ROW_GROUP_ROWS = BATCH * 8;

    /** Several pages per batch, so a clustered gap is something page filtering can skip. */
    private static final int PAGE_ROWS = 1_024;

    /**
     * {@link org.elasticsearch.xpack.esql.datasource.parquet.RowRanges} drops page filtering above this
     * many runs. Shuffled cells must clear it or the bench times per-run for every selectivity.
     */
    private static final int PAGE_FILTER_MAX_RUNS = 32;

    private static final int MEASUREMENT_ROWS = ROW_GROUP_ROWS * 2;
    private static final int PAYLOAD_COLUMNS = 4;
    private static final String PAD = "x".repeat(40);

    /** {@link #MEASUREMENT_ROWS} when measured; the self-test shrinks it. One row group, two batches. */
    int rows = MEASUREMENT_ROWS;

    @Param({ "1", "10", "25", "50", "75", "90" })
    public String selectivity;

    @Param({ "shuffled", "clustered" })
    public String clustering;

    private BlockFactory blockFactory;
    private StorageObject storageObject;
    private long fixtureBytes;
    private Object pushedFilter;
    private List<String> projectedColumns;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        int pct = percent();
        blockFactory = DatasourceBenchmarks.newBlockFactory();
        projectedColumns = new ArrayList<>();
        projectedColumns.add("keep");
        for (int c = 0; c < PAYLOAD_COLUMNS; c++) {
            projectedColumns.add("c" + c);
        }
        byte[] bytes = fixture(pct);
        fixtureBytes = bytes.length;
        storageObject = DatasourceBenchmarks.inMemoryNativeAsyncStorageObject(bytes, "memory://two-phase-decode.parquet");
        if (storageObject.supportsNativeAsync() == false) {
            throw new IllegalStateException("two-phase stays off unless storage reports native async");
        }
        ReferenceAttribute keep = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        Expression predicate = new Equals(Source.EMPTY, keep, new Literal(Source.EMPTY, 0L, DataType.LONG), null);
        pushedFilter = new ParquetFilterPushdownSupport().pushFilters(List.of(predicate)).pushedFilter();
        if (pushedFilter == null) {
            throw new IllegalStateException("keep == 0 did not push");
        }
    }

    /**
     * Every parameter combination on a small fixture. The survivor count is computed from the same
     * mask the fixture was written with, not from the reader. Shuffled cells must have enough runs
     * that page filtering turns off.
     */
    static void selfTest() {
        for (String selectivity : Utils.possibleValues(ParquetTwoPhaseDecodeBenchmark.class, "selectivity")) {
            for (String clustering : Utils.possibleValues(ParquetTwoPhaseDecodeBenchmark.class, "clustering")) {
                ParquetTwoPhaseDecodeBenchmark bench = new ParquetTwoPhaseDecodeBenchmark();
                bench.rows = BATCH * 2;
                bench.selectivity = selectivity;
                bench.clustering = clustering;
                String cell = selectivity + "/" + clustering;
                try {
                    bench.setup();
                    int actual = bench.filteredScan(new ReadMetrics());
                    int pct = bench.percent();
                    int expected = 0;
                    for (int i = 0; i < bench.rows; i++) {
                        if (keep(bench.clustering, pct, i)) {
                            expected++;
                        }
                    }
                    if (actual != expected) {
                        throw new AssertionError(cell + " kept " + actual + " rows, expected " + expected);
                    }
                    int runs = runs(bench.clustering, pct, bench.rows);
                    if ("shuffled".equals(clustering)) {
                        if (runs <= PAGE_FILTER_MAX_RUNS) {
                            throw new AssertionError(cell + " has " + runs + " runs; page filtering would stay on");
                        }
                    } else if (runs != 2) {
                        throw new AssertionError(cell + " has " + runs + " runs; clustered is one run per batch");
                    }
                } catch (IOException e) {
                    throw new AssertionError(cell + " failed", e);
                }
            }
        }
    }

    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    @Benchmark
    public int filteredScan(ReadMetrics metrics) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(pushedFilter);
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(projectedColumns)
            .batchSize(BATCH)
            .rowLimit(FormatReader.NO_LIMIT)
            .build();
        int survivors = 0;
        try (CloseableIterator<Page> iter = reader.read(storageObject, ctx)) {
            while (iter.hasNext()) {
                Page page = iter.next();
                survivors += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        metrics.record(survivors, fixtureBytes);
        return survivors;
    }

    private int percent() {
        return Integer.parseInt(selectivity);
    }

    private byte[] fixture(int pct) throws IOException {
        StringBuilder schemaText = new StringBuilder("message bench { required int64 keep;");
        for (int c = 0; c < PAYLOAD_COLUMNS; c++) {
            schemaText.append(" required binary c").append(c).append(" (UTF8);");
        }
        MessageType schema = MessageTypeParser.parseMessageType(schemaText.append(" }").toString());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        OutputFile outputFile = DatasourceBenchmarks.byteArrayOutputFile(out);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64L * 1024 * 1024)
                .withRowGroupRowCountLimit(ROW_GROUP_ROWS)
                .withPageRowCountLimit(PAGE_ROWS)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                Group g = factory.newGroup();
                g.add("keep", keep(clustering, pct, i) ? 0L : 1L);
                for (int c = 0; c < PAYLOAD_COLUMNS; c++) {
                    g.add("c" + c, PAD + "-" + c + "-" + i);
                }
                writer.write(g);
            }
        }
        return out.toByteArray();
    }

    /**
     * {@code true} when row {@code row} survives a {@code pct} percent filter in {@code clustering}.
     * Each full batch keeps the same count, rounded up, so 10% clears the bulk threshold on every
     * batch. Shuffled maps the in-batch index through an odd step coprime with {@link #BATCH}, which
     * spreads that count instead of clumping it.
     */
    static boolean keep(String clustering, int pct, int row) {
        int inBatch = row % BATCH;
        int keepCount = (BATCH * pct + 99) / 100;
        return switch (clustering) {
            case "clustered" -> inBatch < keepCount;
            case "shuffled" -> (inBatch * 257) % BATCH < keepCount;
            default -> throw new IllegalArgumentException("unknown clustering: " + clustering);
        };
    }

    private static int runs(String clustering, int pct, int rowCount) {
        int runs = 0;
        boolean previous = false;
        for (int i = 0; i < rowCount; i++) {
            boolean surviving = keep(clustering, pct, i);
            if (surviving && previous == false) {
                runs++;
            }
            previous = surviving;
        }
        return runs;
    }
}
