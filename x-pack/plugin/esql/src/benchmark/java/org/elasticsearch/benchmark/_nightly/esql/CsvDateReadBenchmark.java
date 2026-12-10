/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatOptions;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Measures {@link CsvFormatReader#read} throughput over a timestamp-heavy, flow-log-like TSV fixture (two timestamp
 * columns and a {@code long}), isolating the per-cell {@code date} / {@code date_nanos} conversion that
 * {@link CsvReadBenchmark} does not exercise.
 */
@Fork(1)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class CsvDateReadBenchmark {

    private static final ZoneOffset PLUS_TWO = ZoneOffset.ofHours(2);

    /** Cell layout per {@link #shape}; a shape without one writes bare epoch millis. */
    private static final Map<String, DateTimeFormatter> LAYOUTS = Map.of(
        "datetime_iso_z",
        layout("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", ZoneOffset.UTC),
        "datetime_iso_offset",
        layout("yyyy-MM-dd'T'HH:mm:ss.SSSxxx", PLUS_TWO),
        "datetime_space",
        layout("yyyy-MM-dd HH:mm:ss.SSS", ZoneOffset.UTC),
        "datetime_space_micros",
        layout("yyyy-MM-dd HH:mm:ss.SSSSSS", ZoneOffset.UTC),
        "date_nanos_iso_z",
        layout("yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS'Z'", ZoneOffset.UTC),
        "date_nanos_iso_offset",
        layout("yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSxxx", PLUS_TWO)
    );

    // After the constants above, which the self-test reads.
    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    @Param({ "100000" })
    public int rowCount;

    /**
     * Column type and cell layout. No ISO parser takes {@code datetime_epoch} (a numeric cell) and
     * {@code datetime_space_micros} (ISO-like, six fraction digits): both measure the general-purpose parse.
     */
    @Param(
        {
            "datetime_iso_z",
            "datetime_iso_offset",
            "datetime_space",
            "datetime_space_micros",
            "datetime_epoch",
            "date_nanos_iso_z",
            "date_nanos_iso_offset" }
    )
    public String shape;

    private BlockFactory blockFactory;
    private StorageObject storageObject;
    private long fixtureBytes;

    @Setup(Level.Trial)
    public void setup() {
        BenchmarkLogging.configure();
        blockFactory = DatasourceBenchmarks.newBlockFactory();
        byte[] textBytes = generateFixture(rowCount, shape);
        fixtureBytes = textBytes.length;
        storageObject = DatasourceBenchmarks.inMemoryStorageObject(textBytes, "memory://bench-dates.tsv");
    }

    @Benchmark
    public int readAll(ReadMetrics metrics) throws IOException {
        CsvFormatReader reader = new CsvFormatReader(blockFactory, CsvFormatOptions.TSV, "tsv", List.of(".tsv"));
        int totalRows = 0;
        // The default fail-fast policy doubles as the fixture check: an unreadable cell aborts the read.
        try (CloseableIterator<Page> iter = reader.read(storageObject, FormatReadContext.builder().batchSize(1000).build())) {
            while (iter.hasNext()) {
                Page page = iter.next();
                totalRows += page.getPositionCount();
                page.releaseBlocks();
            }
        }
        metrics.record(totalRows, fixtureBytes);
        return totalRows;
    }

    static void selfTest() {
        for (String shape : Utils.possibleValues(CsvDateReadBenchmark.class, "shape")) {
            CsvDateReadBenchmark bench = new CsvDateReadBenchmark();
            bench.rowCount = DatasourceBenchmarks.SELF_TEST_ROW_COUNT;
            bench.shape = shape;
            try {
                bench.setup();
                int actual = bench.readAll(new ReadMetrics());
                if (actual != bench.rowCount) {
                    throw new AssertionError("CsvDateReadBenchmark[" + shape + "] read " + actual + " rows, expected " + bench.rowCount);
                }
            } catch (IOException e) {
                throw new AssertionError("CsvDateReadBenchmark[" + shape + "] failed", e);
            }
        }
    }

    /** Deterministic {@code start}/{@code end}/{@code bytes} rows with increasing start times, as a flow log has. */
    static byte[] generateFixture(int rowCount, String shape) {
        String type = shape.startsWith("date_nanos") ? "date_nanos" : "datetime";
        DateTimeFormatter layout = LAYOUTS.get(shape);
        if (layout == null && shape.equals("datetime_epoch") == false) {
            throw new IllegalArgumentException("unknown shape: " + shape);
        }
        StringBuilder sb = new StringBuilder(rowCount * 80);
        sb.append("start:").append(type).append("\tend:").append(type).append("\tbytes:long\n");
        SplittableRandom rnd = new SplittableRandom(0x5EEDL);
        Instant start = Instant.parse("2024-01-15T10:11:12Z");
        for (int i = 0; i < rowCount; i++) {
            start = start.plusNanos(rnd.nextLong(2_000_000_000L));
            Instant end = start.plusNanos(rnd.nextLong(60_000_000_000L));
            sb.append(cell(layout, start)).append('\t').append(cell(layout, end)).append('\t');
            sb.append(rnd.nextInt(1_000_000)).append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static String cell(DateTimeFormatter layout, Instant instant) {
        return layout == null ? Long.toString(instant.toEpochMilli()) : layout.format(instant);
    }

    private static DateTimeFormatter layout(String pattern, ZoneOffset zone) {
        return DateTimeFormatter.ofPattern(pattern, Locale.ROOT).withZone(zone);
    }
}
