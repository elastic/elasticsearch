/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatOptions;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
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
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Measures {@link CsvFormatReader#read} over a wide file in each dialect a dataset can be declared with, as a split of
 * a larger file is read: the schema is already known and the split starts and ends on a record. A change that speeds
 * up one dialect can leave the others where they were, so every dialect is its own arm:
 * <ul>
 *   <li>{@code csv_headerless}: quoted CSV with no header row, read on the presumption that no record spans a line;</li>
 *   <li>{@code csv_multiline}: the same bytes read with {@code multiline_fields: true};</li>
 *   <li>{@code csv_header}: the same rows behind a header row, which is how a CSV dataset with no settings is read;</li>
 *   <li>{@code tsv_plain}: tab-separated with no quoting, the TSV default.</li>
 * </ul>
 * {@link CsvReadBenchmark} covers a narrow typed-header file and the choice of tokenizer; this one holds the reader
 * fixed and varies the dialect and how many of sixteen columns the read keeps.
 */
@Fork(1)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class CsvDialectReadBenchmark {

    private static final int COLUMNS = 16;
    private static final String[] WORDS = { "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel" };
    private static final String[] PHRASES = {
        "weather tomorrow",
        "погода завтра",
        "купить билеты на поезд",
        "how to read a csv file",
        "日本語のテキスト" };

    // After the constants above: the self-test generates a fixture from them.
    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    @Param({ "100000" })
    public int rowCount;

    @Param({ "csv_headerless", "csv_multiline", "csv_header", "tsv_plain" })
    public String dialect;

    /** Which columns the read keeps: none, one integer, six of mixed type, or every column. */
    @Param({ "count", "narrow", "wide", "all" })
    public String projection;

    private StorageObject storageObject;
    private long fixtureBytes;
    private FormatReader reader;
    private FormatReadContext context;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        BenchmarkLogging.configure();
        boolean tsv = switch (dialect) {
            case "csv_headerless", "csv_multiline", "csv_header" -> false;
            case "tsv_plain" -> true;
            default -> throw new IllegalArgumentException("unknown dialect: " + dialect);
        };
        boolean header = dialect.equals("csv_header");
        byte[] textBytes = generateFixture(rowCount, tsv ? '\t' : ',', header);
        fixtureBytes = textBytes.length;
        storageObject = DatasourceBenchmarks.inMemoryStorageObject(textBytes, "memory://bench." + (tsv ? "tsv" : "csv"));
        CsvFormatReader base = new CsvFormatReader(
            DatasourceBenchmarks.newBlockFactory(),
            tsv ? CsvFormatOptions.TSV : CsvFormatOptions.DEFAULT,
            tsv ? "tsv" : "csv",
            List.of(tsv ? ".tsv" : ".csv")
        );
        reader = base.withConfig(
            dialect.equals("csv_multiline") ? Map.of("header_row", false, "multiline_fields", true) : Map.of("header_row", header)
        );
        List<DatasetField> schema = reader.metadata(storageObject).schema();
        List<String> names = schema.stream().map(DatasetField::name).toList();
        List<String> projectedColumns = switch (projection) {
            case "count" -> List.of();
            case "narrow" -> List.of(names.get(8));
            case "wide" -> List.of(names.get(0), names.get(3), names.get(5), names.get(7), names.get(9), names.get(12));
            case "all" -> names;
            default -> throw new IllegalArgumentException("unknown projection: " + projection);
        };
        context = FormatReadContext.builder()
            .projectedColumns(projectedColumns)
            .batchSize(1000)
            .readSchema(schema)
            .firstSplit(true)
            .lastSplit(true)
            .recordAligned(true)
            .build();
    }

    @Benchmark
    public int readAll(ReadMetrics metrics) throws IOException {
        int totalRows = 0;
        try (CloseableIterator<Page> iter = reader.read(storageObject, context)) {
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
        for (String dialect : Utils.possibleValues(CsvDialectReadBenchmark.class, "dialect")) {
            for (String projection : Utils.possibleValues(CsvDialectReadBenchmark.class, "projection")) {
                CsvDialectReadBenchmark bench = new CsvDialectReadBenchmark();
                bench.rowCount = DatasourceBenchmarks.SELF_TEST_ROW_COUNT;
                bench.dialect = dialect;
                bench.projection = projection;
                String variant = dialect + "/" + projection;
                try {
                    bench.setup();
                    int actual = bench.readAll(new ReadMetrics());
                    if (actual != bench.rowCount) {
                        throw new AssertionError(
                            "CsvDialectReadBenchmark[" + variant + "] read " + actual + " rows, expected " + bench.rowCount
                        );
                    }
                } catch (IOException e) {
                    throw new AssertionError("CsvDialectReadBenchmark[" + variant + "] failed", e);
                }
            }
        }
    }

    /**
     * Sixteen columns from a fixed seed, shaped like a web-analytics export: integers, short and long ASCII text, a
     * mostly empty column of often multi-byte text and, in CSV, a quoted field that contains the delimiter.
     */
    static byte[] generateFixture(int rowCount, char separator, boolean header) {
        StringBuilder sb = new StringBuilder(rowCount * 128);
        if (header) {
            for (int c = 0; c < COLUMNS; c++) {
                if (c > 0) {
                    sb.append(separator);
                }
                sb.append("col").append(c);
            }
            sb.append('\n');
        }
        SplittableRandom rnd = new SplittableRandom(0x5EEDL);
        for (int row = 0; row < rowCount; row++) {
            for (int c = 0; c < COLUMNS; c++) {
                if (c > 0) {
                    sb.append(separator);
                }
                switch (c) {
                    case 0 -> sb.append(row);
                    case 2 -> sb.append(rnd.nextLong());
                    case 3 -> sb.append(WORDS[rnd.nextInt(WORDS.length)]);
                    case 4 -> sb.append("http://example.com/")
                        .append(WORDS[rnd.nextInt(WORDS.length)])
                        .append('/')
                        .append(rnd.nextInt(1_000_000))
                        .append("?q=")
                        .append(WORDS[rnd.nextInt(WORDS.length)]);
                    case 5 -> {
                        if (rnd.nextInt(10) < 3) {
                            sb.append(PHRASES[rnd.nextInt(PHRASES.length)]);
                        }
                    }
                    case 7 -> {
                        String pair = WORDS[rnd.nextInt(WORDS.length)] + ", " + WORDS[rnd.nextInt(WORDS.length)];
                        if (separator == ',') {
                            sb.append('"').append(pair).append('"');
                        } else {
                            sb.append(pair);
                        }
                    }
                    case 8 -> sb.append(rnd.nextInt(20) == 0 ? rnd.nextInt(100) : 0);
                    case 9 -> sb.append(WORDS[rnd.nextInt(WORDS.length)]).append('-').append(rnd.nextInt(10_000));
                    case 1, 6, 10, 11, 12, 13, 14, 15 -> sb.append(rnd.nextInt(100_000));
                    default -> throw new AssertionError("no generator for column " + c);
                }
            }
            sb.append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }
}
