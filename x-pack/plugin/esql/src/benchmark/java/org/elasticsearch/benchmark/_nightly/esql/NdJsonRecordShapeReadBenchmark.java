/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Measures {@link NdJsonFormatReader#read} over records whose shape decides what the decoder spends per field name,
 * with a narrow projection so that reading names and skipping values is most of the work. The schema is resolved once
 * up front, so only the decode is timed.
 * <ul>
 *   <li>{@code wideFlat}: a hundred members in the same order on every record, as an exported table has.</li>
 *   <li>{@code wideFlatNoColumns}: the same records read with no column projected, as a row count reads them.</li>
 *   <li>{@code wideFlatShuffled}: the same members in a different order on every record, as a writer that emits a
 *       hash map does.</li>
 *   <li>{@code wideFlatOptional}: the same order with one member in ten left out of each record.</li>
 *   <li>{@code wideFlatOrderSwitch}: one order for the first half of the file and the reverse for the second.</li>
 *   <li>{@code thousandFlat}: a thousand members in the same order on every record, in a tenth as many records.</li>
 *   <li>{@code nestedSkipped}: small objects, arrays of numbers and arrays of objects, none of them projected.</li>
 *   <li>{@code nestedProjected}: the same records with columns read from inside the nested objects.</li>
 *   <li>{@code wideNestedSkipped}: the hundred members of {@code wideFlat} inside one nested object that is not
 *       projected, so the decoder walks past them all.</li>
 *   <li>{@code manyNames}: forty members per record drawn from thousands of distinct names, as a file keyed by
 *       tenant or event id has.</li>
 * </ul>
 * {@code wideFlat}, {@code wideFlatShuffled} and {@code wideFlatOrderSwitch} hold the same members and differ only in
 * the order they arrive in, so a difference between them is the cost of whatever in the decoder depends on that order.
 * {@code wideFlatOptional} has shorter records, so its rows are not the same work as theirs.
 */
@Fork(1)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class NdJsonRecordShapeReadBenchmark {

    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    private static final int ROW_COUNT = 20_000;
    private static final int WIDE_MEMBERS = 100;
    private static final int THOUSAND_MEMBERS = 1000;
    private static final int DISTINCT_NAMES = 4000;

    @Param(
        {
            "wideFlat",
            "wideFlatNoColumns",
            "wideFlatShuffled",
            "wideFlatOptional",
            "wideFlatOrderSwitch",
            "thousandFlat",
            "nestedSkipped",
            "nestedProjected",
            "wideNestedSkipped",
            "manyNames" }
    )
    public String shape;

    int rowCount = ROW_COUNT;

    private BlockFactory blockFactory;
    private StorageObject storageObject;
    private long fixtureBytes;
    private List<String> projectedColumns;
    private List<DatasetField> schema;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        BenchmarkLogging.configure();
        blockFactory = DatasourceBenchmarks.newBlockFactory();
        byte[] bytes = generateFixture(shape, rowsOf(shape, rowCount));
        fixtureBytes = bytes.length;
        storageObject = DatasourceBenchmarks.inMemoryStorageObject(bytes, "memory://shape.ndjson");
        // Inference refuses a file with thousands of distinct names, and the query a file like that gets names its
        // columns anyway, so that shape is read with the one column it projects.
        StorageObject schemaSource = shape.equals("manyNames")
            ? DatasourceBenchmarks.inMemoryStorageObject("{\"id\":0}\n".getBytes(StandardCharsets.UTF_8), "memory://schema.ndjson")
            : storageObject;
        schema = new NdJsonFormatReader(Settings.EMPTY, blockFactory, null).metadata(schemaSource).schema();
        projectedColumns = switch (shape) {
            case "wideFlat", "wideFlatShuffled", "wideFlatOptional", "wideFlatOrderSwitch" -> List.of("f000", "f041", "f042", "f099");
            case "wideFlatNoColumns" -> List.of();
            case "thousandFlat" -> List.of("f000", "f410", "f420", "f999");
            case "nestedSkipped", "wideNestedSkipped", "manyNames" -> List.of("id");
            case "nestedProjected" -> List.of("id", "meta.a", "geo.lat");
            default -> throw new IllegalArgumentException("unknown shape: " + shape);
        };
    }

    @Benchmark
    public int readAll(ReadMetrics metrics) throws IOException {
        NdJsonFormatReader reader = new NdJsonFormatReader(Settings.EMPTY, blockFactory, schema);
        FormatReadContext ctx = FormatReadContext.builder().projectedColumns(projectedColumns).batchSize(1000).readSchema(schema).build();
        int totalRows = 0;
        try (CloseableIterator<Page> iter = reader.read(storageObject, ctx)) {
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
        for (String shape : Utils.possibleValues(NdJsonRecordShapeReadBenchmark.class, "shape")) {
            NdJsonRecordShapeReadBenchmark bench = new NdJsonRecordShapeReadBenchmark();
            bench.rowCount = DatasourceBenchmarks.SELF_TEST_ROW_COUNT;
            bench.shape = shape;
            try {
                bench.setup();
                int actual = bench.readAll(new ReadMetrics());
                int expected = rowsOf(shape, bench.rowCount);
                if (actual != expected) {
                    throw new AssertionError(
                        "NdJsonRecordShapeReadBenchmark[" + shape + "] read " + actual + " rows, expected " + expected
                    );
                }
            } catch (IOException e) {
                throw new AssertionError("NdJsonRecordShapeReadBenchmark[" + shape + "] failed", e);
            }
        }
    }

    /** The records a shape is given: the thousand-member one gets a tenth, so its file holds as many members. */
    private static int rowsOf(String shape, int rowCount) {
        return shape.equals("thousandFlat") ? Math.max(1, rowCount / 10) : rowCount;
    }

    static byte[] generateFixture(String shape, int rowCount) {
        // Seeded, so every run and every build under comparison reads the same bytes.
        Random random = new Random(17);
        int members = shape.equals("thousandFlat") ? THOUSAND_MEMBERS : WIDE_MEMBERS;
        List<Integer> order = new ArrayList<>(members);
        for (int m = 0; m < members; m++) {
            order.add(m);
        }
        StringBuilder sb = new StringBuilder();
        for (int row = 0; row < rowCount; row++) {
            switch (shape) {
                case "wideFlat", "wideFlatNoColumns", "thousandFlat" -> appendWide(sb, row, order, random, false);
                case "wideFlatShuffled" -> {
                    Collections.shuffle(order, random);
                    appendWide(sb, row, order, random, false);
                }
                case "wideFlatOptional" -> appendWide(sb, row, order, random, true);
                case "wideFlatOrderSwitch" -> {
                    if (row == rowCount / 2) {
                        Collections.reverse(order);
                    }
                    appendWide(sb, row, order, random, false);
                }
                case "nestedSkipped", "nestedProjected" -> appendNested(sb, row);
                case "wideNestedSkipped" -> {
                    sb.append("{\"id\":").append(row).append(",\"attrs\":");
                    appendWide(sb, row, order, random, false);
                    sb.append('}');
                }
                case "manyNames" -> appendManyNames(sb, row);
                default -> throw new IllegalArgumentException("unknown shape: " + shape);
            }
            sb.append('\n');
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void appendWide(StringBuilder sb, int row, List<Integer> order, Random random, boolean optional) {
        sb.append('{');
        boolean first = true;
        for (int member : order) {
            // The first record of the file names every member, so the inferred schema holds every projected column.
            if (optional && row > 0 && random.nextInt(10) == 0) {
                continue;
            }
            if (first == false) {
                sb.append(',');
            }
            first = false;
            sb.append("\"f").append(member / 100).append(member / 10 % 10).append(member % 10).append("\":");
            if (member % 10 == 3) {
                sb.append("\"value-").append(row % 1000).append('"');
            } else {
                sb.append(row + member);
            }
        }
        sb.append('}');
    }

    private static void appendNested(StringBuilder sb, int row) {
        sb.append("{\"id\":").append(row);
        sb.append(",\"meta\":{\"a\":").append(row % 7).append(",\"b\":").append(row % 11).append('}');
        sb.append(",\"tags\":[").append(row % 3).append(',').append(row % 5).append(',').append(row % 13).append(']');
        sb.append(",\"geo\":{\"lat\":").append(row % 90).append(",\"lon\":").append(row % 180);
        sb.append(",\"city\":\"city-").append(row % 500).append("\",\"zip\":").append(10000 + row % 9000).append(",\"cc\":\"US\"}");
        sb.append(",\"events\":[");
        for (int e = 0; e < 3; e++) {
            if (e > 0) {
                sb.append(',');
            }
            sb.append("{\"t\":").append(row + e).append(",\"kind\":\"k").append(e).append("\",\"n\":").append(e).append('}');
        }
        sb.append("],\"empty\":{},\"one\":{\"x\":").append(row).append("}}");
    }

    private static void appendManyNames(StringBuilder sb, int row) {
        sb.append("{\"id\":").append(row);
        for (int m = 0; m < 40; m++) {
            sb.append(",\"k").append((row * 7 + m) % DISTINCT_NAMES).append("\":").append(m);
        }
        sb.append('}');
    }
}
