/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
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
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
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
import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Cost of dictionary row-group pruning. {@code rangeOnLargeDict} is a distinct int64 per row under a
 * range predicate: the dictionary cannot prune and must not be expanded. {@code keywordEquals} is a
 * two-value keyword under equality, which does probe a small dictionary.
 */
@Fork(2)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 8, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class DictionaryRowGroupFilterBenchmark {

    private static final int ROWS = 200_000;
    private static final ReferenceAttribute BYTES = new ReferenceAttribute(Source.EMPTY, "bytes", DataType.LONG);
    private static final ReferenceAttribute ACTION = new ReferenceAttribute(Source.EMPTY, "action", DataType.KEYWORD);

    /** {@link #ROWS} when measured; the self-test shrinks it. */
    int rows = ROWS;

    @Param({ "rangeOnLargeDict", "keywordEquals" })
    public String mode;

    private BlockFactory blockFactory;
    private StorageObject storageObject;
    private Object pushedFilter;
    private Expression predicate;
    private ExpressionEvaluator retainedFilter;
    private DriverContext driverContext;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        BenchmarkLogging.configure();
        blockFactory = DatasourceBenchmarks.newBlockFactory();
        predicate = switch (mode) {
            case "rangeOnLargeDict" -> new GreaterThanOrEqual(
                Source.EMPTY,
                BYTES,
                new Literal(Source.EMPTY, rows / 2L, DataType.LONG),
                null
            );
            case "keywordEquals" -> new Equals(Source.EMPTY, ACTION, new Literal(Source.EMPTY, new BytesRef("a"), DataType.KEYWORD), null);
            default -> throw new IllegalArgumentException("unknown mode: " + mode);
        };
        pushedFilter = new ParquetFilterPushdownSupport().pushFilters(List.of(predicate)).pushedFilter();
        if (pushedFilter == null) {
            throw new IllegalStateException("[" + mode + "] did not push");
        }
        storageObject = DatasourceBenchmarks.inMemoryStorageObject(write(), "memory://dict-filter-bench.parquet");
        driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
        Layout.Builder layout = new Layout.Builder();
        layout.append(List.of(BYTES));
        layout.append(List.of(ACTION));
        retainedFilter = EvalMapper.toEvaluator(FoldContext.small(), predicate, layout.build()).get(driverContext);
    }

    @Benchmark
    public int filteredScan() throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory).withPushedFilter(pushedFilter);
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(List.of("bytes", "action"))
            .batchSize(1000)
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
        for (String mode : new String[] { "rangeOnLargeDict", "keywordEquals" }) {
            DictionaryRowGroupFilterBenchmark bench = new DictionaryRowGroupFilterBenchmark();
            bench.rows = DatasourceBenchmarks.SELF_TEST_ROW_COUNT;
            bench.mode = mode;
            try {
                bench.setup();
                int actual = bench.filteredScan();
                int expected = expected(mode, bench.rows);
                if (actual != expected) {
                    throw new AssertionError("DictionaryRowGroupFilterBenchmark[" + mode + "] kept " + actual + ", expected " + expected);
                }
            } catch (IOException e) {
                throw new AssertionError("DictionaryRowGroupFilterBenchmark[" + mode + "] failed", e);
            }
        }
    }

    private static int expected(String mode, int rows) {
        int n = 0;
        for (int i = 0; i < rows; i++) {
            boolean keep = switch (mode) {
                case "rangeOnLargeDict" -> i >= rows / 2;
                case "keywordEquals" -> i % 2 == 0;
                default -> throw new IllegalArgumentException("unknown mode: " + mode);
            };
            if (keep) {
                n++;
            }
        }
        return n;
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
        SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(DatasourceBenchmarks.byteArrayOutputFile(out))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(64L * 1024 * 1024)
                .withDictionaryEncoding(true)
                .build()
        ) {
            for (int i = 0; i < rows; i++) {
                writer.write(groups.newGroup().append("bytes", (long) i).append("action", i % 2 == 0 ? "a" : "b"));
            }
        }
        return out.toByteArray();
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

    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }
}
