/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.esql;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Streams;
import org.elasticsearch.http.HttpRequest;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.formatter.TextFormat;
import org.elasticsearch.xpack.esql.formatter.arrow.ArrowResponse;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.Proxy;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Compares the cost of serializing the same {@link EsqlQueryResponse} as JSON, CSV and Arrow.
 * <p>
 * Each format is driven the way the REST layer drives it: a {@link ChunkedRestResponseBodyPart} is drained chunk by chunk,
 * every chunk written to a {@link RecyclerBytesStreamOutput} backed by non-recycling 16 KiB pages and released right away.
 * The timed region therefore covers formatter construction, per-value formatting and chunk paging, but not the network,
 * compression, nor query execution. Pages are built once in setup and shared by all invocations.
 * <p>
 * Results are reported per row ({@link OperationsPerInvocation} is the row count), so they can be compared with other row counts.
 * Use {@code -prof gc} to compare bytes allocated per row.
 * <p>
 * The {@code schema} parameter selects the column mix:
 * <ul>
 * <li>{@code numeric}: long, integer, double and boolean columns, where Arrow can copy primitive buffers.</li>
 * <li>{@code strings}: keyword columns with short and with longer values.</li>
 * <li>{@code mixed}: a realistic blend of all of the above plus a date column.</li>
 * </ul>
 */
@Fork(1)
@Warmup(iterations = 5)
@Measurement(iterations = 10)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
public class ResponseFormatBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final int ROWS = 100_000;

    private static final int PAGE_SIZE = 4096;

    /** Same default chunk size hint as the REST layer uses when encoding body parts. */
    private static final int SIZE_HINT = 16 * 1024;

    private static final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    private static final Recycler<BytesRef> RECYCLER = BytesRefRecycler.NON_RECYCLING_INSTANCE;

    /**
     * {@link TextFormat#format} only reads parameters and headers from its request. Building a real {@link RestRequest} needs an
     * {@link HttpRequest}, which has no lightweight implementation outside the test framework, so this is a proxy that answers
     * only what {@link RestRequest#requestWithoutParameters} asks for: no headers, an empty URI and a GET method.
     */
    private static final RestRequest REST_REQUEST = RestRequest.requestWithoutParameters(
        XContentParserConfiguration.EMPTY,
        (HttpRequest) Proxy.newProxyInstance(
            HttpRequest.class.getClassLoader(),
            new Class<?>[] { HttpRequest.class },
            (proxy, method, args) -> {
                return switch (method.getName()) {
                    case "getHeaders" -> Map.of();
                    case "uri" -> "";
                    case "hasContent" -> false;
                    case "method" -> RestRequest.Method.GET;
                    default -> throw new UnsupportedOperationException("not needed by the benchmark: " + method.getName());
                };
            }
        ),
        null
    );

    static {
        if ("true".equals(System.getProperty("skipSelfTest")) == false) {
            selfTest();
        }
    }

    @Param({ "json", "csv", "arrow" })
    public String format;

    @Param({ "numeric", "strings", "mixed" })
    public String schema;

    private List<ColumnInfoImpl> columns;
    private List<Page> pages;

    @Setup
    public void setup() {
        columns = columns(schema);
        pages = pages(schema, ROWS);
    }

    @TearDown
    public void tearDown() {
        pages.forEach(Page::releaseBlocks);
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public void write(Blackhole bh) throws IOException {
        bh.consume(serialize(format, columns, pages));
    }

    /**
     * Serializes the response in the given format and returns the number of bytes produced.
     */
    static long serialize(String format, List<ColumnInfoImpl> columns, List<Page> pages) throws IOException {
        return switch (format) {
            case "json" -> drainJson(response(columns, pages));
            case "csv" -> drain(
                ChunkedRestResponseBodyPart.fromTextChunks("text/csv", TextFormat.CSV.format(REST_REQUEST, response(columns, pages)))
            );
            case "arrow" -> {
                var arrowColumns = columns.stream().map(c -> new ArrowResponse.Column(c.type(), c.name())).toList();
                try (ArrowResponse arrow = new ArrowResponse(arrowColumns, pages)) {
                    yield drain(arrow);
                }
            }
            default -> throw new IllegalArgumentException("unknown format [" + format + "]");
        };
    }

    /**
     * The response wraps the shared pages without taking ownership: it is never closed, so the pages stay usable for the next call.
     */
    private static EsqlQueryResponse response(List<ColumnInfoImpl> columns, List<Page> pages) {
        return new EsqlQueryResponse(columns, pages, 0L, 0L, null, false, false, ZoneOffset.UTC, 0L, 0L, null);
    }

    private static long drain(ChunkedRestResponseBodyPart part) throws IOException {
        long total = 0;
        while (part.isPartComplete() == false) {
            try (ReleasableBytesReference chunk = part.encodeChunk(SIZE_HINT, RECYCLER)) {
                total += chunk.length();
            }
        }
        return total;
    }

    /**
     * Same chunking loop as {@code ChunkedRestResponseBodyPart.fromXContent}, which needs a {@code RestChannel} to create its builder.
     */
    private static long drainJson(EsqlQueryResponse response) throws IOException {
        long total = 0;
        Iterator<? extends ToXContent> serialization = response.toXContentChunked(ToXContent.EMPTY_PARAMS);
        RecyclerBytesStreamOutput[] target = new RecyclerBytesStreamOutput[1];
        OutputStream out = new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                target[0].write(b);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                target[0].write(b, off, len);
            }
        };
        try (XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON, Streams.noCloseStream(out))) {
            while (serialization.hasNext()) {
                try (RecyclerBytesStreamOutput chunk = new RecyclerBytesStreamOutput(RECYCLER)) {
                    target[0] = chunk;
                    while (serialization.hasNext()) {
                        serialization.next().toXContent(builder, ToXContent.EMPTY_PARAMS);
                        if (chunk.size() >= SIZE_HINT) {
                            break;
                        }
                    }
                    if (serialization.hasNext() == false) {
                        builder.close();
                    }
                    total += chunk.size();
                }
            }
        }
        return total;
    }

    private static List<ColumnInfoImpl> columns(String schema) {
        List<ColumnInfoImpl> cols = new ArrayList<>();
        switch (schema) {
            case "numeric" -> {
                cols.add(new ColumnInfoImpl("l", DataType.LONG, null));
                cols.add(new ColumnInfoImpl("i", DataType.INTEGER, null));
                cols.add(new ColumnInfoImpl("d", DataType.DOUBLE, null));
                cols.add(new ColumnInfoImpl("b", DataType.BOOLEAN, null));
            }
            case "strings" -> {
                cols.add(new ColumnInfoImpl("short", DataType.KEYWORD, null));
                cols.add(new ColumnInfoImpl("long", DataType.KEYWORD, null));
            }
            case "mixed" -> {
                cols.add(new ColumnInfoImpl("@timestamp", DataType.DATETIME, null));
                cols.add(new ColumnInfoImpl("host", DataType.KEYWORD, null));
                cols.add(new ColumnInfoImpl("message", DataType.KEYWORD, null));
                cols.add(new ColumnInfoImpl("status", DataType.INTEGER, null));
                cols.add(new ColumnInfoImpl("bytes", DataType.LONG, null));
                cols.add(new ColumnInfoImpl("latency", DataType.DOUBLE, null));
                cols.add(new ColumnInfoImpl("ok", DataType.BOOLEAN, null));
            }
            default -> throw new IllegalArgumentException("unknown schema [" + schema + "]");
        }
        return cols;
    }

    private static List<Page> pages(String schema, int rows) {
        List<Page> pages = new ArrayList<>();
        for (int start = 0; start < rows; start += PAGE_SIZE) {
            int n = Math.min(PAGE_SIZE, rows - start);
            pages.add(new Page(blocks(schema, start, n)));
        }
        return pages;
    }

    private static Block[] blocks(String schema, int start, int n) {
        return switch (schema) {
            case "numeric" -> new Block[] { longs(start, n), ints(start, n), doubles(start, n), booleans(start, n) };
            case "strings" -> new Block[] { keywords(start, n, 8), keywords(start, n, 64) };
            case "mixed" -> new Block[] {
                dates(start, n),
                keywords(start, n, 12),
                keywords(start, n, 80),
                ints(start, n),
                longs(start, n),
                doubles(start, n),
                booleans(start, n) };
            default -> throw new IllegalArgumentException("unknown schema [" + schema + "]");
        };
    }

    private static LongBlock longs(int start, int n) {
        try (LongBlock.Builder b = blockFactory.newLongBlockBuilder(n)) {
            for (int i = 0; i < n; i++) {
                b.appendLong((start + i) * 7919L);
            }
            return b.build();
        }
    }

    private static LongBlock dates(int start, int n) {
        try (LongBlock.Builder b = blockFactory.newLongBlockBuilder(n)) {
            for (int i = 0; i < n; i++) {
                b.appendLong(1_700_000_000_000L + (start + i) * 1000L);
            }
            return b.build();
        }
    }

    private static IntBlock ints(int start, int n) {
        try (IntBlock.Builder b = blockFactory.newIntBlockBuilder(n)) {
            for (int i = 0; i < n; i++) {
                b.appendInt(200 + ((start + i) % 5) * 100);
            }
            return b.build();
        }
    }

    private static DoubleBlock doubles(int start, int n) {
        try (DoubleBlock.Builder b = blockFactory.newDoubleBlockBuilder(n)) {
            for (int i = 0; i < n; i++) {
                b.appendDouble((start + i) * 0.37);
            }
            return b.build();
        }
    }

    private static BooleanBlock booleans(int start, int n) {
        try (BooleanBlock.Builder b = blockFactory.newBooleanBlockBuilder(n)) {
            for (int i = 0; i < n; i++) {
                b.appendBoolean((start + i) % 3 != 0);
            }
            return b.build();
        }
    }

    private static BytesRefBlock keywords(int start, int n, int length) {
        try (BytesRefBlock.Builder b = blockFactory.newBytesRefBlockBuilder(n)) {
            for (int i = 0; i < n; i++) {
                StringBuilder sb = new StringBuilder(length);
                int seed = start + i;
                while (sb.length() < length) {
                    sb.append((char) ('a' + (seed++ % 26)));
                }
                b.appendBytesRef(new BytesRef(sb.toString()));
            }
            return b.build();
        }
    }

    static void selfTest() {
        for (String schema : new String[] { "numeric", "strings", "mixed" }) {
            List<ColumnInfoImpl> columns = columns(schema);
            List<Page> pages = pages(schema, 2 * PAGE_SIZE + 3);
            try {
                for (String format : new String[] { "json", "csv", "arrow" }) {
                    long bytes = serialize(format, columns, pages);
                    // Every value takes at least one byte in every format, so this fails if rows were silently left out.
                    long minBytes = (long) (2 * PAGE_SIZE + 3) * columns.size();
                    if (bytes < minBytes) {
                        throw new AssertionError(
                            "format ["
                                + format
                                + "] schema ["
                                + schema
                                + "] produced ["
                                + bytes
                                + "] bytes, expected at least ["
                                + minBytes
                                + "]"
                        );
                    }
                    // a second pass over the same pages must work, since the benchmark reuses them
                    if (serialize(format, columns, pages) != bytes) {
                        throw new AssertionError("format [" + format + "] schema [" + schema + "] is not repeatable");
                    }
                }
            } catch (IOException e) {
                throw new AssertionError(e);
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }
}
