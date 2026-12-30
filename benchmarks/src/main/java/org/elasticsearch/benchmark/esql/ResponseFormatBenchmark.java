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
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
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
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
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
import org.openjdk.jmh.infra.BenchmarkParams;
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
 * Compares the cost of serializing the same {@link EsqlQueryResponse} as JSON, CSV and Arrow, and measures what the Arrow
 * formatters hold in memory while doing so.
 * <p>
 * Each format is driven the way the REST layer drives it: a {@link ChunkedRestResponseBodyPart} is drained chunk by chunk with
 * the size hint netty uses for writes, every chunk written to a {@link RecyclerBytesStreamOutput} and released right away.
 * The timed region therefore covers formatter construction, per-value formatting and chunk paging, but not the network,
 * compression, nor query execution. Pages are built once in setup and shared by all invocations.
 * <p>
 * Results are reported per row ({@link OperationsPerInvocation} is the row count), so they can be compared with other row
 * counts. Run with {@code -prof gc} to compare bytes allocated per row.
 *
 * <h2>Parameters</h2>
 * <ul>
 * <li>{@code format}: {@code json}, {@code csv} or {@code arrow}.</li>
 * <li>{@code schema}: the column mix, see {@link #schema}.</li>
 * <li>{@code recycler}: {@code pooled} (the default) hands output pages back to a {@link PageCacheRecycler}, like a node does,
 * so {@code gc.alloc.rate.norm} shows what the formatters allocate on top of the output. {@code nonRecycling} allocates a
 * fresh 16 KiB page per chunk page, which adds the output size to the allocation figure and is only useful to compare
 * against older runs.</li>
 * <li>{@code pageRows}: rows per {@link Page}. ES|QL targets about 256 KiB of block data per page
 * ({@code Operator.TARGET_PAGE_SIZE}), so narrow schemas have many more rows per page than wide ones, and a realistic page
 * size depends on the schema. Raise this for narrow schemas to see the effect of larger pages.</li>
 * </ul>
 *
 * <h2>Auxiliary counters</h2>
 * <ul>
 * <li>{@code maxChunkBytes}: size of the largest chunk handed to the transport. A chunk is held in memory until it has been
 * written, so this is the peak memory the format needs to buffer per response, on top of the pages themselves.</li>
 * <li>{@code chunks}: number of chunks per response.</li>
 * <li>{@code outputBytes}: size of the whole response.</li>
 * </ul>
 */
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
public class ResponseFormatBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final int ROWS = 100_000;

    /** Size of the pages the compute engine produces ({@code Operator.TARGET_PAGE_SIZE}). */
    private static final long TARGET_PAGE_BYTES = 256 * 1024;

    /** Number of columns of the schemas that measure the fixed cost of a column. */
    static final int VERY_WIDE_COLUMNS = 500;

    /**
     * Pages are generated up to this number, then shared: a schema with hundreds of columns would otherwise need gigabytes to
     * hold {@link #ROWS} rows, and what is measured doesn't depend on the values being different from one page to the next.
     */
    private static final int MAX_DISTINCT_PAGES = 25;

    /** Same chunk size hint that netty passes to {@code encodeChunk} ({@code Netty4WriteThrottlingHandler.MAX_BYTES_PER_WRITE}). */
    private static final int SIZE_HINT = 1 << 18;

    private static final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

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

    /**
     * The column mix:
     * <ul>
     * <li>{@code numeric}: long, integer, double and boolean columns without nulls, where Arrow can copy primitive buffers.</li>
     * <li>{@code strings}: keyword columns with short and with longer values.</li>
     * <li>{@code mixed}: a realistic blend of all of the above plus a date column.</li>
     * <li>{@code nullable}: scalar columns of every kind where one position in four is null.</li>
     * <li>{@code multivalued}: numeric and keyword columns where positions hold one to four values, some are null.</li>
     * <li>{@code ip}: {@code ip} column, half IPv4-mapped and half IPv6, which Arrow converts value by value.</li>
     * <li>{@code ordinals}: keyword columns backed by an ordinal dictionary, as produced by reading a keyword field.</li>
     * <li>{@code booleans}: eight boolean columns, where Arrow packs values into bitmaps.</li>
     * <li>{@code wide}: 24 columns of mixed types, to see how per-column fixed costs add up.</li>
     * <li>{@code veryWide}, {@code wideLongs}, {@code wideStrings}: {@value #VERY_WIDE_COLUMNS} columns, mixed, all long or
     * all keyword. These measure the fixed cost of a column in a page, that doesn't depend on the number of rows. Run them
     * with a small {@code pageRows} (16 for example) so that this cost dominates, and compute it as
     * {@code gc.alloc.rate.norm * pageRows / columns} bytes per column and page.</li>
     * </ul>
     */
    @Param({ "numeric", "strings", "mixed", "nullable", "multivalued", "ip", "ordinals", "booleans", "wide" })
    public String schema;

    @Param({ "pooled" })
    public String recycler;

    @Param({ "4096" })
    public String pageRows;

    private List<ColumnInfoImpl> columns;
    private List<Page> pages;
    private Recycler<BytesRef> outputRecycler;

    @Setup
    public void setup() {
        columns = columns(schema).stream().map(Col::info).toList();
        pages = pages(schema, ROWS, pageRows(schema, pageRows));
        outputRecycler = recycler(recycler);
    }

    @TearDown
    public void tearDown() {
        pages.forEach(Page::releaseBlocks);
    }

    /**
     * Resolves the {@code pageRows} parameter: a number of rows, or {@code target} for the number of rows that makes a page of
     * this schema about {@link #TARGET_PAGE_BYTES}, which is what a real query produces.
     */
    static int pageRows(String schema, String spec) {
        if (spec.equals("target") == false) {
            return Integer.parseInt(spec);
        }
        int sample = 1_024;
        long bytes = 0;
        for (Col col : columns(schema)) {
            try (Block block = col.generator().generate(0, sample, 0)) {
                bytes += block.ramBytesUsed();
            }
        }
        return (int) Math.max(1, Math.min(ROWS, TARGET_PAGE_BYTES * sample / Math.max(1, bytes)));
    }

    /**
     * Counters that JMH reports next to the timing. They describe one response: the same pages are serialized every time,
     * so the last invocation is representative.
     * <p>
     * JMH adds up the final value of an auxiliary counter over all measurement iterations of all forks, so the public fields
     * hold the figures divided by that number of iterations, which makes the report show the real figure.
     */
    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class ResponseStats {
        public double maxChunkBytes;
        public double chunks;
        public double outputBytes;

        private double reportedIterations = 1;
        private long maxChunk;
        private long chunkCount;
        private long total;

        @Setup(Level.Trial)
        public void init(BenchmarkParams params) {
            reportedIterations = (double) params.getMeasurement().getCount() * params.getForks();
        }

        @Setup(Level.Iteration)
        public void reset() {
            startResponse();
        }

        void chunk(int bytes) {
            maxChunk = Math.max(maxChunk, bytes);
            chunkCount++;
            total += bytes;
            publish();
        }

        void startResponse() {
            maxChunk = 0;
            chunkCount = 0;
            total = 0;
            publish();
        }

        private void publish() {
            maxChunkBytes = maxChunk / reportedIterations;
            chunks = chunkCount / reportedIterations;
            outputBytes = total / reportedIterations;
        }

        long totalBytes() {
            return total;
        }
    }

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public void write(ResponseStats stats, Blackhole bh) throws IOException {
        stats.startResponse();
        serialize(format, columns, pages, outputRecycler, stats);
        bh.consume(stats.totalBytes());
    }

    static Recycler<BytesRef> recycler(String name) {
        return switch (name) {
            case "pooled" -> new BytesRefRecycler(new PageCacheRecycler(Settings.EMPTY));
            case "nonRecycling" -> BytesRefRecycler.NON_RECYCLING_INSTANCE;
            default -> throw new IllegalArgumentException("unknown recycler [" + name + "]");
        };
    }

    /**
     * Serializes the response in the given format, reporting every chunk to {@code stats}.
     */
    static void serialize(String format, List<ColumnInfoImpl> columns, List<Page> pages, Recycler<BytesRef> recycler, ResponseStats stats)
        throws IOException {
        switch (format) {
            case "json" -> drainJson(response(columns, pages), recycler, stats);
            case "csv" -> drain(
                ChunkedRestResponseBodyPart.fromTextChunks("text/csv", TextFormat.CSV.format(REST_REQUEST, response(columns, pages))),
                recycler,
                stats
            );
            case "arrow" -> {
                var arrowColumns = columns.stream().map(c -> new ArrowResponse.Column(c.type(), c.name())).toList();
                try (ArrowResponse arrow = new ArrowResponse(arrowColumns, pages)) {
                    drain(arrow, recycler, stats);
                }
            }
            default -> throw new IllegalArgumentException("unknown format [" + format + "]");
        }
    }

    /**
     * The response wraps the shared pages without taking ownership: it is never closed, so the pages stay usable for the next call.
     */
    private static EsqlQueryResponse response(List<ColumnInfoImpl> columns, List<Page> pages) {
        return new EsqlQueryResponse(columns, pages, 0L, 0L, null, false, false, ZoneOffset.UTC, 0L, 0L, null);
    }

    private static void drain(ChunkedRestResponseBodyPart part, Recycler<BytesRef> recycler, ResponseStats stats) throws IOException {
        while (part.isPartComplete() == false) {
            try (ReleasableBytesReference chunk = part.encodeChunk(SIZE_HINT, recycler)) {
                stats.chunk(chunk.length());
            }
        }
    }

    /**
     * Same chunking loop as {@code ChunkedRestResponseBodyPart.fromXContent}, which needs a {@code RestChannel} to create its builder.
     */
    private static void drainJson(EsqlQueryResponse response, Recycler<BytesRef> recycler, ResponseStats stats) throws IOException {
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
                try (RecyclerBytesStreamOutput chunk = new RecyclerBytesStreamOutput(recycler)) {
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
                    stats.chunk(chunk.size());
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // Test data
    // ------------------------------------------------------------------------------------------------------------------

    /** Which positions of a column hold nulls or several values. */
    private enum Kind {
        /** Every position has exactly one value. */
        DENSE,
        /** One position in four is null. The offset depends on the column, so that columns don't all null out together. */
        NULLS,
        /** One position in seven is null, the others hold between one and four values. */
        MULTI
    }

    interface ColumnGenerator {
        Block generate(int start, int rows, int column);
    }

    record Col(String name, DataType type, ColumnGenerator generator) {
        ColumnInfoImpl info() {
            return new ColumnInfoImpl(name, type, null);
        }
    }

    private interface ValueAppender<B extends Block.Builder> {
        void append(B builder, long row, int valueInPosition);
    }

    /**
     * Builds a block of {@code rows} positions, deciding for each position whether it is null, single valued or multivalued
     * according to {@code kind}. {@code row} is the global row number, so that values don't repeat from one page to the next.
     */
    private static <B extends Block.Builder> Block build(B builder, int start, int rows, Kind kind, int column, ValueAppender<B> append) {
        try (builder) {
            for (int i = 0; i < rows; i++) {
                long row = (long) start + i;
                switch (kind) {
                    case DENSE -> append.append(builder, row, 0);
                    case NULLS -> {
                        if ((row + column) % 4 == 0) {
                            builder.appendNull();
                        } else {
                            append.append(builder, row, 0);
                        }
                    }
                    case MULTI -> {
                        if (row % 7 == 0) {
                            builder.appendNull();
                        } else {
                            int values = 1 + (int) (row % 4);
                            builder.beginPositionEntry();
                            for (int v = 0; v < values; v++) {
                                append.append(builder, row, v);
                            }
                            builder.endPositionEntry();
                        }
                    }
                    default -> throw new AssertionError(kind);
                }
            }
            return builder.build();
        }
    }

    private static Col longs(String name, Kind kind) {
        return new Col(
            name,
            DataType.LONG,
            (start, rows, c) -> build(
                blockFactory.newLongBlockBuilder(rows),
                start,
                rows,
                kind,
                c,
                (LongBlock.Builder b, long row, int v) -> {
                    b.appendLong(row * 7919L + v);
                }
            )
        );
    }

    private static Col dates(String name, Kind kind) {
        return new Col(
            name,
            DataType.DATETIME,
            (start, rows, c) -> build(
                blockFactory.newLongBlockBuilder(rows),
                start,
                rows,
                kind,
                c,
                (LongBlock.Builder b, long row, int v) -> {
                    b.appendLong(1_700_000_000_000L + row * 1000L + v);
                }
            )
        );
    }

    private static Col ints(String name, Kind kind) {
        return new Col(
            name,
            DataType.INTEGER,
            (start, rows, c) -> build(
                blockFactory.newIntBlockBuilder(rows),
                start,
                rows,
                kind,
                c,
                (IntBlock.Builder b, long row, int v) -> {
                    b.appendInt(200 + (int) ((row + v) % 5) * 100);
                }
            )
        );
    }

    private static Col doubles(String name, Kind kind) {
        return new Col(
            name,
            DataType.DOUBLE,
            (start, rows, c) -> build(
                blockFactory.newDoubleBlockBuilder(rows),
                start,
                rows,
                kind,
                c,
                (DoubleBlock.Builder b, long row, int v) -> b.appendDouble(row * 0.37 + v)
            )
        );
    }

    private static Col booleans(String name, Kind kind) {
        return new Col(
            name,
            DataType.BOOLEAN,
            (start, rows, c) -> build(
                blockFactory.newBooleanBlockBuilder(rows),
                start,
                rows,
                kind,
                c,
                (BooleanBlock.Builder b, long row, int v) -> b.appendBoolean((row + v + c) % 3 != 0)
            )
        );
    }

    private static Col keywords(String name, int length, Kind kind) {
        return new Col(
            name,
            DataType.KEYWORD,
            (start, rows, c) -> build(
                blockFactory.newBytesRefBlockBuilder(rows),
                start,
                rows,
                kind,
                c,
                (BytesRefBlock.Builder b, long row, int v) -> b.appendBytesRef(letters(row + v, length))
            )
        );
    }

    /**
     * Keywords backed by an {@link OrdinalBytesRefVector}, the way reading a keyword field from Lucene produces them: a small
     * dictionary of distinct values and one ordinal per position.
     */
    private static Col ordinalKeywords(String name, int length, int dictionarySize) {
        return new Col(name, DataType.KEYWORD, (start, rows, c) -> {
            BytesRefVector dictionary;
            try (BytesRefVector.Builder b = blockFactory.newBytesRefVectorBuilder(dictionarySize)) {
                for (int i = 0; i < dictionarySize; i++) {
                    b.appendBytesRef(letters(i, length));
                }
                dictionary = b.build();
            }
            int[] ordinals = new int[rows];
            for (int i = 0; i < rows; i++) {
                ordinals[i] = (int) (((long) start + i) * 31 % dictionarySize);
            }
            IntVector ordinalVector = blockFactory.newIntArrayVector(ordinals, rows);
            return new OrdinalBytesRefVector(ordinalVector, dictionary).asBlock();
        });
    }

    /** IPs in their 16 byte form: IPv4 as IPv4-mapped IPv6 addresses for even rows, plain IPv6 for odd ones. */
    private static Col ips(String name) {
        return new Col(
            name,
            DataType.IP,
            (start, rows, c) -> build(
                blockFactory.newBytesRefBlockBuilder(rows),
                start,
                rows,
                Kind.DENSE,
                c,
                (BytesRefBlock.Builder b, long row, int v) -> {
                    byte[] address = new byte[16];
                    if (row % 2 == 0) {
                        address[10] = (byte) 0xff;
                        address[11] = (byte) 0xff;
                        address[12] = 10;
                        address[13] = (byte) (row >> 16);
                        address[14] = (byte) (row >> 8);
                        address[15] = (byte) row;
                    } else {
                        address[0] = 0x20;
                        address[1] = 0x01;
                        for (int i = 2; i < 16; i++) {
                            address[i] = (byte) (row * (i + 1));
                        }
                    }
                    b.appendBytesRef(new BytesRef(address));
                }
            )
        );
    }

    private static BytesRef letters(long seed, int length) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ('a' + (seed + i) % 26);
        }
        return new BytesRef(bytes);
    }

    static List<Col> columns(String schema) {
        return switch (schema) {
            case "numeric" -> List.of(longs("l", Kind.DENSE), ints("i", Kind.DENSE), doubles("d", Kind.DENSE), booleans("b", Kind.DENSE));
            case "strings" -> List.of(keywords("short", 8, Kind.DENSE), keywords("long", 64, Kind.DENSE));
            case "mixed" -> List.of(
                dates("@timestamp", Kind.DENSE),
                keywords("host", 12, Kind.DENSE),
                keywords("message", 80, Kind.DENSE),
                ints("status", Kind.DENSE),
                longs("bytes", Kind.DENSE),
                doubles("latency", Kind.DENSE),
                booleans("ok", Kind.DENSE)
            );
            case "nullable" -> List.of(
                longs("l", Kind.NULLS),
                ints("i", Kind.NULLS),
                doubles("d", Kind.NULLS),
                keywords("k", 16, Kind.NULLS),
                booleans("b", Kind.NULLS),
                dates("t", Kind.NULLS)
            );
            case "multivalued" -> List.of(
                longs("l", Kind.MULTI),
                ints("i", Kind.MULTI),
                doubles("d", Kind.MULTI),
                keywords("k", 12, Kind.MULTI)
            );
            case "ip" -> List.of(ips("ip"), keywords("k", 12, Kind.DENSE));
            case "ordinals" -> List.of(ordinalKeywords("low", 16, 64), ordinalKeywords("high", 24, 1000), longs("l", Kind.DENSE));
            case "booleans" -> {
                List<Col> cols = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    cols.add(booleans("b" + i, i % 2 == 0 ? Kind.DENSE : Kind.NULLS));
                }
                yield cols;
            }
            case "veryWide" -> {
                List<Col> cols = new ArrayList<>();
                for (int i = 0; i < VERY_WIDE_COLUMNS / 4; i++) {
                    cols.add(longs("l" + i, Kind.DENSE));
                    cols.add(doubles("d" + i, Kind.DENSE));
                    cols.add(ints("i" + i, Kind.DENSE));
                    cols.add(keywords("k" + i, 24, Kind.DENSE));
                }
                yield cols;
            }
            case "wideLongs" -> {
                List<Col> cols = new ArrayList<>();
                for (int i = 0; i < VERY_WIDE_COLUMNS; i++) {
                    cols.add(longs("l" + i, Kind.DENSE));
                }
                yield cols;
            }
            case "wideStrings" -> {
                List<Col> cols = new ArrayList<>();
                for (int i = 0; i < VERY_WIDE_COLUMNS; i++) {
                    cols.add(keywords("k" + i, 24, Kind.DENSE));
                }
                yield cols;
            }
            case "wide" -> {
                List<Col> cols = new ArrayList<>();
                for (int i = 0; i < 6; i++) {
                    cols.add(longs("l" + i, i % 3 == 0 ? Kind.NULLS : Kind.DENSE));
                    cols.add(doubles("d" + i, Kind.DENSE));
                    cols.add(ints("i" + i, Kind.DENSE));
                    cols.add(keywords("k" + i, 24, i % 2 == 0 ? Kind.DENSE : Kind.NULLS));
                }
                yield cols;
            }
            default -> throw new IllegalArgumentException("unknown schema [" + schema + "]");
        };
    }

    static List<Page> pages(String schema, int rows, int pageRows) {
        List<Col> cols = columns(schema);
        List<Page> pages = new ArrayList<>();
        for (int start = 0; start < rows; start += pageRows) {
            int n = Math.min(pageRows, rows - start);
            if (pages.size() >= MAX_DISTINCT_PAGES && n == pageRows) {
                // Same page again, see MAX_DISTINCT_PAGES. Releasing a page twice is harmless.
                pages.add(pages.get(pages.size() % MAX_DISTINCT_PAGES));
                continue;
            }
            Block[] blocks = new Block[cols.size()];
            for (int c = 0; c < blocks.length; c++) {
                blocks[c] = cols.get(c).generator().generate(start, n, c);
            }
            pages.add(new Page(blocks));
        }
        return pages;
    }

    // ------------------------------------------------------------------------------------------------------------------
    // Self test
    // ------------------------------------------------------------------------------------------------------------------

    /**
     * Serializes every schema in every format, with and without recycling, checking that the output is complete and that the
     * pages can be serialized repeatedly, since the benchmark reuses them.
     */
    static void selfTest() {
        int rows = 2_500;
        int pageRows = 1_000;
        // The target page size gives fewer rows for wider rows.
        if (pageRows("wideStrings", "target") >= pageRows("strings", "target")) {
            throw new AssertionError("wide rows should give smaller pages than narrow rows");
        }
        for (String schema : new String[] {
            "numeric",
            "strings",
            "mixed",
            "nullable",
            "multivalued",
            "ip",
            "ordinals",
            "booleans",
            "wide",
            "veryWide",
            "wideLongs",
            "wideStrings" }) {
            List<ColumnInfoImpl> columns = columns(schema).stream().map(Col::info).toList();
            // Wide schemas get small pages, which also exercises sharing pages, see MAX_DISTINCT_PAGES.
            List<Page> pages = pages(schema, rows, columns.size() >= VERY_WIDE_COLUMNS ? 50 : pageRows);
            try {
                for (String format : new String[] { "json", "csv", "arrow" }) {
                    long bytes = -1;
                    for (String recycler : new String[] { "nonRecycling", "pooled", "pooled" }) {
                        ResponseStats stats = new ResponseStats();
                        serialize(format, columns, pages, recycler(recycler), stats);
                        // Every format takes at least a bit per value (Arrow packs booleans), so this fails if rows are left out.
                        long minBytes = (long) rows * columns.size() / 8;
                        if (stats.total < minBytes) {
                            throw new AssertionError(
                                "format ["
                                    + format
                                    + "] schema ["
                                    + schema
                                    + "] produced ["
                                    + stats.total
                                    + "] bytes, expected at least ["
                                    + minBytes
                                    + "]"
                            );
                        }
                        if (stats.chunkCount < 1 || stats.maxChunk < 1 || stats.maxChunk > stats.total) {
                            throw new AssertionError("format [" + format + "] schema [" + schema + "] reported inconsistent chunk stats");
                        }
                        if (bytes != -1 && bytes != stats.total) {
                            throw new AssertionError(
                                "format ["
                                    + format
                                    + "] schema ["
                                    + schema
                                    + "] is not repeatable: ["
                                    + bytes
                                    + "] then ["
                                    + stats.total
                                    + "] bytes"
                            );
                        }
                        bytes = stats.total;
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
