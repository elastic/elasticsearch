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
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Measures end-to-end {@link NdJsonFormatReader#read} throughput over an in-memory
 * NDJSON fixture. Targets the Jackson decode + block builder path. Variants cover
 * object width ({@code 4}-column narrow control vs {@code 100}-column wide object),
 * column projection (all columns vs a two-column subset {@code id}, {@code name}), and
 * read lane ({@code byteArray} fast path under the 16 MiB cutoff vs {@code streaming}).
 * {@code resolvedSchema} is left {@code null} so the reader runs per-file inference — the
 * production path for ad-hoc reads, and the pattern the existing CSV benchmarks also follow.
 */
@Fork(1)
@Warmup(iterations = 3, time = 5, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 5, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class NdJsonReadBenchmark {

    private static final int BYTE_ARRAY_CUTOFF_BYTES = 16 * 1024 * 1024;

    static {
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    @Param({ "1000", "10000" })
    public int rowCount;

    @Param({ "4", "100" })
    public int fieldCount;

    @Param({ "all", "projectedSubset" })
    public String projection;

    @Param({ "byteArray", "streaming" })
    public String readPath;

    private BlockFactory blockFactory;
    private StorageObject storageObject;
    private long fixtureBytes;
    private List<String> projectedColumns;

    @Setup(Level.Trial)
    public void setup() {
        BenchmarkLogging.configure();
        blockFactory = DatasourceBenchmarks.newBlockFactory();
        byte[] ndjsonBytes = generateNdJsonFixture(rowCount, fieldCount);
        fixtureBytes = ndjsonBytes.length;
        StorageObject inMemory = DatasourceBenchmarks.inMemoryStorageObject(ndjsonBytes, "memory://bench.ndjson");
        storageObject = switch (readPath) {
            case "byteArray" -> inMemory;
            case "streaming" -> new UnknownLengthStorageObject(inMemory);
            default -> throw new IllegalArgumentException("unknown readPath: " + readPath);
        };
        projectedColumns = switch (projection) {
            case "all" -> allProjectedColumns(fieldCount);
            case "projectedSubset" -> List.of("id", "name");
            default -> throw new IllegalArgumentException("unknown projection: " + projection);
        };
    }

    private static List<String> allProjectedColumns(int fieldCount) {
        if (fieldCount == 4) {
            return List.of("id", "value", "name", "score");
        }
        List<String> cols = new ArrayList<>(fieldCount);
        cols.add("id");
        cols.add("value");
        cols.add("name");
        cols.add("score");
        for (int f = 4; f < fieldCount; f++) {
            cols.add("f" + f);
        }
        return List.copyOf(cols);
    }

    @Benchmark
    public int readAll(ReadMetrics metrics) throws IOException {
        NdJsonFormatReader reader = new NdJsonFormatReader(Settings.EMPTY, blockFactory, null);
        FormatReadContext ctx = FormatReadContext.builder().projectedColumns(projectedColumns).batchSize(1000).build();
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
        for (String rowCount : Utils.possibleValues(NdJsonReadBenchmark.class, "rowCount")) {
            for (String fieldCount : Utils.possibleValues(NdJsonReadBenchmark.class, "fieldCount")) {
                int rc = Integer.parseInt(rowCount);
                int fc = Integer.parseInt(fieldCount);
                int size = generateNdJsonFixture(rc, fc).length;
                if (size > BYTE_ARRAY_CUTOFF_BYTES) {
                    throw new AssertionError(
                        "NdJsonReadBenchmark["
                            + rc
                            + ","
                            + fc
                            + "] fixture size "
                            + size
                            + " exceeds byteArray cutoff "
                            + BYTE_ARRAY_CUTOFF_BYTES
                    );
                }
            }
        }
        for (String fieldCount : Utils.possibleValues(NdJsonReadBenchmark.class, "fieldCount")) {
            for (String projection : Utils.possibleValues(NdJsonReadBenchmark.class, "projection")) {
                for (String readPath : Utils.possibleValues(NdJsonReadBenchmark.class, "readPath")) {
                    NdJsonReadBenchmark bench = new NdJsonReadBenchmark();
                    bench.rowCount = DatasourceBenchmarks.SELF_TEST_ROW_COUNT;
                    bench.fieldCount = Integer.parseInt(fieldCount);
                    bench.projection = projection;
                    bench.readPath = readPath;
                    try {
                        bench.setup();
                        LaneObservingStorageObject observed = new LaneObservingStorageObject(bench.storageObject);
                        NdJsonFormatReader reader = new NdJsonFormatReader(Settings.EMPTY, bench.blockFactory, null);
                        FormatReadContext ctx = FormatReadContext.builder()
                            .projectedColumns(bench.projectedColumns)
                            .batchSize(1000)
                            .build();
                        int actual = 0;
                        try (CloseableIterator<Page> iter = reader.read(observed, ctx)) {
                            boolean expectedFastPath = "byteArray".equals(readPath);
                            if (observed.lastStreamClosed != expectedFastPath) {
                                throw new AssertionError(
                                    "NdJsonReadBenchmark["
                                        + fieldCount
                                        + ","
                                        + projection
                                        + ","
                                        + readPath
                                        + "] took wrong lane: lastStreamClosed="
                                        + observed.lastStreamClosed
                                        + ", expected="
                                        + expectedFastPath
                                );
                            }
                            while (iter.hasNext()) {
                                Page page = iter.next();
                                actual += page.getPositionCount();
                                page.releaseBlocks();
                            }
                        }
                        if (actual != bench.rowCount) {
                            throw new AssertionError(
                                "NdJsonReadBenchmark["
                                    + fieldCount
                                    + ","
                                    + projection
                                    + ","
                                    + readPath
                                    + "] read "
                                    + actual
                                    + " rows, expected "
                                    + bench.rowCount
                            );
                        }
                    } catch (IOException e) {
                        throw new AssertionError("NdJsonReadBenchmark[" + fieldCount + "," + projection + "," + readPath + "] failed", e);
                    }
                }
            }
        }
    }

    static byte[] generateNdJsonFixture(int rowCount) {
        return generateNdJsonFixture(rowCount, 4);
    }

    static byte[] generateNdJsonFixture(int rowCount, int fieldCount) {
        if (fieldCount < 4) {
            throw new IllegalArgumentException("fieldCount must be >= 4, got: " + fieldCount);
        }
        StringBuilder sb = new StringBuilder(rowCount * (60 + (fieldCount - 4) * 12));
        for (int i = 0; i < rowCount; i++) {
            sb.append("{\"id\":")
                .append(i)
                .append(",\"value\":")
                .append(i)
                .append(",\"name\":\"row-")
                .append(i)
                .append("\",\"score\":")
                .append(i * 1.5);
            for (int f = 4; f < fieldCount; f++) {
                sb.append(",\"f").append(f).append("\":").append(i + f);
            }
            sb.append("}\n");
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Hides the object length, as a decompressing wrapper does, so the reader takes the streaming path
     * instead of the byte-array fast path.
     */
    private static final class UnknownLengthStorageObject implements StorageObject {
        private final StorageObject delegate;

        UnknownLengthStorageObject(StorageObject delegate) {
            this.delegate = delegate;
        }

        @Override
        public InputStream newStream() throws IOException {
            return delegate.newStream();
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            return delegate.newStream(position, length);
        }

        @Override
        public int readBytes(long position, ByteBuffer target) throws IOException {
            return delegate.readBytes(position, target);
        }

        @Override
        public long length() {
            throw new UnsupportedOperationException("length unknown");
        }

        @Override
        public Instant lastModified() throws IOException {
            return delegate.lastModified();
        }

        @Override
        public boolean exists() throws IOException {
            return delegate.exists();
        }

        @Override
        public StoragePath path() {
            return delegate.path();
        }

        @Override
        public StorageIdentity storageIdentity() {
            return delegate.storageIdentity();
        }

        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
            delegate.attachMetrics(metrics, scheme);
        }
    }

    /** Tracks whether the decode stream is closed eagerly during open ({@code byteArray}) or held open ({@code streaming}). */
    private static final class LaneObservingStorageObject implements StorageObject {
        private final StorageObject delegate;
        boolean lastStreamClosed;

        LaneObservingStorageObject(StorageObject delegate) {
            this.delegate = delegate;
        }

        @Override
        public InputStream newStream() throws IOException {
            lastStreamClosed = false;
            return new FilterInputStream(delegate.newStream()) {
                @Override
                public void close() throws IOException {
                    lastStreamClosed = true;
                    super.close();
                }
            };
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            return delegate.newStream(position, length);
        }

        @Override
        public int readBytes(long position, ByteBuffer target) throws IOException {
            return delegate.readBytes(position, target);
        }

        @Override
        public long length() throws IOException {
            return delegate.length();
        }

        @Override
        public Instant lastModified() throws IOException {
            return delegate.lastModified();
        }

        @Override
        public boolean exists() throws IOException {
            return delegate.exists();
        }

        @Override
        public StoragePath path() {
            return delegate.path();
        }

        @Override
        public StorageIdentity storageIdentity() {
            return delegate.storageIdentity();
        }

        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
            delegate.attachMetrics(metrics, scheme);
        }
    }
}
