/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;

/**
 * Common scaffolding shared by the format-reader JMH benchmarks
 * ({@link ParquetReadBenchmark}, {@link OrcReadBenchmark},
 * {@link NdJsonReadBenchmark}, {@link CsvReadBenchmark},
 * {@link CrossFormatReadBenchmark}, {@link ParquetFilterPushdownBenchmark}). Mirrors the in-memory {@code StorageObject}
 * pattern that {@code ParallelParsingBenchmark} and {@code CsvErrorPolicyBenchmark}
 * use inline, extracted into one place so the datasource benches don't each carry
 * their own copy.
 *
 * <p>Also exposes {@link #SELF_TEST_ROW_COUNT}: a small fixture size used by every
 * {@code selfTest()} so the per-PR JUnit smoke tests stay fast even though the JMH
 * runs use the row counts each bench declares.
 */
final class DatasourceBenchmarks {

    private DatasourceBenchmarks() {}

    /**
     * Row count used by every {@code selfTest()} in this package. Small enough that
     * generating five format fixtures per param combo stays under a second total,
     * large enough to exceed Parquet's default page size and the various readers'
     * batch boundaries (1000 batch size) so each path runs the multi-batch loop at
     * least once.
     */
    static final int SELF_TEST_ROW_COUNT = 2000;

    /**
     * Returns a {@link BlockFactory} suitable for JMH measurement: no recycling, no
     * circuit-breaker accounting, no allocation overhead beyond {@code byte[]} allocations
     * for the produced blocks. Matches the setup used by the existing CSV benchmarks.
     */
    static BlockFactory newBlockFactory() {
        return BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * Wraps a {@code byte[]} as a {@link StorageObject}. Supports both full and ranged
     * reads (Parquet/ORC use the ranged form to seek to the footer), and the positional
     * {@link StorageObject#readBytes(long, ByteBuffer)} fast path.
     */
    static StorageObject inMemoryStorageObject(byte[] data, String uri) {
        return new InMemoryStorageObject(data, uri, false, null);
    }

    /**
     * The same, with a version. A reader keeps the footer of a file that has one, so a benchmark that reads one file with one
     * reader parses its footer once, as a query that finds the footer in the cache does.
     */
    static StorageObject inMemoryStorageObject(byte[] data, String uri, String version) {
        return new InMemoryStorageObject(data, uri, false, version);
    }

    /**
     * Same in-memory bytes as {@link #inMemoryStorageObject}, but {@link StorageObject#supportsNativeAsync()}
     * is true so a Parquet scan can take the two-phase reader. Reads still complete through the default
     * async wrapper over {@link StorageObject#readBytes}.
     */
    static StorageObject inMemoryNativeAsyncStorageObject(byte[] data, String uri) {
        return new InMemoryStorageObject(data, uri, true, null);
    }

    private static final class InMemoryStorageObject implements StorageObject {
        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        /** One identity for all in-memory fixtures, so footer-cache entries stay keyed by URI alone as before. */
        private record BenchIdentity() implements StorageIdentity {}

        private static final BenchIdentity BENCH_IDENTITY = new BenchIdentity();

        private final byte[] data;
        private final String uri;
        private final boolean nativeAsync;
        private final String version;

        InMemoryStorageObject(byte[] data, String uri, boolean nativeAsync, String version) {
            this.data = data;
            this.uri = uri;
            this.nativeAsync = nativeAsync;
            this.version = version;
        }

        @Override
        public String version() {
            return version;
        }

        @Override
        public boolean supportsNativeAsync() {
            return nativeAsync;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            if (position >= data.length) {
                return new ByteArrayInputStream(data, 0, 0);
            }
            int pos = Math.toIntExact(position);
            int len = (int) Math.min(length, data.length - position);
            return new ByteArrayInputStream(data, pos, len);
        }

        @Override
        public int readBytes(long position, ByteBuffer target) {
            if (position >= data.length) {
                return -1;
            }
            int pos = Math.toIntExact(position);
            int len = Math.min(target.remaining(), data.length - pos);
            target.put(data, pos, len);
            return len;
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StorageIdentity storageIdentity() {
            return BENCH_IDENTITY;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of(uri);
        }
    }

    /**
     * An in-memory Parquet {@link OutputFile} writing into {@code out}, so a benchmark can build its fixture without
     * touching disk.
     */
    static OutputFile byteArrayOutputFile(ByteArrayOutputStream out) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    private long position = 0;

                    @Override
                    public long getPos() {
                        return position;
                    }

                    @Override
                    public void write(int b) {
                        out.write(b);
                        position++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        out.write(b, off, len);
                        position += len;
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }

            @Override
            public String getPath() {
                return "memory://bench.parquet";
            }
        };
    }
}
